"""Synchronous background delivery worker.

The worker repeatedly claims committed rows from the shipping outbox using
``SELECT ... FOR UPDATE SKIP LOCKED`` and delivers each row to the recipient
database currently routed for its station (the route is pinned onto the row at
claim time).  Delivery is at-least-once; the recipient inbox enforces
``(station, notice_no)`` uniqueness with ``ON CONFLICT DO NOTHING`` and returns
the *first* accepted row on replay, so crashes, timeouts and re-delivery can
never produce a second logical receipt or overwrite the first acceptance.

The worker is deliberately synchronous and processes batches sequentially;
the claim protocol also allows several workers to run concurrently.
"""

from __future__ import annotations

import logging
import os
import random
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from .errors import (
    NotificationConflictError,
    ReceiptConflictError,
    RouteConfigurationError,
)
from .model import Recipient, Receipt
from .outbox import normalize_notice_no
from .routing import get_pg_system_identifier
from .schema import ensure_recipient_schema, ensure_shipping_schema

logger = logging.getLogger("shipnotify.worker")

FAULT_CRASH_AFTER_RECIPIENT_COMMIT = "crash_after_recipient_commit"


@dataclass(frozen=True)
class ClaimedRow:
    id: int
    station: str
    notice_no: str
    content: str
    content_hash: str
    attempts: int
    target_recipient_id: str | None


def accept_notification(
    rec_conn: "psycopg.Connection",
    *,
    station: str,
    notice_no: int | str,
    content: str,
    content_hash: str,
    recipient_id: str,
    instance_id: str | None = None,
    origin_outbox_id: int | None = None,
) -> Receipt:
    """Idempotently accept one notification into a recipient database.

    Commits the recipient transaction before returning.  On replay the existing
    first-acceptance row is returned unchanged (same ``receipt_id`` and
    ``accepted_at``).  Raises :class:`ReceiptConflictError` if the stored text
    for the key differs.
    """
    notice_key = normalize_notice_no(notice_no)

    insert_sql = """
        INSERT INTO ship_notification_inbox
            (receipt_id, station, notice_no, content, content_hash,
             recipient_id, instance_id, origin_outbox_id)
        VALUES (gen_random_uuid(), %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (station, notice_no) DO NOTHING
        RETURNING receipt_id, station, notice_no, content, content_hash,
                  recipient_id, instance_id, accepted_at
    """
    select_sql = """
        SELECT receipt_id, station, notice_no, content, content_hash,
               recipient_id, instance_id, accepted_at
        FROM ship_notification_inbox
        WHERE station = %s AND notice_no = %s
    """

    with rec_conn.cursor() as cur:
        cur.execute(
            insert_sql,
            (
                station,
                notice_key,
                content,
                content_hash,
                recipient_id,
                instance_id,
                origin_outbox_id,
            ),
        )
        row = cur.fetchone()
        if row is None:
            # Replay path: the key was already accepted (possibly by an attempt
            # whose result the previous process never received).  Read back the
            # original receipt instead of inserting a second one.
            cur.execute(select_sql, (station, notice_key))
            row = cur.fetchone()
        if row is None:  # pragma: no cover - unique constraint guarantees a row
            raise RuntimeError(
                f"recipient inbox accept for {station}/{notice_key} returned no row"
            )

    (
        receipt_id,
        r_station,
        r_notice,
        r_content,
        r_hash,
        r_recipient_id,
        r_instance_id,
        r_accepted_at,
    ) = row

    if r_hash != content_hash or r_content != content:
        raise ReceiptConflictError(
            r_station,
            r_notice,
            f"recipient stored hash {r_hash!r} differs from supplied {content_hash!r}",
        )

    receipt = Receipt(
        station=r_station,
        notice_no=str(r_notice),
        content=r_content,
        content_hash=r_hash,
        recipient_id=r_recipient_id,
        receipt_id=str(receipt_id),
        accepted_at=r_accepted_at if isinstance(r_accepted_at, datetime) else datetime.now(),
        instance_id=r_instance_id,
    )
    rec_conn.commit()
    return receipt


class DeliveryWorker:
    """Synchronous background deliverer for one shipping database.

    Parameters
    ----------
    shipping_dsn:
        Psycopg connection string for the shipping database.
    poll_interval:
        Seconds to sleep between empty claim rounds.
    batch_size:
        Maximum outbox rows claimed per round.
    lease_seconds:
        Claim lease; an ``in_flight`` row whose lease expires is reclaimed by
        any worker (crash recovery).
    route_refresh_interval:
        How often the routing directory is re-read from the shipping DB, so
        online switches take effect promptly.
    worker_id:
        Identifier recorded on claimed rows (logs/ops attribution).
    fault:
        Optional fault injection for disaster-recovery tests, e.g.
        ``"crash_after_recipient_commit"`` exits the process immediately after
        the recipient commit, before the shipping receipt is recorded.
    auto_recover:
        Requeue all ``in_flight`` rows at start-up (safe because recipient
        acceptance is idempotent).
    """

    def __init__(
        self,
        shipping_dsn: str,
        *,
        poll_interval: float = 0.05,
        batch_size: int = 100,
        lease_seconds: float = 10.0,
        route_refresh_interval: float = 1.0,
        worker_id: str | None = None,
        fault: str | None = None,
        auto_recover: bool = True,
        recipient_connect_timeout: float = 8.0,
        backoff_base: float = 0.1,
        backoff_cap: float = 30.0,
        logger: logging.Logger | None = None,
    ) -> None:
        self.shipping_dsn = shipping_dsn
        self.poll_interval = poll_interval
        self.batch_size = batch_size
        self.lease_seconds = lease_seconds
        self.route_refresh_interval = route_refresh_interval
        self.worker_id = worker_id or f"worker-{os.getpid()}"
        self.fault = fault or os.environ.get("SHIPNOTIFY_FAULT") or None
        self.auto_recover = auto_recover
        self.recipient_connect_timeout = recipient_connect_timeout
        self.backoff_base = backoff_base
        self.backoff_cap = backoff_cap
        self.log = logger or logging.getLogger("shipnotify.worker")

        self._ship: psycopg.Connection | None = None
        self._rec_conns: dict[str, psycopg.Connection] = {}
        self._recipients: dict[str, Recipient] = {}
        self._routes: dict[str, str] = {}
        self._instance_ids: dict[str, str | None] = {}
        self._schema_ensured: set[str] = set()
        self._dir_loaded_at = 0.0
        self._stop_event = threading.Event()
        self._started = False

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> None:
        """Open connections, ensure schema, load routing and recover orphans."""
        if self._started:
            return
        self._ship = psycopg.connect(
            self.shipping_dsn,
            connect_timeout=10,
            application_name=f"shipnotify-worker-{self.worker_id}",
        )
        ensure_shipping_schema(self._ship)
        self.refresh_directory(force=True)
        if self.auto_recover:
            self.recover_interrupted()
        self._started = True
        self.log.info(
            "delivery worker %s started (fault=%s, poll=%sms)",
            self.worker_id,
            self.fault or "none",
            int(self.poll_interval * 1000),
        )

    def request_stop(self) -> None:
        self._stop_event.set()

    @property
    def stop_event(self) -> threading.Event:
        return self._stop_event

    def close(self) -> None:
        for rid, conn in list(self._rec_conns.items()):
            try:
                conn.close()
            except Exception:  # pragma: no cover - best effort
                pass
            self._rec_conns.pop(rid, None)
        if self._ship is not None:
            try:
                self._ship.close()
            except Exception:  # pragma: no cover - best effort
                pass
            self._ship = None
        self._started = False

    def __enter__(self) -> "DeliveryWorker":
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def run_forever(
        self,
        stop_event: threading.Event | None = None,
        *,
        max_loops: int | None = None,
    ) -> dict[str, int]:
        """Run the dispatch loop until ``stop_event``/SIGTERM or ``max_loops``."""
        self.start()
        evt = stop_event or self._stop_event
        totals = {"claimed": 0, "delivered": 0, "failed": 0, "retried": 0, "errors": 0}
        loops = 0
        try:
            while not evt.is_set():
                stats = self.run_once()
                for key in totals:
                    totals[key] += stats.get(key, 0)
                loops += 1
                if max_loops is not None and loops >= max_loops:
                    break
                evt.wait(self.poll_interval)
        finally:
            self.close()
        self.log.info(
            "delivery worker %s stopped; totals=%s", self.worker_id, totals
        )
        return totals

    # ------------------------------------------------------------------ control
    def recover_interrupted(self) -> int:
        """Requeue rows left ``in_flight`` by dead/interrupted workers."""
        assert self._ship is not None
        with self._ship.cursor() as cur:
            cur.execute(
                """
                UPDATE ship_notify_outbox
                    SET status = 'queued',
                        lease_until = NULL,
                        claimed_by = NULL,
                        updated_at = now()
                WHERE status = 'in_flight'
                """
            )
            count = cur.rowcount
        self._ship.commit()
        if count:
            self.log.warning(
                "recovered %s interrupted in_flight row(s) for redelivery", count
            )
        return int(count)

    def refresh_directory(self, *, force: bool = False) -> None:
        """Reload recipient endpoints and station routes from the shipping DB."""
        assert self._ship is not None
        now_mono = time.monotonic()
        if not force and now_mono - self._dir_loaded_at < self.route_refresh_interval:
            return
        with self._ship.cursor() as cur:
            cur.execute(
                "SELECT recipient_id, label, dsn, instance_id "
                "FROM ship_notify_recipient"
            )
            rec_rows = cur.fetchall()
            cur.execute("SELECT station, recipient_id FROM ship_notify_route")
            route_rows = cur.fetchall()
        self._ship.commit()
        self._recipients = {
            r[0]: Recipient(recipient_id=r[0], dsn=r[2], label=r[1] or "", instance_id=r[3])
            for r in rec_rows
        }
        self._routes = {r[0]: r[1] for r in route_rows}
        self._dir_loaded_at = now_mono

    # ------------------------------------------------------------------ claiming
    def _claim_batch(self) -> list[ClaimedRow]:
        assert self._ship is not None
        with self._ship.cursor() as cur:
            cur.execute(
                """
                SELECT id
                FROM ship_notify_outbox
                WHERE (
                        status = 'queued'
                        AND next_attempt_at <= now()
                        AND EXISTS (
                            SELECT 1 FROM ship_notify_route rt
                            WHERE rt.station = ship_notify_outbox.station
                        )
                      )
                   OR (status = 'in_flight' AND lease_until < now())
                ORDER BY id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (self.batch_size,),
            )
            ids = [int(r[0]) for r in cur.fetchall()]
            if not ids:
                self._ship.commit()
                return []

            cur.execute(
                """
                UPDATE ship_notify_outbox o
                SET status = 'in_flight',
                    attempts = o.attempts + 1,
                    claimed_by = %s,
                    claimed_at = now(),
                    lease_until = now() + make_interval(secs => %s),
                    next_attempt_at = now(),
                    target_recipient_id = COALESCE(
                        o.target_recipient_id,
                        (SELECT rt.recipient_id
                         FROM ship_notify_route rt
                         WHERE rt.station = o.station)
                    ),
                    updated_at = now()
                WHERE o.id = ANY(%s)
                RETURNING o.id, o.station, o.notice_no, o.content, o.content_hash,
                          o.attempts, o.target_recipient_id
                """,
                (self.worker_id, float(self.lease_seconds), ids),
            )
            rows = [
                ClaimedRow(
                    id=int(r[0]),
                    station=r[1],
                    notice_no=str(r[2]),
                    content=r[3],
                    content_hash=r[4],
                    attempts=int(r[5]),
                    target_recipient_id=r[6],
                )
                for r in cur.fetchall()
            ]
        self._ship.commit()
        return rows

    # ------------------------------------------------------------------ delivery
    def _recipient_connection(self, recipient_id: str, dsn: str) -> psycopg.Connection:
        conn = self._rec_conns.get(recipient_id)
        if conn is not None and not conn.closed:
            return conn
        conn = psycopg.connect(
            dsn,
            connect_timeout=self.recipient_connect_timeout,
            application_name=f"shipnotify-worker-{self.worker_id}",
        )
        self._rec_conns[recipient_id] = conn
        return conn

    def _close_recipient(self, recipient_id: str | None) -> None:
        if not recipient_id:
            return
        conn = self._rec_conns.pop(recipient_id, None)
        if conn is not None:
            try:
                conn.close()
            except Exception:  # pragma: no cover - best effort
                pass
        self._instance_ids.pop(recipient_id, None)
        self._schema_ensured.discard(recipient_id)

    def _mark_delivered(self, outbox_id: int, receipt: Receipt) -> int:
        assert self._ship is not None
        with self._ship.cursor() as cur:
            cur.execute(
                """
                UPDATE ship_notify_outbox
                SET status = 'delivered',
                    receipt_recipient_id = %s,
                    receipt_id = %s,
                    receipt_content = %s,
                    receipt_accepted_at = %s,
                    receipt_payload = %s,
                    delivered_at = now(),
                    last_error = NULL,
                    lease_until = NULL,
                    claimed_by = NULL,
                    updated_at = now()
                WHERE id = %s AND status = 'in_flight'
                """,
                (
                    receipt.recipient_id,
                    receipt.receipt_id,
                    receipt.content,
                    receipt.accepted_at,
                    Jsonb(receipt.as_dict()),
                    outbox_id,
                ),
            )
            rowcount = cur.rowcount
        self._ship.commit()
        return int(rowcount)

    def _mark_failed(self, outbox_id: int, error: str) -> None:
        assert self._ship is not None
        with self._ship.cursor() as cur:
            cur.execute(
                """
                UPDATE ship_notify_outbox
                SET status = 'failed',
                    last_error = %s,
                    lease_until = NULL,
                    updated_at = now()
                WHERE id = %s AND status = 'in_flight'
                """,
                (error[:4000], outbox_id),
            )
        self._ship.commit()

    def _schedule_retry(self, row: ClaimedRow, error: BaseException) -> None:
        assert self._ship is not None
        delay = min(
            self.backoff_cap,
            self.backoff_base * (2 ** min(max(row.attempts, 1), 8)),
        ) + random.uniform(0.0, self.backoff_base)
        with self._ship.cursor() as cur:
            cur.execute(
                """
                UPDATE ship_notify_outbox
                SET last_error = %s,
                    lease_until = now() + make_interval(secs => %s),
                    updated_at = now()
                WHERE id = %s AND status = 'in_flight'
                """,
                (f"{type(error).__name__}: {error}"[:4000], float(delay), row.id),
            )
        self._ship.commit()

    def _deliver_one(self, row: ClaimedRow) -> Receipt:
        recipient_id = row.target_recipient_id
        if not recipient_id:
            raise RouteConfigurationError(
                f"outbox id={row.id} station={row.station!r} has no recipient route"
            )
        recipient = self._recipients.get(recipient_id)
        if recipient is None:
            self.refresh_directory(force=True)
            recipient = self._recipients.get(recipient_id)
        if recipient is None:
            raise RouteConfigurationError(
                f"recipient {recipient_id!r} is not present in the shipping directory"
            )

        rconn = self._recipient_connection(recipient_id, recipient.dsn)
        if recipient_id not in self._schema_ensured:
            ensure_recipient_schema(rconn)
            self._schema_ensured.add(recipient_id)
        instance_id = self._instance_ids.get(recipient_id)
        if instance_id is None:
            instance_id = get_pg_system_identifier(rconn)
            self._instance_ids[recipient_id] = instance_id

        receipt = accept_notification(
            rconn,
            station=row.station,
            notice_no=row.notice_no,
            content=row.content,
            content_hash=row.content_hash,
            recipient_id=recipient_id,
            instance_id=instance_id,
            origin_outbox_id=row.id,
        )

        if self.fault == FAULT_CRASH_AFTER_RECIPIENT_COMMIT:
            # Simulate the deliverer dying immediately after the recipient
            # committed and before the shipping receipt was recorded.  The
            # recipient-side unique row is the durable first acceptance.
            logger.critical(
                "FAULT injection %s: exiting after recipient commit for "
                "outbox id=%s station=%s notice_no=%s receipt=%s",
                self.fault, row.id, row.station, row.notice_no, receipt.receipt_id,
            )
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(137)

        updated = self._mark_delivered(row.id, receipt)
        if updated == 0:
            # Another worker/recovery already moved the row; the receipt is
            # still the same logical one thanks to recipient idempotency.
            self.log.warning(
                "outbox id=%s was not in_flight when receipt recorded; "
                "receipt=%s already persisted elsewhere",
                row.id, receipt.receipt_id,
            )
        return receipt

    # ------------------------------------------------------------------ one round
    def run_once(self) -> dict[str, int]:
        """Claim and deliver one batch.  Never raises for delivery failures."""
        stats = {"claimed": 0, "delivered": 0, "failed": 0, "retried": 0, "errors": 0}
        if self._ship is None:
            self.start()
        assert self._ship is not None

        self.refresh_directory()
        try:
            rows = self._claim_batch()
        except psycopg.Error as exc:
            stats["errors"] += 1
            self.log.warning("claim batch failed (%s); reconnecting shipping DB", exc)
            try:
                self._ship.close()
            except Exception:
                pass
            self._ship = psycopg.connect(
                self.shipping_dsn,
                connect_timeout=10,
                application_name=f"shipnotify-worker-{self.worker_id}",
            )
            ensure_shipping_schema(self._ship)
            return stats

        stats["claimed"] += len(rows)
        for row in rows:
            try:
                receipt = self._deliver_one(row)
                stats["delivered"] += 1
                self.log.info(
                    "delivered %s/%s -> %s receipt=%s",
                    row.station, row.notice_no,
                    receipt.recipient_id, receipt.receipt_id,
                )
            except (NotificationConflictError, ReceiptConflictError) as exc:
                self._mark_failed(row.id, f"{type(exc).__name__}: {exc}")
                stats["failed"] += 1
                self.log.error(
                    "terminal conflict for outbox id=%s %s/%s: %s",
                    row.id, row.station, row.notice_no, exc,
                )
            except Exception as exc:  # noqa: BLE001 - worker must keep running
                stats["retried"] += 1
                stats["errors"] += 1
                self._close_recipient(row.target_recipient_id)
                try:
                    self._schedule_retry(row, exc)
                except psycopg.Error as schedule_exc:
                    self.log.error("failed to schedule retry for id=%s: %s", row.id, schedule_exc)
                self.log.warning(
                    "delivery failed for outbox id=%s %s/%s (attempt %s): %s; "
                    "will retry with backoff",
                    row.id, row.station, row.notice_no, row.attempts, exc,
                )
        return stats
