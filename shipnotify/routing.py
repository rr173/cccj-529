"""Recipient directory, station routes and the online cut-over procedure.

Routing is persisted in the shipping database (``ship_notify_recipient`` and
``ship_notify_route``).  The background worker refreshes the table on a short
interval, so an operator can move a station from an old recipient database to
a new one with a single committed ``UPDATE`` while shipping transactions keep
flowing.

The switch is orchestrated as a *cut-over then drain-and-verify* sequence:

1. register/verify the new recipient and point the station route at it
   (committed online cut-over);
2. wait for every outbox row already pinned to the old recipient (claimed
   before the cut-over) to reach ``delivered``;
3. cross-check every old-side receipt against the old recipient inbox;
4. record a confirmation that the old recipient may be decommissioned.

Rows not yet claimed at cut-over are claimed afterwards against the new
route; each row keeps the recipient it was first accepted by in its receipt.
"""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from .errors import RouteConfigurationError, SwitchConfirmationError
from .model import Recipient, Route, SwitchConfirmation
from .schema import ensure_recipient_schema, ensure_shipping_schema

logger = logging.getLogger("shipnotify.routing")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def configure_recipient(
    conn: "psycopg.Connection",
    recipient_id: str,
    dsn: str,
    *,
    label: str = "",
    instance_id: str | None = None,
    commit: bool = False,
) -> Recipient:
    """Register (or update) a recipient PostgreSQL endpoint in the shipping DB."""
    if not recipient_id or not isinstance(recipient_id, str):
        raise RouteConfigurationError("recipient_id must be a non-empty string")
    if not dsn or not isinstance(dsn, str):
        raise RouteConfigurationError("dsn must be a non-empty string")
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ship_notify_recipient (recipient_id, label, dsn, instance_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (recipient_id) DO UPDATE
                SET label = EXCLUDED.label,
                    dsn = EXCLUDED.dsn,
                    instance_id = COALESCE(
                        EXCLUDED.instance_id,
                        ship_notify_recipient.instance_id
                    )
            RETURNING recipient_id, label, dsn, instance_id, retired_at
            """,
            (recipient_id, label, dsn, instance_id),
        )
        row = cur.fetchone()
    if commit:
        conn.commit()
    return Recipient(
        recipient_id=row[0], dsn=row[2], label=row[1] or "",
        instance_id=row[3], retired_at=row[4],
    )


def configure_route(
    conn: "psycopg.Connection",
    station: str,
    recipient_id: str,
    *,
    updated_by: str = "ops",
    commit: bool = False,
) -> Route:
    """Point a station at a recipient (the online routing change)."""
    if not station or not isinstance(station, str):
        raise RouteConfigurationError("station must be a non-empty string")
    with conn.cursor() as cur:
        cur.execute(
            "SELECT 1 FROM ship_notify_recipient WHERE recipient_id = %s",
            (recipient_id,),
        )
        if cur.fetchone() is None:
            raise RouteConfigurationError(
                f"recipient {recipient_id!r} is not registered; "
                "call configure_recipient() first"
            )
        cur.execute(
            """
            INSERT INTO ship_notify_route (station, recipient_id, updated_by)
            VALUES (%s, %s, %s)
            ON CONFLICT (station) DO UPDATE
                SET recipient_id = EXCLUDED.recipient_id,
                    updated_at = now(),
                    updated_by = EXCLUDED.updated_by
            RETURNING station, recipient_id, updated_at, updated_by
            """,
            (station.strip(), recipient_id, updated_by),
        )
        row = cur.fetchone()
        cur.execute(
            """
            SELECT r.station, r.recipient_id, rec.dsn, rec.label,
                   r.updated_at, r.updated_by
            FROM ship_notify_route r
            JOIN ship_notify_recipient rec ON rec.recipient_id = r.recipient_id
            WHERE r.station = %s
            """,
            (row[0],),
        )
        full = cur.fetchone()
    if commit:
        conn.commit()
    return Route(
        station=full[0], recipient_id=full[1], dsn=full[2], label=full[3] or "",
        updated_at=full[4], updated_by=full[5],
    )


def get_route(conn: "psycopg.Connection", station: str) -> Route | None:
    """Return the current route for ``station`` or ``None``."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT r.station, r.recipient_id, rec.dsn, rec.label,
                   r.updated_at, r.updated_by
            FROM ship_notify_route r
            JOIN ship_notify_recipient rec ON rec.recipient_id = r.recipient_id
            WHERE r.station = %s
            """,
            (station.strip(),),
        )
        row = cur.fetchone()
    if row is None:
        return None
    return Route(
        station=row[0], recipient_id=row[1], dsn=row[2], label=row[3] or "",
        updated_at=row[4], updated_by=row[5],
    )


def list_routes(conn: "psycopg.Connection") -> list[Route]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT r.station, r.recipient_id, rec.dsn, rec.label,
                   r.updated_at, r.updated_by
            FROM ship_notify_route r
            JOIN ship_notify_recipient rec ON rec.recipient_id = r.recipient_id
            ORDER BY r.station
            """
        )
        rows = cur.fetchall()
    return [
        Route(
            station=r[0], recipient_id=r[1], dsn=r[2], label=r[3] or "",
            updated_at=r[4], updated_by=r[5],
        )
        for r in rows
    ]


def list_recipients(conn: "psycopg.Connection") -> dict[str, Recipient]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT recipient_id, label, dsn, instance_id, retired_at
            FROM ship_notify_recipient
            ORDER BY recipient_id
            """
        )
        rows = cur.fetchall()
    return {
        r[0]: Recipient(
            recipient_id=r[0], label=r[1] or "", dsn=r[2],
            instance_id=r[3], retired_at=r[4],
        )
        for r in rows
    }


def get_pg_system_identifier(conn: "psycopg.Connection") -> str | None:
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT system_identifier FROM pg_control_system()")
            row = cur.fetchone()
        return str(row[0]) if row and row[0] is not None else None
    except psycopg.Error:
        return None


def _count_old_pinned_active(
    conn: "psycopg.Connection", station: str, old_recipient_id: str
) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT count(*)
            FROM ship_notify_outbox
            WHERE station = %s
              AND target_recipient_id = %s
              AND status IN ('queued', 'in_flight')
            """,
            (station, old_recipient_id),
        )
        return int(cur.fetchone()[0])


def verify_recipient_receipts(
    ship_conn: "psycopg.Connection",
    recipient_id: str,
    recipient_dsn: str,
    *,
    station: str | None = None,
) -> tuple[list[dict[str, Any]], int, int, str | None]:
    """Cross-check shipping receipts against one recipient inbox.

    Returns ``(mismatches, receipts_checked, inbox_rows, instance_id)``.
    """
    mismatches: list[dict[str, Any]] = []
    rec_conn = psycopg.connect(recipient_dsn, connect_timeout=8)
    try:
        ensure_recipient_schema(rec_conn)
        instance_id = get_pg_system_identifier(rec_conn)

        sql_inbox = (
            "SELECT station, notice_no, content_hash, receipt_id, "
            "accepted_at, recipient_id, content "
            "FROM ship_notification_inbox"
        )
        params: list[Any] = []
        if station is not None:
            sql_inbox += " WHERE station = %s"
            params.append(station)
        with rec_conn.cursor() as cur:
            cur.execute(sql_inbox, params)
            inbox_rows = cur.fetchall()
        inbox: dict[tuple[str, str], tuple[Any, ...]] = {
            (r[0], str(r[1])): r for r in inbox_rows
        }

        sql_out = (
            "SELECT station, notice_no, content_hash, receipt_id, "
            "receipt_accepted_at, receipt_recipient_id, content "
            "FROM ship_notify_outbox WHERE receipt_recipient_id = %s"
        )
        out_params: list[Any] = [recipient_id]
        if station is not None:
            sql_out += " AND station = %s"
            out_params.append(station)
        with ship_conn.cursor() as cur:
            cur.execute(sql_out, out_params)
            out_rows = cur.fetchall()

        checked = 0
        for o in out_rows:
            o_station, o_no, o_hash, o_rid, o_accepted, o_recpid, o_content = o
            key = (o_station, str(o_no))
            ir = inbox.get(key)
            checked += 1
            if ir is None:
                mismatches.append({
                    "kind": "missing_in_recipient",
                    "station": o_station,
                    "notice_no": str(o_no),
                    "recipient_id": recipient_id,
                    "receipt_id": str(o_rid),
                })
                continue
            i_station, i_no, i_hash, i_rid, i_accepted, i_recpid, i_content = ir
            if str(i_rid) != str(o_rid):
                mismatches.append({
                    "kind": "receipt_id_mismatch",
                    "station": o_station,
                    "notice_no": str(o_no),
                    "shipping_receipt_id": str(o_rid),
                    "recipient_receipt_id": str(i_rid),
                })
            if i_hash != o_hash:
                mismatches.append({
                    "kind": "content_hash_mismatch",
                    "station": o_station,
                    "notice_no": str(o_no),
                })
            if i_recpid != recipient_id:
                mismatches.append({
                    "kind": "recipient_label_mismatch",
                    "station": o_station,
                    "notice_no": str(o_no),
                    "shipping_label": recipient_id,
                    "inbox_label": i_recpid,
                })

        # Every inbox row must be backed by exactly one delivered outbox receipt.
        out_keys = {(r[0], str(r[1])) for r in out_rows}
        for key, ir in inbox.items():
            if key not in out_keys:
                mismatches.append({
                    "kind": "orphan_inbox_row",
                    "station": key[0],
                    "notice_no": key[1],
                    "recipient_id": recipient_id,
                    "receipt_id": str(ir[3]),
                })

        return mismatches, checked, len(inbox_rows), instance_id
    finally:
        rec_conn.close()


def perform_online_switch(
    shipping_dsn: str,
    station: str,
    new_recipient_id: str,
    *,
    old_recipient_id: str | None = None,
    drain_timeout: float = 60.0,
    poll_interval: float = 0.2,
    updated_by: str = "ops-switch",
    logger: logging.Logger | None = None,
) -> SwitchConfirmation:
    """Cut ``station`` over to ``new_recipient_id`` and confirm old decommission.

    See module docstring for the guarantee.  Raises
    :class:`~shipnotify.errors.SwitchConfirmationError` if the old endpoint
    cannot be drained/verified within ``drain_timeout`` or mismatches remain.
    """
    log = logger or logging.getLogger("shipnotify.switch")
    station = station.strip()
    ship = psycopg.connect(shipping_dsn, connect_timeout=10, application_name="shipnotify-switch")
    switch_log_id: int | None = None
    try:
        ensure_shipping_schema(ship)
        recipients = list_recipients(ship)
        if new_recipient_id not in recipients:
            raise RouteConfigurationError(
                f"new recipient {new_recipient_id!r} is not registered"
            )

        current = get_route(ship, station)
        if old_recipient_id is None:
            if current is None:
                raise RouteConfigurationError(
                    f"station {station!r} has no current route and no old_recipient_id given"
                )
            old_recipient_id = current.recipient_id
        if old_recipient_id not in recipients:
            raise RouteConfigurationError(
                f"old recipient {old_recipient_id!r} is not registered"
            )

        old_dsn = recipients[old_recipient_id].dsn
        new_dsn = recipients[new_recipient_id].dsn

        # Readiness check + schema ensure on the NEW database before cut-over.
        new_conn = psycopg.connect(new_dsn, connect_timeout=8)
        try:
            ensure_recipient_schema(new_conn)
            new_instance = get_pg_system_identifier(new_conn)
        finally:
            new_conn.close()

        # 1) Record and commit the cut-over.
        with ship.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ship_notify_switch_log
                    (station, old_recipient_id, new_recipient_id, phase, detail)
                VALUES (%s, %s, %s, 'cutover', %s)
                RETURNING id
                """,
                (
                    station,
                    old_recipient_id,
                    new_recipient_id,
                    Jsonb({
                        "started_at": _now().isoformat(),
                        "new_instance_id": new_instance,
                    }),
                ),
            )
            switch_log_id = int(cur.fetchone()[0])
        ship.commit()

        configure_route(
            ship, station, new_recipient_id, updated_by=updated_by, commit=True
        )
        log.info(
            "switch %s: route cut over %s -> %s (log id=%s)",
            station, old_recipient_id, new_recipient_id, switch_log_id,
        )

        # 2) Drain rows pinned to the old recipient.
        deadline = time.monotonic() + drain_timeout
        remaining = _count_old_pinned_active(ship, station, old_recipient_id)
        while remaining > 0 and time.monotonic() < deadline:
            log.info(
                "switch %s: waiting for %s old-pinned row(s) to finish (%d)",
                station, old_recipient_id, remaining,
            )
            time.sleep(poll_interval)
            remaining = _count_old_pinned_active(ship, station, old_recipient_id)
        drained = remaining
        if remaining > 0:
            detail = {
                "reason": "drain_timeout",
                "remaining_old_pinned": remaining,
                "drain_timeout_seconds": drain_timeout,
            }
            with ship.cursor() as cur:
                cur.execute(
                    "UPDATE ship_notify_switch_log SET detail = detail || %s "
                    "WHERE id = %s",
                    (Jsonb(detail), switch_log_id),
                )
            ship.commit()
            raise SwitchConfirmationError(
                f"station {station}: {remaining} row(s) still pinned to old "
                f"recipient {old_recipient_id} after {drain_timeout}s; "
                "old database is not safe to decommission"
            )

        # 3) Verify every old-side receipt against the old inbox.
        mismatches, checked, inbox_rows, old_instance = verify_recipient_receipts(
            ship, old_recipient_id, old_dsn, station=station
        )

        confirmation = SwitchConfirmation(
            station=station,
            old_recipient_id=old_recipient_id,
            new_recipient_id=new_recipient_id,
            switched_at=_now(),
            drained_old_pinned=drained,
            old_receipts_verified=checked,
            old_inbox_rows=inbox_rows,
            new_recipient_instance_id=new_instance,
            old_recipient_instance_id=old_instance,
            mismatches=mismatches,
            switch_log_id=switch_log_id,
            old_decommissionable=not mismatches,
        )

        # 4) Persist the confirmation.
        with ship.cursor() as cur:
            cur.execute(
                """
                UPDATE ship_notify_switch_log
                    SET phase = 'confirmed',
                        confirmed_at = now(),
                        detail = detail || %s
                WHERE id = %s
                """,
                (Jsonb({"confirmation": confirmation.as_dict()}), switch_log_id),
            )
        ship.commit()

        if not confirmation.old_decommissionable:
            raise SwitchConfirmationError(
                f"station {station}: old recipient verification found "
                f"{len(mismatches)} mismatch(es): {json.dumps(mismatches, ensure_ascii=False)}"
            )

        log.info(
            "switch %s confirmed: old=%s safe to decommission "
            "(verified %s receipts, %s inbox rows)",
            station, old_recipient_id, checked, inbox_rows,
        )
        return confirmation
    finally:
        ship.close()
