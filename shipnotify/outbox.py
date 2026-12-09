"""Registration of notifications inside the caller's shipping transaction.

The registration is a single idempotent ``INSERT ... ON CONFLICT`` against
the shipping outbox.  It never commits or rolls back: the surrounding
PostgreSQL transaction belongs to the caller, so the notification becomes
visible to the background deliverer **only if the shipping transaction
commits**.  A rolled-back transaction simply removes the inserted row and the
``(station, notice_no)`` key is free for a later legitimate registration.
"""

from __future__ import annotations

import hashlib
import logging
from datetime import datetime
from typing import TYPE_CHECKING, Any

from .errors import NotificationConflictError
from .model import DeliveryStatus, Receipt, Registration

if TYPE_CHECKING:
    import psycopg

logger = logging.getLogger("shipnotify.outbox")

#: Columns selected by :func:`get_delivery_status` / internal row loaders.
OUTBOX_SELECT_COLUMNS = """
    id, station, notice_no, content, content_hash, status, attempts,
    created_at, updated_at, claimed_by, claimed_at, lease_until, last_error,
    target_recipient_id, delivered_at,
    receipt_recipient_id, receipt_id, receipt_content,
    receipt_accepted_at, receipt_payload
"""


def sha256_text(text: str) -> str:
    """Stable SHA-256 hex digest of the UTF-8 encoding of ``text``."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def normalize_station(station: Any) -> str:
    if not isinstance(station, str):
        raise TypeError(f"station must be a str, got {type(station).__name__}")
    station = station.strip()
    if not station:
        raise ValueError("station must be a non-empty string")
    return station


def normalize_notice_no(notice_no: Any) -> str:
    """Normalize a station-local notice number to the stored TEXT key.

    Integers and numeric strings share one key (``1`` and ``"1"``); other
    strings are preserved verbatim so zero-padded numbers such as ``"0001"``
    remain distinct.
    """
    if isinstance(notice_no, bool):
        raise TypeError("notice_no must be an int or str, not bool")
    if isinstance(notice_no, int):
        return str(notice_no)
    if isinstance(notice_no, str):
        if not notice_no:
            raise ValueError("notice_no must be a non-empty string")
        return notice_no
    raise TypeError(
        f"notice_no must be an int or str, got {type(notice_no).__name__}"
    )


def _parse_dt(value: Any) -> datetime | None:
    return value if isinstance(value, datetime) else None


def _receipt_from_row(row: tuple[Any, ...]) -> Receipt | None:
    # Indices correspond to OUTBOX_SELECT_COLUMNS order.
    (
        _id,
        station,
        notice_no,
        content,
        content_hash,
        _status,
        _attempts,
        _created_at,
        _updated_at,
        _claimed_by,
        _claimed_at,
        _lease_until,
        _last_error,
        _target,
        delivered_at,
        receipt_recipient_id,
        receipt_id,
        receipt_content,
        receipt_accepted_at,
        _receipt_payload,
    ) = row
    if not receipt_id or not receipt_recipient_id:
        return None
    return Receipt(
        station=station,
        notice_no=notice_no,
        content=receipt_content if receipt_content is not None else content,
        content_hash=content_hash,
        recipient_id=receipt_recipient_id,
        receipt_id=str(receipt_id),
        accepted_at=_parse_dt(receipt_accepted_at) or _parse_dt(delivered_at)
        or datetime.now(),
    )


def _map_status(row: tuple[Any, ...]) -> DeliveryStatus:
    receipt = _receipt_from_row(row)
    return DeliveryStatus(
        id=row[0],
        station=row[1],
        notice_no=row[2],
        content=row[3],
        content_hash=row[4],
        status=row[5],
        attempts=row[6],
        created_at=_parse_dt(row[7]),
        updated_at=_parse_dt(row[8]),
        claimed_by=row[9],
        claimed_at=_parse_dt(row[10]),
        lease_until=_parse_dt(row[11]),
        last_error=row[12],
        target_recipient_id=row[13],
        delivered_at=_parse_dt(row[14]),
        receipt=receipt,
    )


def _fetch_outbox_row(
    conn: "psycopg.Connection", station: str, notice_no: str
) -> tuple[Any, ...] | None:
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT {OUTBOX_SELECT_COLUMNS} "
            "FROM ship_notify_outbox "
            "WHERE station = %s AND notice_no = %s",
            (station, notice_no),
        )
        return cur.fetchone()


def register_notification(
    conn: "psycopg.Connection",
    station: str,
    notice_no: int | str,
    content: str,
) -> Registration:
    """Register a notification in the caller's open shipping transaction.

    Parameters
    ----------
    conn:
        A synchronous Psycopg connection whose current transaction is the
        caller's shipping transaction.  The function issues only DML against
        ``ship_notify_outbox`` and never calls ``commit``/``rollback``.
    station:
        Shipping station code, e.g. ``"EAST"`` / ``"WEST"``.  The same notice
        number may be used independently by different stations.
    notice_no:
        Station-local notification number (``int`` or ``str``).
    content:
        Notification text delivered to the recipient database verbatim and
        embedded in the receipt.

    Returns
    -------
    Registration
        ``created=True`` for a new row; ``created=False`` for an identical
        re-registration (same key and same content).

    Raises
    ------
    NotificationConflictError
        If the key already exists with different content.  The caller's
        transaction is not aborted by this check.
    TypeError / ValueError
        If the arguments have invalid types or are empty.
    """
    station_key = normalize_station(station)
    notice_key = normalize_notice_no(notice_no)
    if not isinstance(content, str):
        raise TypeError(f"content must be a str, got {type(content).__name__}")
    content_hash = sha256_text(content)

    insert_sql = """
        INSERT INTO ship_notify_outbox
            (station, notice_no, content, content_hash)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (station, notice_no) DO NOTHING
        RETURNING id, station, notice_no, content, content_hash,
                  status, attempts, created_at
    """
    select_existing_sql = """
        SELECT id, station, notice_no, content, content_hash,
               status, attempts, created_at
        FROM ship_notify_outbox
        WHERE station = %s AND notice_no = %s
    """

    with conn.cursor() as cur:
        cur.execute(
            insert_sql,
            (station_key, notice_key, content, content_hash),
        )
        inserted = cur.fetchone()

    if inserted is not None:
        return Registration(
            id=inserted[0],
            station=inserted[1],
            notice_no=inserted[2],
            content=inserted[3],
            content_hash=inserted[4],
            status=inserted[5],
            attempts=inserted[6],
            created_at=_parse_dt(inserted[7]),  # type: ignore[arg-type]
            created=True,
        )

    # The key already exists (committed by another transaction, inserted
    # earlier in this transaction, or a concurrent winner).  Inspect it and
    # decide idempotent re-send vs. explicit content conflict.
    with conn.cursor() as cur:
        cur.execute(select_existing_sql, (station_key, notice_key))
        existing = cur.fetchone()

    if existing is None:
        # Defensive path: the ON CONFLICT clause waited on a concurrent inserter
        # whose transaction ultimately rolled back; our INSERT should have
        # succeeded in that case, but retry once to close any race.
        logger.warning(
            "register %s/%s: conflict returned no row and select found none; retrying",
            station_key,
            notice_key,
        )
        with conn.cursor() as cur:
            cur.execute(
                insert_sql,
                (station_key, notice_key, content, content_hash),
            )
            inserted = cur.fetchone()
        if inserted is not None:
            return Registration(
                id=inserted[0],
                station=inserted[1],
                notice_no=inserted[2],
                content=inserted[3],
                content_hash=inserted[4],
                status=inserted[5],
                attempts=inserted[6],
                created_at=_parse_dt(inserted[7]),  # type: ignore[arg-type]
                created=True,
            )
        with conn.cursor() as cur:
            cur.execute(select_existing_sql, (station_key, notice_key))
            existing = cur.fetchone()
        if existing is None:  # pragma: no cover - impossible with the unique key
            raise RuntimeError(
                f"registration for {station_key!r}/{notice_key!r} vanished"
            )

    existing_id, ex_station, ex_no, ex_content, ex_hash, ex_status, ex_attempts, ex_created = existing

    if ex_hash != content_hash or ex_content != content:
        raise NotificationConflictError(
            ex_station,
            ex_no,
            existing_hash=ex_hash,
            supplied_hash=content_hash,
            existing_content=ex_content,
        )

    logger.debug(
        "idempotent re-registration %s/%s (outbox id=%s, status=%s)",
        ex_station,
        ex_no,
        existing_id,
        ex_status,
    )
    return Registration(
        id=existing_id,
        station=ex_station,
        notice_no=ex_no,
        content=ex_content,
        content_hash=ex_hash,
        status=ex_status,
        attempts=ex_attempts,
        created_at=_parse_dt(ex_created),  # type: ignore[arg-type]
        created=False,
    )


def get_delivery_status(
    conn: "psycopg.Connection", station: str, notice_no: int | str
) -> DeliveryStatus | None:
    """Return the current delivery state/receipt for a key, or ``None``."""
    station_key = normalize_station(station)
    notice_key = normalize_notice_no(notice_no)
    row = _fetch_outbox_row(conn, station_key, notice_key)
    if row is None:
        return None
    return _map_status(row)


def get_receipt(
    conn: "psycopg.Connection", station: str, notice_no: int | str
) -> Receipt | None:
    """Return the immutable first-acceptance receipt, or ``None`` if not delivered."""
    status = get_delivery_status(conn, station, notice_no)
    return status.receipt if status is not None else None


def count_by_status(
    conn: "psycopg.Connection",
    *,
    station: str | None = None,
    recipient_id: str | None = None,
    statuses: tuple[str, ...] | None = None,
) -> int:
    """Count outbox rows with optional filters (used by switch/reconcile)."""
    clauses: list[str] = []
    params: list[Any] = []
    if station is not None:
        clauses.append("station = %s")
        params.append(normalize_station(station))
    if recipient_id is not None:
        clauses.append("target_recipient_id = %s")
        params.append(recipient_id)
    if statuses:
        clauses.append("status = ANY(%s)")
        params.append(list(statuses))
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM ship_notify_outbox{where}", params)
        return int(cur.fetchone()[0])
