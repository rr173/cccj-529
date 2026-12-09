"""DDL for the shipping-side outbox/control tables and recipient inbox.

The DDL is idempotent (``CREATE ... IF NOT EXISTS``) and safe to run from an
operational connection.  The registration path itself only needs the outbox
table; :func:`ensure_shipping_schema` creates all control tables used by the
worker, routing and reconciliation.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import psycopg

logger = logging.getLogger("shipnotify.schema")

#: Shipping database: transactional outbox plus routing control plane.
SHIPPING_DDL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS ship_notify_outbox (
        id                    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        station               TEXT NOT NULL,
        notice_no             TEXT NOT NULL,
        content               TEXT NOT NULL,
        content_hash          CHAR(64) NOT NULL,
        status                TEXT NOT NULL DEFAULT 'queued'
                              CHECK (status IN ('queued', 'in_flight',
                                                 'delivered', 'failed')),
        attempts              INTEGER NOT NULL DEFAULT 0,
        last_error            TEXT,
        claimed_by            TEXT,
        claimed_at            TIMESTAMPTZ,
        lease_until           TIMESTAMPTZ,
        next_attempt_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
        target_recipient_id   TEXT,
        receipt_recipient_id  TEXT,
        receipt_id            TEXT,
        receipt_content       TEXT,
        receipt_accepted_at   TIMESTAMPTZ,
        receipt_payload       JSONB,
        delivered_at          TIMESTAMPTZ,
        created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
        CONSTRAINT ship_notify_outbox_station_notice_no_key
            UNIQUE (station, notice_no)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ship_notify_outbox_dispatch
        ON ship_notify_outbox (status, next_attempt_at, id)
        WHERE status IN ('queued', 'in_flight')
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ship_notify_outbox_lease
        ON ship_notify_outbox (lease_until)
        WHERE status = 'in_flight'
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ship_notify_outbox_target
        ON ship_notify_outbox (station, target_recipient_id)
        WHERE target_recipient_id IS NOT NULL
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ship_notify_outbox_receipt
        ON ship_notify_outbox (receipt_recipient_id, receipt_accepted_at)
        WHERE receipt_recipient_id IS NOT NULL
    """,
    """
    CREATE TABLE IF NOT EXISTS ship_notify_recipient (
        recipient_id  TEXT PRIMARY KEY,
        label         TEXT NOT NULL DEFAULT '',
        dsn           TEXT NOT NULL,
        instance_id   TEXT,
        created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
        retired_at    TIMESTAMPTZ
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ship_notify_route (
        station       TEXT PRIMARY KEY,
        recipient_id  TEXT NOT NULL
                      REFERENCES ship_notify_recipient (recipient_id),
        updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_by    TEXT NOT NULL DEFAULT 'ops'
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ship_notify_switch_log (
        id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        station           TEXT NOT NULL,
        old_recipient_id  TEXT,
        new_recipient_id  TEXT NOT NULL,
        phase             TEXT NOT NULL,
        detail            JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
        confirmed_at      TIMESTAMPTZ
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ship_notify_switch_log_station
        ON ship_notify_switch_log (station, id)
    """,
)

#: Idempotent column additions for tables created by earlier revisions.
SHIPPING_COLUMN_PATCHES: tuple[str, ...] = (
    "ALTER TABLE ship_notify_outbox ADD COLUMN IF NOT EXISTS delivered_at TIMESTAMPTZ",
)

#: Recipient database: idempotent notification inbox / first-acceptance ledger.
RECIPIENT_DDL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS ship_notification_inbox (
        receipt_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        station           TEXT NOT NULL,
        notice_no         TEXT NOT NULL,
        content           TEXT NOT NULL,
        content_hash      CHAR(64) NOT NULL,
        recipient_id      TEXT NOT NULL,
        instance_id       TEXT,
        origin_outbox_id  BIGINT,
        accepted_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
        CONSTRAINT ship_notification_inbox_station_notice_no_key
            UNIQUE (station, notice_no)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ship_notification_inbox_station_time
        ON ship_notification_inbox (station, accepted_at)
    """,
)

#: Business table representing the shipping order (发货单), used by the demo
#: load clients so the notification and the order commit in one transaction.
SHIPMENT_DDL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS ship_shipment (
        id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        station       TEXT NOT NULL,
        shipment_no   TEXT NOT NULL UNIQUE,
        payload       TEXT,
        created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_ship_shipment_station
        ON ship_shipment (station, id)
    """,
)


def _apply_ddl(conn: "psycopg.Connection", statements: tuple[str, ...], *, commit: bool) -> None:
    with conn.cursor() as cur:
        for statement in statements:
            cur.execute(statement)
    if commit:
        conn.commit()


def ensure_shipping_schema(conn: "psycopg.Connection", *, commit: bool = True) -> None:
    """Create the shipping-side outbox and control tables if missing.

    Uses ``IF NOT EXISTS`` so it is safe to call on every worker start.
    Applies small idempotent column upgrades for tables from earlier runs.
    """
    logger.debug("ensuring shipping schema on %s", getattr(conn, "info", None))
    _apply_ddl(conn, SHIPPING_DDL, commit=False)
    with conn.cursor() as cur:
        for statement in SHIPPING_COLUMN_PATCHES:
            cur.execute(statement)
    if commit:
        conn.commit()


def ensure_recipient_schema(conn: "psycopg.Connection", *, commit: bool = True) -> None:
    """Create the recipient-side idempotent inbox table if missing."""
    logger.debug("ensuring recipient inbox schema")
    _apply_ddl(conn, RECIPIENT_DDL, commit=commit)


def ensure_shipment_schema(conn: "psycopg.Connection", *, commit: bool = True) -> None:
    """Create the demo shipping-order table used by load clients."""
    _apply_ddl(conn, SHIPMENT_DDL, commit=commit)
