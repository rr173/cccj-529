-- Shipping database schema for the ship-notification component.
-- Idempotent; safe to apply with psql -f 01_shipping.sql.
-- The component also creates these objects automatically via
-- shipnotify.schema.ensure_shipping_schema().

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
);

CREATE INDEX IF NOT EXISTS idx_ship_notify_outbox_dispatch
    ON ship_notify_outbox (status, next_attempt_at, id)
    WHERE status IN ('queued', 'in_flight');

CREATE INDEX IF NOT EXISTS idx_ship_notify_outbox_lease
    ON ship_notify_outbox (lease_until)
    WHERE status = 'in_flight';

CREATE INDEX IF NOT EXISTS idx_ship_notify_outbox_target
    ON ship_notify_outbox (station, target_recipient_id)
    WHERE target_recipient_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_ship_notify_outbox_receipt
    ON ship_notify_outbox (receipt_recipient_id, receipt_accepted_at)
    WHERE receipt_recipient_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS ship_notify_recipient (
    recipient_id  TEXT PRIMARY KEY,
    label         TEXT NOT NULL DEFAULT '',
    dsn           TEXT NOT NULL,
    instance_id   TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    retired_at    TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS ship_notify_route (
    station       TEXT PRIMARY KEY,
    recipient_id  TEXT NOT NULL
                  REFERENCES ship_notify_recipient (recipient_id),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_by    TEXT NOT NULL DEFAULT 'ops'
);

CREATE TABLE IF NOT EXISTS ship_notify_switch_log (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    station           TEXT NOT NULL,
    old_recipient_id  TEXT,
    new_recipient_id  TEXT NOT NULL,
    phase             TEXT NOT NULL,
    detail            JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    confirmed_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_ship_notify_switch_log_station
    ON ship_notify_switch_log (station, id);

-- Business table: shipping orders (发货单). The load clients insert into this
-- table in the same transaction as the notification registration.
CREATE TABLE IF NOT EXISTS ship_shipment (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    station       TEXT NOT NULL,
    shipment_no   TEXT NOT NULL UNIQUE,
    payload       TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_ship_shipment_station
    ON ship_shipment (station, id);
