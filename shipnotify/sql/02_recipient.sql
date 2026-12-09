-- Recipient database schema: idempotent notification inbox / first-acceptance
-- ledger. Apply to EVERY recipient database (old and new).
-- Idempotent; the component also creates it via
-- shipnotify.schema.ensure_recipient_schema().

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
);

CREATE INDEX IF NOT EXISTS idx_ship_notification_inbox_station_time
    ON ship_notification_inbox (station, accepted_at);
