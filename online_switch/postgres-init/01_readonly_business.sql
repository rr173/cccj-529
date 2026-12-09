-- Read-only business data that operations has synchronized to both targets
-- before the pool cut-over.  The pool switch itself does not replicate or
-- validate this data; this fixture only gives the read-only client a table to
-- query in addition to PostgreSQL instance identity fields.

CREATE TABLE IF NOT EXISTS readonly_business (
    id integer PRIMARY KEY,
    payload text NOT NULL,
    synchronized_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO readonly_business (id, payload)
VALUES
    (1, 'synchronized before cut-over: invoice-001'),
    (2, 'synchronized before cut-over: invoice-002'),
    (3, 'synchronized before cut-over: invoice-003')
ON CONFLICT (id) DO UPDATE
SET payload = EXCLUDED.payload;
