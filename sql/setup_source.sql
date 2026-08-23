-- Source Postgres setup: test table + logical replication slot.
-- Safe to re-run; both statements are idempotent.

CREATE TABLE IF NOT EXISTS test_events (
    id         SERIAL PRIMARY KEY,
    name       TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT pg_create_logical_replication_slot('weir_slot', 'pgoutput')
WHERE NOT EXISTS (
    SELECT 1 FROM pg_replication_slots WHERE slot_name = 'weir_slot'
);

-- pgoutput requires a PUBLICATION covering the tables to decode; the slot alone isn't enough.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'weir_publication') THEN
        CREATE PUBLICATION weir_publication FOR TABLE test_events;
    END IF;
END $$;
