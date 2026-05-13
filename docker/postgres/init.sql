-- Source schema for the CDC demo.
-- Logical replication requires REPLICA IDENTITY FULL on tables we want to capture
-- (otherwise DELETE events only carry the primary key).

CREATE TABLE IF NOT EXISTS fleet_events (
    id BIGSERIAL PRIMARY KEY,
    robot_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE fleet_events REPLICA IDENTITY FULL;

-- Publication is what Debezium subscribes to.
CREATE PUBLICATION cdc_publication FOR TABLE fleet_events;

-- Replication slot is created by Debezium on first connect, but we can pre-create.
SELECT pg_create_logical_replication_slot('debezium_slot', 'pgoutput')
WHERE NOT EXISTS (
    SELECT 1 FROM pg_replication_slots WHERE slot_name = 'debezium_slot'
);

-- Demo user with REPLICATION privilege.
ALTER USER demo WITH REPLICATION;
