-- Consumers drop duplicate events by event_id. Each event goes to a Kafka
-- topic, with its run_id as the key. Nothing wrote to this table before.
ALTER TABLE outbox
    ADD COLUMN event_id uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE,
    ADD COLUMN topic text NOT NULL;

CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
