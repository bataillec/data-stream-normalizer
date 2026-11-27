-- Event ids already written to the canonical topic. Rows older than the raw topic retention are purged.
CREATE TABLE seen_events (
    event_id      uuid        PRIMARY KEY,
    first_seen_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX seen_events_first_seen_at ON seen_events (first_seen_at);
