CREATE TABLE weight_history (
    id                     BIGSERIAL PRIMARY KEY,
    canary_weight_percent  INT NOT NULL,
    reason                 VARCHAR(255) NOT NULL,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Owned by control-plane-service, which is the only writer. outbox-relay-service connects to the
-- same database to poll and update published_at; it does not run its own migration for this table.
CREATE TABLE outbox_event (
    id            UUID PRIMARY KEY,
    event_type    VARCHAR(100) NOT NULL,
    payload       TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);

CREATE INDEX idx_outbox_event_unpublished ON outbox_event (created_at) WHERE published_at IS NULL;
