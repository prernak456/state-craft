-- Guards against a rollback decision being durably recorded twice: once by a leader that recorded
-- it but died before publishing the weight cut, and again by the standby that takes over and,
-- unaware the first attempt ever happened, independently detects the same still-unresolved breach
-- and redoes the whole thing. Both compute the same key: the weight version that was in force when
-- the breach was first observed (the one shared, durable fact both instances agree on). The first
-- writer's row wins; the second is skipped by the application before it ever reaches this index.
-- Existing rows predate this guard and stay NULL, which the partial index allows any number of.
ALTER TABLE weight_history ADD COLUMN triggered_at_version BIGINT;

CREATE UNIQUE INDEX uq_weight_history_triggered_at_version
    ON weight_history (triggered_at_version)
    WHERE triggered_at_version IS NOT NULL;
