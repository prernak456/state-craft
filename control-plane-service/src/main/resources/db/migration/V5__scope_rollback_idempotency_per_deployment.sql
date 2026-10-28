-- V3's idempotency guard made triggered_at_version globally unique across weight_history. That was
-- correct when it was written: there was exactly one deployment system-wide, so "the weight version
-- in force" was a single global counter and two different deployments reaching the same number was
-- impossible. Phase 3 step 1 then gave every deployment its own independent version counter
-- (RedisChannels.canaryWeightVersionKey is per deployment), which broke that assumption without
-- anyone revisiting this guard: two different deployments that each independently reach the same
-- version number and both roll back now collide on the old global index, and OutboxWriter silently
-- treats the second one as an already-recorded duplicate -- no error, no audit row, no Kafka event,
-- for a deployment that was never actually recorded before.
--
-- Existing rows predate deployment_id and stay NULL (same precedent as V3's own rollout); Postgres
-- treats NULL as distinct from NULL in a unique index, so they never collide with each other or with
-- new rows.
ALTER TABLE weight_history ADD COLUMN deployment_id VARCHAR(255);

DROP INDEX uq_weight_history_triggered_at_version;

CREATE UNIQUE INDEX uq_weight_history_deployment_triggered_at_version
    ON weight_history (deployment_id, triggered_at_version)
    WHERE triggered_at_version IS NOT NULL;
