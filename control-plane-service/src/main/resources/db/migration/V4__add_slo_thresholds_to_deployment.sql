-- Phase 3 step 2: SLO thresholds move off the global config and onto the deployment they apply to.
-- Defaults match today's global statecraft.canary.p99-threshold-ms / error-rate-threshold values,
-- so an existing deployment (or a new one that doesn't override them) behaves identically to today
-- until something actually sets a different value for it.
ALTER TABLE deployment ADD COLUMN p99_threshold_ms DOUBLE PRECISION NOT NULL DEFAULT 500;
ALTER TABLE deployment ADD COLUMN error_rate_threshold DOUBLE PRECISION NOT NULL DEFAULT 0.05;
