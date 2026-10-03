-- Contract step: only run once every app instance has been on the new column for a full deploy
-- cycle, i.e. nothing reads or writes "name" anymore. Applying this migration is what the
-- "contract" deployment phase means (see application-expand-only.yml vs the default profile).
ALTER TABLE item DROP COLUMN name;
