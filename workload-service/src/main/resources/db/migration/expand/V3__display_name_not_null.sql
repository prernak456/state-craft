-- Expand step 2: run only after every app instance writes display_name on every insert (i.e. after
-- the new app version, which maps Item.displayName to this column, is fully rolled out). Safe to
-- enforce NOT NULL now that no writer can leave it empty.
ALTER TABLE item ALTER COLUMN display_name SET NOT NULL;
