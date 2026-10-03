-- Expand step 1: add the new column alongside the old one, nullable so existing rows and any
-- still-running old app version (which only knows about "name") keep working unmodified.
ALTER TABLE item ADD COLUMN display_name VARCHAR(255);

UPDATE item SET display_name = name WHERE display_name IS NULL;
