-- LLA v1.2.0: add caps_last_checked to links
-- Needed on databases created by an older LLA version (before v1.2.0).

ALTER TABLE linky.links ADD COLUMN IF NOT EXISTS caps_last_checked TIMESTAMP;
