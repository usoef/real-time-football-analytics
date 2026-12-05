-- Extra match details for the dashboard. NULL when the metadata does not have the field.
ALTER TABLE dim_match ADD COLUMN IF NOT EXISTS match_week   INT;
ALTER TABLE dim_match ADD COLUMN IF NOT EXISTS kick_off     TEXT;
ALTER TABLE dim_match ADD COLUMN IF NOT EXISTS stadium_name TEXT;
