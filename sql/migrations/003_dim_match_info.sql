-- Info tambahan pertandingan untuk dashboard (nilai NULL jika field tidak ada di metadata).
ALTER TABLE dim_match ADD COLUMN IF NOT EXISTS match_week   INT;
ALTER TABLE dim_match ADD COLUMN IF NOT EXISTS kick_off     TEXT;
ALTER TABLE dim_match ADD COLUMN IF NOT EXISTS stadium_name TEXT;
