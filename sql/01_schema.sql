-- Star schema (mart/gold) untuk pipeline streaming.
-- Dijalankan otomatis saat volume Postgres pertama kali dibuat.
--
-- Keputusan desain: PRIMARY KEY dan referensi antar tabel memakai business key (ID dari StatsBomb),
-- bukan surrogate key SERIAL. Alasannya (streaming):
--   * job Flink bisa menulis dimensi dan fact secara independen tanpa lookup/urutan muat,
--   * upsert idempoten (ON CONFLICT) berlaku sama untuk replay ulang,
--   * ID StatsBomb stabil dan unik, jadi tidak ada kebutuhan bisnis untuk surrogate key.
-- Constraint FOREIGN KEY sengaja tidak dipasang (data tiba tanpa urutan tetap);
-- integritas referensial dijaga lewat data quality check.

-- ---------------- Dimensi ----------------
CREATE TABLE IF NOT EXISTS dim_date (
  date_key     INT PRIMARY KEY,          -- format YYYYMMDD
  full_date    DATE NOT NULL UNIQUE,
  year         SMALLINT NOT NULL,
  month        SMALLINT NOT NULL,
  day          SMALLINT NOT NULL,
  day_of_week  SMALLINT NOT NULL         -- 1 = Senin ... 7 = Minggu
);

INSERT INTO dim_date
SELECT to_char(d, 'YYYYMMDD')::int, d::date,
       EXTRACT(YEAR FROM d)::smallint, EXTRACT(MONTH FROM d)::smallint,
       EXTRACT(DAY FROM d)::smallint, EXTRACT(ISODOW FROM d)::smallint
FROM generate_series('2015-01-01'::date, '2016-12-31'::date, interval '1 day') AS d
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS dim_competition (
  competition_id   INT NOT NULL,
  season_id        INT NOT NULL,
  competition_name TEXT,
  season_name      TEXT,
  country_name     TEXT,
  PRIMARY KEY (competition_id, season_id)
);

CREATE TABLE IF NOT EXISTS dim_team (
  team_id   INT PRIMARY KEY,
  team_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_player (
  player_id   INT PRIMARY KEY,
  player_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_event_type (
  event_type_id INT PRIMARY KEY,
  event_type    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_match (
  match_id       INT PRIMARY KEY,
  competition_id INT,
  season_id      INT,
  match_date     DATE NOT NULL,
  home_team_id   INT,
  away_team_id   INT,
  home_score     INT,
  away_score     INT,
  match_week     INT,
  kick_off       TEXT,
  stadium_name   TEXT
);

-- ---------------- Fact ----------------
-- Dipartisi range per match_date. Primary key wajib memuat kolom partisi.
CREATE TABLE IF NOT EXISTS fact_event (
  event_id           UUID NOT NULL,
  match_id           INT  NOT NULL,
  match_date         DATE NOT NULL,
  event_index        INT  NOT NULL,
  period             SMALLINT,
  minute             SMALLINT,
  second             SMALLINT,
  event_type_id      INT,
  team_id            INT,
  player_id          INT,
  possession_team_id INT,              -- tim yang menguasai bola saat event
  loc_x              NUMERIC(6,2),
  loc_y              NUMERIC(6,2),
  end_loc_x          NUMERIC(6,2),     -- tujuan umpan/carry (jika ada)
  end_loc_y          NUMERIC(6,2),
  outcome            TEXT,             -- hasil event (umpan: 'Complete' bila tanpa field outcome)
  under_pressure     BOOLEAN,
  event_time         TIMESTAMPTZ,      -- jam replay (event-time)
  ingested_at        TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY (event_id, match_date)
) PARTITION BY RANGE (match_date);

-- Partisi default menampung semua data. Tambah partisi per bulan/musim
-- setelah rentang tanggal data diketahui, contoh:
--   CREATE TABLE fact_event_2015 PARTITION OF fact_event
--     FOR VALUES FROM ('2015-01-01') TO ('2016-01-01');
CREATE TABLE IF NOT EXISTS fact_event_default PARTITION OF fact_event DEFAULT;

CREATE INDEX IF NOT EXISTS idx_fact_event_match ON fact_event (match_id, event_index);

CREATE TABLE IF NOT EXISTS fact_shot (
  event_id  UUID PRIMARY KEY,
  match_id  INT NOT NULL,
  team_id   INT,
  player_id INT,
  minute    SMALLINT,
  xg        NUMERIC(5,4),
  outcome   TEXT,
  body_part TEXT,
  is_goal   BOOLEAN,
  on_target BOOLEAN
);
CREATE INDEX IF NOT EXISTS idx_fact_shot_match ON fact_shot (match_id);

CREATE TABLE IF NOT EXISTS fact_match_window (
  match_id          INT NOT NULL,
  team_id           INT NOT NULL,
  window_start      SMALLINT NOT NULL,   -- menit ke-N
  -- metrik awal
  shots             INT,
  xg_sum            NUMERIC(6,4),
  passes            INT,
  possession_events INT,                 -- jumlah event saat tim menguasai bola; persentase dihitung di view
  -- metrik tambahan
  goals             INT,                 -- gol tim = Shot 'Goal' + event 'Own Goal For'
  shots_on_target   INT,
  passes_completed  INT,                 -- pass accuracy = passes_completed / passes (hitung di query)
  pressures         INT,
  ball_recoveries   INT,
  fouls_committed   INT,
  PRIMARY KEY (match_id, team_id, window_start)
);

-- View turunan (lihat juga sql/migrations/002_fact_match_window.sql)
CREATE OR REPLACE VIEW v_match_minute AS
SELECT w.*,
       ROUND(100.0 * w.possession_events
             / NULLIF(SUM(w.possession_events) OVER (PARTITION BY w.match_id, w.window_start), 0), 2) AS possession_pct
FROM fact_match_window w;

CREATE OR REPLACE VIEW v_match_cumulative AS
SELECT match_id, team_id, window_start,
       SUM(xg_sum) OVER (PARTITION BY match_id, team_id ORDER BY window_start)  AS xg_cum,
       SUM(goals)  OVER (PARTITION BY match_id, team_id ORDER BY window_start)  AS goals_cum,
       SUM(shots)  OVER (PARTITION BY match_id, team_id ORDER BY window_start)  AS shots_cum
FROM fact_match_window;
