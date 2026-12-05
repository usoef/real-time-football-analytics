-- Star schema (mart layer) for the streaming pipeline.
-- Runs automatically the first time the Postgres volume is created.
--
-- Keys are business keys (StatsBomb IDs), not SERIAL surrogate keys:
--   * Flink writes dimensions and facts independently, with no lookups or load order.
--   * Upserts (ON CONFLICT) stay idempotent when data is replayed.
--   * StatsBomb IDs are stable and unique.
-- There are no FOREIGN KEY constraints on purpose: rows arrive in no fixed order.
-- Referential integrity is checked by reconciliation instead.

-- ---------------- Dimensions ----------------
CREATE TABLE IF NOT EXISTS dim_date (
  date_key     INT PRIMARY KEY,          -- YYYYMMDD
  full_date    DATE NOT NULL UNIQUE,
  year         SMALLINT NOT NULL,
  month        SMALLINT NOT NULL,
  day          SMALLINT NOT NULL,
  day_of_week  SMALLINT NOT NULL         -- 1 = Monday ... 7 = Sunday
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

-- ---------------- Facts ----------------
-- Range-partitioned on match_date. The primary key has to include the partition column.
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
  possession_team_id INT,              -- team in possession when the event happened
  loc_x              NUMERIC(6,2),
  loc_y              NUMERIC(6,2),
  end_loc_x          NUMERIC(6,2),     -- end of a pass, carry or shot, if any
  end_loc_y          NUMERIC(6,2),
  outcome            TEXT,             -- passes: 'Complete' when the source has no outcome field
  under_pressure     BOOLEAN,
  event_time         TIMESTAMPTZ,      -- replay clock
  ingested_at        TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY (event_id, match_date)
) PARTITION BY RANGE (match_date);

-- Everything currently lands in the default partition. Add monthly or seasonal
-- partitions once the date range is known, for example:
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
  window_start      SMALLINT NOT NULL,   -- match minute
  shots             INT,
  xg_sum            NUMERIC(6,4),
  passes            INT,
  possession_events INT,                 -- events while the team had the ball; the percentage is computed in a view
  goals             INT,                 -- Shot 'Goal' plus 'Own Goal For' events
  shots_on_target   INT,
  passes_completed  INT,                 -- pass accuracy = passes_completed / passes, computed in queries
  pressures         INT,
  ball_recoveries   INT,
  fouls_committed   INT,
  PRIMARY KEY (match_id, team_id, window_start)
);

-- Derived views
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
