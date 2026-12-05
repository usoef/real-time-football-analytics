-- possession_pct is no longer stored because it cannot be summed. Store possession_events and compute the percentage in a view.
ALTER TABLE fact_match_window ADD COLUMN IF NOT EXISTS possession_events INT;
ALTER TABLE fact_match_window DROP COLUMN IF EXISTS possession_pct;

CREATE OR REPLACE VIEW v_match_minute AS
SELECT w.*,
       ROUND(100.0 * w.possession_events
             / NULLIF(SUM(w.possession_events) OVER (PARTITION BY w.match_id, w.window_start), 0), 2) AS possession_pct
FROM fact_match_window w;

-- Running totals per team and match, for the xG and goals timeline in Grafana
CREATE OR REPLACE VIEW v_match_cumulative AS
SELECT match_id, team_id, window_start,
       SUM(xg_sum) OVER (PARTITION BY match_id, team_id ORDER BY window_start)  AS xg_cum,
       SUM(goals)  OVER (PARTITION BY match_id, team_id ORDER BY window_start)  AS goals_cum,
       SUM(shots)  OVER (PARTITION BY match_id, team_id ORDER BY window_start)  AS shots_cum
FROM fact_match_window;
