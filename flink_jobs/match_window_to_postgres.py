"""
Job Flink 2: Kafka (match_events) -> dedup -> agregasi per pertandingan, per tim, per menit -> fact_match_window.

Metrik per (match_id, team_id, window_start = menit pertandingan):
  shots, xg_sum, passes, passes_completed, goals, shots_on_target,
  pressures, ball_recoveries, fouls_committed, possession_events

Catatan desain:
  * Agregasi berbasis KEY (match, tim, menit), bukan window waktu Flink. Alasannya: jam pertandingan
    (menit ke-N) berbeda dengan jam replay (event_time), dan tiap gelombang pertandingan mulai dari menit 0 lagi.
    Dengan agregasi per key, event yang datang terlambat/tidak berurutan tetap masuk ke menit yang benar
    (hasil di-upsert), tanpa dibuang oleh watermark.
  * Dedup event_id dilakukan SEBELUM agregasi supaya event duplikat tidak terhitung dua kali.
  * Mini-batch dipakai agar update ke Postgres tidak terlalu sering.
  * Event rusak hanya difilter di sini; pengarantinaan (DLQ) dilakukan job 1.

Jalankan:
  docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/match_window_to_postgres.py
"""
import os

from pyflink.table import EnvironmentSettings, TableEnvironment

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
PG_HOST = os.environ.get("PG_HOST", "postgres")
PG_DB = os.environ["POSTGRES_DB"]
PG_USER = os.environ["POSTGRES_USER"]
PG_PASSWORD = os.environ["POSTGRES_PASSWORD"]
JDBC_URL = f"jdbc:postgresql://{PG_HOST}:5432/{PG_DB}?stringtype=unspecified&reWriteBatchedInserts=true"

# Tipe event non-permainan: tidak dihitung untuk possession
NON_PLAY = "'Starting XI','Half Start','Half End','Tactical Shift','Substitution','Player Off','Player On','Injury Stoppage','Referee Ball-Drop'"


def main():
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    cfg = t_env.get_config()
    cfg.set("pipeline.name", "football-match-window")
    cfg.set("parallelism.default", "1")
    cfg.set("execution.checkpointing.interval", "10 s")
    cfg.set("table.exec.state.ttl", "2 h")
    cfg.set("table.exec.mini-batch.enabled", "true")
    cfg.set("table.exec.mini-batch.allow-latency", "2 s")
    cfg.set("table.exec.mini-batch.size", "5000")

    t_env.execute_sql(f"""
        CREATE TABLE raw_events (
            `value` STRING,
            proc_time AS PROCTIME()
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'match_events',
            'properties.bootstrap.servers' = '{BOOTSTRAP}',
            'properties.group.id' = 'match-window-agg',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'raw'
        )
    """)

    # parse field yang dibutuhkan saja
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW parsed AS
        SELECT
            proc_time,
            `value` IS JSON OBJECT                                              AS is_json,
            JSON_VALUE(`value`, '$.payload.id')                                 AS event_id,
            TRY_CAST(JSON_VALUE(`value`, '$.match_id') AS INT)                  AS match_id,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.minute') AS INT)            AS minute_v,
            JSON_VALUE(`value`, '$.payload.type.name')                          AS type_name,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.team.id') AS INT)           AS team_id,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.possession_team.id') AS INT) AS poss_team_id,
            CASE JSON_VALUE(`value`, '$.payload.type.name')
                WHEN 'Pass' THEN COALESCE(JSON_VALUE(`value`, '$.payload.pass.outcome.name'), 'Complete')
                WHEN 'Shot' THEN JSON_VALUE(`value`, '$.payload.shot.outcome.name')
                ELSE CAST(NULL AS STRING)
            END                                                                 AS outcome,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.shot.statsbomb_xg') AS DECIMAL(10,4)) AS xg
        FROM raw_events
    """)

    # dedup keep-first berdasarkan event_id, hanya event valid
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW deduped AS
        SELECT match_id, minute_v, type_name, team_id, poss_team_id, outcome, xg
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS rn
            FROM parsed
            WHERE is_json AND event_id IS NOT NULL AND type_name IS NOT NULL
              AND match_id IS NOT NULL AND minute_v IS NOT NULL
        )
        WHERE rn = 1
    """)

    t_env.execute_sql(f"""
        CREATE TABLE pg_fact_match_window (
            match_id INT, team_id INT, `window_start` INT,
            shots INT, xg_sum DECIMAL(6,4), passes INT,
            goals INT, shots_on_target INT, passes_completed INT,
            pressures INT, ball_recoveries INT, fouls_committed INT, possession_events INT,
            PRIMARY KEY (match_id, team_id, `window_start`) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{JDBC_URL}',
            'table-name' = 'fact_match_window',
            'username' = '{PG_USER}',
            'password' = '{PG_PASSWORD}',
            'sink.buffer-flush.max-rows' = '1000',
            'sink.buffer-flush.interval' = '2s',
            'sink.max-retries' = '3'
        )
    """)

    stmts = t_env.create_statement_set()
    stmts.add_insert_sql(f"""
        INSERT INTO pg_fact_match_window
        SELECT match_id, team_id, bucket,
               CAST(SUM(shots) AS INT),
               CAST(SUM(xg_v) AS DECIMAL(6,4)),
               CAST(SUM(passes) AS INT),
               CAST(SUM(goals) AS INT),
               CAST(SUM(shots_on_target) AS INT),
               CAST(SUM(passes_completed) AS INT),
               CAST(SUM(pressures) AS INT),
               CAST(SUM(ball_recoveries) AS INT),
               CAST(SUM(fouls_committed) AS INT),
               CAST(SUM(possession_events) AS INT)
        FROM (
            -- aksi oleh tim yang melakukan event
            SELECT match_id, team_id, minute_v AS bucket,
                   CASE WHEN type_name = 'Shot' THEN 1 ELSE 0 END AS shots,
                   CASE WHEN type_name = 'Shot' THEN COALESCE(xg, CAST(0 AS DECIMAL(10,4)))
                        ELSE CAST(0 AS DECIMAL(10,4)) END AS xg_v,
                   CASE WHEN type_name = 'Pass' THEN 1 ELSE 0 END AS passes,
                   CASE WHEN (type_name = 'Shot' AND outcome = 'Goal') OR type_name = 'Own Goal For'
                        THEN 1 ELSE 0 END AS goals,
                   CASE WHEN type_name = 'Shot' AND outcome IN ('Goal', 'Saved', 'Saved to Post')
                        THEN 1 ELSE 0 END AS shots_on_target,
                   CASE WHEN type_name = 'Pass' AND outcome = 'Complete' THEN 1 ELSE 0 END AS passes_completed,
                   CASE WHEN type_name = 'Pressure' THEN 1 ELSE 0 END AS pressures,
                   CASE WHEN type_name = 'Ball Recovery' THEN 1 ELSE 0 END AS ball_recoveries,
                   CASE WHEN type_name = 'Foul Committed' THEN 1 ELSE 0 END AS fouls_committed,
                   0 AS possession_events
            FROM deduped
            WHERE team_id IS NOT NULL
            UNION ALL
            -- penguasaan bola: dikreditkan ke tim yang sedang memegang bola
            SELECT match_id, poss_team_id AS team_id, minute_v AS bucket,
                   0, CAST(0 AS DECIMAL(10,4)), 0, 0, 0, 0, 0, 0, 0, 1
            FROM deduped
            WHERE poss_team_id IS NOT NULL AND type_name NOT IN ({NON_PLAY})
        ) t
        GROUP BY match_id, team_id, bucket
    """)
    stmts.execute()


if __name__ == "__main__":
    main()
