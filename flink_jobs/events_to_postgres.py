"""
Job Flink 1: Kafka (match_events) -> validasi -> dedup -> PostgreSQL (+ DLQ).

Alur:
  match_events (teks mentah)
      |-- parse + validasi (JSON rusak / field wajib hilang) --> events_dlq   (Kafka)
      |-- dedup berdasarkan event_id (keep-first, state di-TTL)
              |--> fact_event      (upsert)
              |--> fact_shot       (upsert, hanya event Shot)
              |--> dim_team / dim_player / dim_event_type (upsert)

Dijalankan sebagai job streaming (tanpa batas) dengan mode detached:
  docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/events_to_postgres.py

Idempoten: kalau event yang sama masuk lagi (replay, restart), dedup membuangnya, dan jika lolos
(state sudah kedaluwarsa) upsert Postgres (ON CONFLICT) tetap mencegah baris ganda.
"""
import os

from pyflink.table import EnvironmentSettings, TableEnvironment

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
PG_HOST = os.environ.get("PG_HOST", "postgres")
PG_DB = os.environ["POSTGRES_DB"]
PG_USER = os.environ["POSTGRES_USER"]
PG_PASSWORD = os.environ["POSTGRES_PASSWORD"]
# stringtype=unspecified: agar teks UUID dari Flink bisa masuk ke kolom bertipe uuid
JDBC_URL = f"jdbc:postgresql://{PG_HOST}:5432/{PG_DB}?stringtype=unspecified&reWriteBatchedInserts=true"


def jdbc_options(table: str) -> str:
    return f"""
        'connector' = 'jdbc',
        'url' = '{JDBC_URL}',
        'table-name' = '{table}',
        'username' = '{PG_USER}',
        'password' = '{PG_PASSWORD}',
        'sink.buffer-flush.max-rows' = '1000',
        'sink.buffer-flush.interval' = '2s',
        'sink.max-retries' = '3'
    """


def main():
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    cfg = t_env.get_config()
    cfg.set("pipeline.name", "football-events-to-postgres")
    cfg.set("parallelism.default", "2")
    cfg.set("execution.checkpointing.interval", "10 s")
    cfg.set("table.exec.state.ttl", "2 h")  # state dedup dibatasi; upsert Postgres jadi pengaman

    # ------------------------------------------------------------------ source
    t_env.execute_sql(f"""
        CREATE TABLE raw_events (
            `value` STRING,
            proc_time AS PROCTIME()
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'match_events',
            'properties.bootstrap.servers' = '{BOOTSTRAP}',
            'properties.group.id' = 'events-to-postgres',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'raw'
        )
    """)

    # ------------------------------------------------------------------ parse + validasi
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW parsed AS
        SELECT
            `value`,
            proc_time,
            `value` IS JSON OBJECT                                         AS is_json,
            JSON_VALUE(`value`, '$.payload.id')                            AS event_id,
            TRY_CAST(JSON_VALUE(`value`, '$.match_id') AS INT)             AS match_id,
            TRY_CAST(JSON_VALUE(`value`, '$.match_date') AS DATE)          AS match_date,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.index') AS INT)        AS event_index,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.period') AS INT)       AS period_v,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.minute') AS INT)       AS minute_v,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.second') AS INT)       AS second_v,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.type.id') AS INT)      AS event_type_id,
            JSON_VALUE(`value`, '$.payload.type.name')                     AS event_type_name,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.team.id') AS INT)      AS team_id,
            JSON_VALUE(`value`, '$.payload.team.name')                     AS team_name,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.player.id') AS INT)    AS player_id,
            JSON_VALUE(`value`, '$.payload.player.name')                   AS player_name,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.possession_team.id') AS INT) AS possession_team_id,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.location[0]') AS DECIMAL(6,2)) AS loc_x,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.location[1]') AS DECIMAL(6,2)) AS loc_y,
            TRY_CAST(COALESCE(JSON_VALUE(`value`, '$.payload.pass.end_location[0]'),
                              JSON_VALUE(`value`, '$.payload.carry.end_location[0]'),
                              JSON_VALUE(`value`, '$.payload.shot.end_location[0]')) AS DECIMAL(6,2)) AS end_loc_x,
            TRY_CAST(COALESCE(JSON_VALUE(`value`, '$.payload.pass.end_location[1]'),
                              JSON_VALUE(`value`, '$.payload.carry.end_location[1]'),
                              JSON_VALUE(`value`, '$.payload.shot.end_location[1]')) AS DECIMAL(6,2)) AS end_loc_y,
            CASE JSON_VALUE(`value`, '$.payload.type.name')
                WHEN 'Pass' THEN COALESCE(JSON_VALUE(`value`, '$.payload.pass.outcome.name'), 'Complete')
                WHEN 'Shot' THEN JSON_VALUE(`value`, '$.payload.shot.outcome.name')
                ELSE CAST(NULL AS STRING)
            END                                                            AS outcome,
            COALESCE(JSON_VALUE(`value`, '$.payload.under_pressure') = 'true', FALSE) AS under_pressure,
            TRY_CAST(REPLACE(REPLACE(JSON_VALUE(`value`, '$.event_time'), 'T', ' '), 'Z', '') AS TIMESTAMP(3)) AS event_time,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.shot.statsbomb_xg') AS DECIMAL(5,4)) AS xg,
            JSON_VALUE(`value`, '$.payload.shot.body_part.name')           AS body_part
        FROM raw_events
    """)

    t_env.execute_sql("""
        CREATE TEMPORARY VIEW checked AS
        SELECT *,
            CASE
                WHEN NOT is_json                  THEN 'invalid_json'
                WHEN event_id IS NULL             THEN 'missing_event_id'
                WHEN event_type_name IS NULL      THEN 'missing_event_type'
                WHEN match_id IS NULL             THEN 'missing_match_id'
                WHEN match_date IS NULL           THEN 'missing_match_date'
                WHEN minute_v IS NULL             THEN 'invalid_minute'
                ELSE CAST(NULL AS STRING)
            END AS reason
        FROM parsed
    """)

    # ------------------------------------------------------------------ dedup (keep first)
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW deduped AS
        SELECT event_id, match_id, match_date, event_index, period_v, minute_v, second_v,
               event_type_id, event_type_name, team_id, team_name, player_id, player_name,
               possession_team_id, loc_x, loc_y, end_loc_x, end_loc_y, outcome, under_pressure,
               event_time, xg, body_part
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS rn
            FROM checked
            WHERE reason IS NULL
        )
        WHERE rn = 1
    """)

    # ------------------------------------------------------------------ sink
    t_env.execute_sql(f"""
        CREATE TABLE dlq_sink (
            reason STRING,
            raw_value STRING,
            detected_at TIMESTAMP(3)
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'events_dlq',
            'properties.bootstrap.servers' = '{BOOTSTRAP}',
            'format' = 'json'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE pg_fact_event (
            event_id STRING, match_id INT, match_date DATE, event_index INT,
            `period` INT, `minute` INT, `second` INT,
            event_type_id INT, team_id INT, player_id INT, possession_team_id INT,
            loc_x DECIMAL(6,2), loc_y DECIMAL(6,2), end_loc_x DECIMAL(6,2), end_loc_y DECIMAL(6,2),
            outcome STRING, under_pressure BOOLEAN, event_time TIMESTAMP(3),
            PRIMARY KEY (event_id, match_date) NOT ENFORCED
        ) WITH ({jdbc_options('fact_event')})
    """)

    t_env.execute_sql(f"""
        CREATE TABLE pg_fact_shot (
            event_id STRING, match_id INT, team_id INT, player_id INT, `minute` INT,
            xg DECIMAL(5,4), outcome STRING, body_part STRING, is_goal BOOLEAN, on_target BOOLEAN,
            PRIMARY KEY (event_id) NOT ENFORCED
        ) WITH ({jdbc_options('fact_shot')})
    """)

    t_env.execute_sql(f"""
        CREATE TABLE pg_dim_team (
            team_id INT, team_name STRING,
            PRIMARY KEY (team_id) NOT ENFORCED
        ) WITH ({jdbc_options('dim_team')})
    """)
    t_env.execute_sql(f"""
        CREATE TABLE pg_dim_player (
            player_id INT, player_name STRING,
            PRIMARY KEY (player_id) NOT ENFORCED
        ) WITH ({jdbc_options('dim_player')})
    """)
    t_env.execute_sql(f"""
        CREATE TABLE pg_dim_event_type (
            event_type_id INT, event_type STRING,
            PRIMARY KEY (event_type_id) NOT ENFORCED
        ) WITH ({jdbc_options('dim_event_type')})
    """)

    # ------------------------------------------------------------------ satu job, beberapa insert
    stmts = t_env.create_statement_set()

    stmts.add_insert_sql("""
        INSERT INTO dlq_sink
        SELECT reason, `value`, CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))
        FROM checked
        WHERE reason IS NOT NULL
    """)

    stmts.add_insert_sql("""
        INSERT INTO pg_fact_event
        SELECT event_id, match_id, match_date, event_index, period_v, minute_v, second_v,
               event_type_id, team_id, player_id, possession_team_id,
               loc_x, loc_y, end_loc_x, end_loc_y, outcome, under_pressure, event_time
        FROM deduped
    """)

    stmts.add_insert_sql("""
        INSERT INTO pg_fact_shot
        SELECT event_id, match_id, team_id, player_id, minute_v, xg, outcome, body_part,
               outcome = 'Goal',
               outcome IN ('Goal', 'Saved', 'Saved to Post')
        FROM deduped
        WHERE event_type_name = 'Shot'
    """)

    stmts.add_insert_sql("""
        INSERT INTO pg_dim_team
        SELECT DISTINCT team_id, team_name FROM deduped WHERE team_id IS NOT NULL AND team_name IS NOT NULL
    """)
    stmts.add_insert_sql("""
        INSERT INTO pg_dim_player
        SELECT DISTINCT player_id, player_name FROM deduped WHERE player_id IS NOT NULL AND player_name IS NOT NULL
    """)
    stmts.add_insert_sql("""
        INSERT INTO pg_dim_event_type
        SELECT DISTINCT event_type_id, event_type_name FROM deduped WHERE event_type_id IS NOT NULL
    """)

    stmts.execute()  # dengan 'flink run -d' perintah ini kembali setelah job disubmit


if __name__ == "__main__":
    main()
