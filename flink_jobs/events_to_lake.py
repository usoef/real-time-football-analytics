"""
Job Flink 4: Kafka (match_events) -> data lake Parquet di MinIO/Silo (S3-compatible).

Dua layer, ditulis oleh satu job:
  RAW   s3://raw/match_events/dt=<tanggal ingest>/        : semua pesan apa adanya (termasuk rusak/duplikat),
                                                             plus metadata Kafka (partition, offset, timestamp)
  CLEAN s3://clean/events/competition_id=../season_id=../match_date=../ : event valid, sudah dedup dan diratakan

Catatan:
  * Writer Parquet menutup file pada setiap checkpoint (interval 30 dtk), jadi file kecil bermunculan.
    Pada produksi perlu compaction; ini dicatat sebagai keterbatasan/rekomendasi.
  * Job ini terpisah dari job Postgres supaya kegagalan di lake tidak mengganggu jalur serving.

Jalankan:
  docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/events_to_lake.py
"""
import os

from pyflink.table import EnvironmentSettings, TableEnvironment

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")


def main():
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    cfg = t_env.get_config()
    cfg.set("pipeline.name", "football-events-to-lake")
    cfg.set("parallelism.default", "1")
    cfg.set("execution.checkpointing.interval", "30 s")
    cfg.set("table.exec.state.ttl", "2 h")
    cfg.set("table.local-time-zone", "UTC")

    t_env.execute_sql(f"""
        CREATE TABLE raw_events (
            `value` STRING,
            kafka_partition INT METADATA FROM 'partition' VIRTUAL,
            kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
            kafka_ts TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
            proc_time AS PROCTIME()
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'match_events',
            'properties.bootstrap.servers' = '{BOOTSTRAP}',
            'properties.group.id' = 'events-to-lake',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'raw'
        )
    """)

    # ------------------------------------------------------------------ sink RAW
    t_env.execute_sql("""
        CREATE TABLE lake_raw (
            raw_value STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            kafka_ts TIMESTAMP(3),
            dt STRING
        ) PARTITIONED BY (dt) WITH (
            'connector' = 'filesystem',
            'path' = 's3://raw/match_events',
            'format' = 'parquet',
            'parquet.compression' = 'SNAPPY'
        )
    """)

    # ------------------------------------------------------------------ sink CLEAN
    t_env.execute_sql("""
        CREATE TABLE lake_clean (
            event_id STRING, match_id INT, event_index INT,
            `period` INT, `minute` INT, `second` INT,
            event_type_id INT, event_type STRING,
            team_id INT, team_name STRING, player_id INT, player_name STRING,
            possession_team_id INT,
            loc_x DECIMAL(6,2), loc_y DECIMAL(6,2), end_loc_x DECIMAL(6,2), end_loc_y DECIMAL(6,2),
            outcome STRING, under_pressure BOOLEAN, event_time TIMESTAMP(3),
            xg DECIMAL(5,4), body_part STRING,
            competition_id INT, season_id INT, match_date STRING
        ) PARTITIONED BY (competition_id, season_id, match_date) WITH (
            'connector' = 'filesystem',
            'path' = 's3://clean/events',
            'format' = 'parquet',
            'parquet.compression' = 'SNAPPY'
        )
    """)

    # ------------------------------------------------------------------ parse + validasi + dedup (logika sama dengan job 1)
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW parsed AS
        SELECT
            proc_time,
            `value` IS JSON OBJECT                                         AS is_json,
            JSON_VALUE(`value`, '$.payload.id')                            AS event_id,
            TRY_CAST(JSON_VALUE(`value`, '$.match_id') AS INT)             AS match_id,
            TRY_CAST(JSON_VALUE(`value`, '$.match_date') AS DATE)          AS match_date,
            TRY_CAST(JSON_VALUE(`value`, '$.competition_id') AS INT)       AS competition_id,
            TRY_CAST(JSON_VALUE(`value`, '$.season_id') AS INT)            AS season_id,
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
        CREATE TEMPORARY VIEW deduped AS
        SELECT event_id, match_id, event_index, period_v, minute_v, second_v,
               event_type_id, event_type_name, team_id, team_name, player_id, player_name,
               possession_team_id, loc_x, loc_y, end_loc_x, end_loc_y, outcome, under_pressure,
               event_time, xg, body_part, competition_id, season_id, match_date
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS rn
            FROM parsed
            WHERE is_json AND event_id IS NOT NULL AND event_type_name IS NOT NULL
              AND match_id IS NOT NULL AND match_date IS NOT NULL AND minute_v IS NOT NULL
              AND competition_id IS NOT NULL AND season_id IS NOT NULL
        )
        WHERE rn = 1
    """)

    stmts = t_env.create_statement_set()
    stmts.add_insert_sql("""
        INSERT INTO lake_raw
        SELECT `value`, kafka_partition, kafka_offset, CAST(kafka_ts AS TIMESTAMP(3)),
               DATE_FORMAT(CAST(kafka_ts AS TIMESTAMP(3)), 'yyyy-MM-dd')
        FROM raw_events
    """)
    stmts.add_insert_sql("""
        INSERT INTO lake_clean
        SELECT event_id, match_id, event_index, period_v, minute_v, second_v,
               event_type_id, event_type_name, team_id, team_name, player_id, player_name,
               possession_team_id, loc_x, loc_y, end_loc_x, end_loc_y, outcome, under_pressure,
               event_time, xg, body_part, competition_id, season_id,
               CAST(match_date AS STRING)   -- teks 'yyyy-MM-dd' agar nama folder terbaca (DATE jadi angka hari)
        FROM deduped
    """)
    stmts.execute()


if __name__ == "__main__":
    main()
