"""
Pemeriksaan isi data lake (mode batch, selesai sendiri).
Membaca Parquet di s3://raw dan s3://clean lalu menghitung baris, event unik, dan pertandingan.

Jalankan:
  docker exec flink-jobmanager flink run -py /opt/flink/jobs/lake_check.py
"""
from pyflink.table import EnvironmentSettings, TableEnvironment


def main():
    t_env = TableEnvironment.create(EnvironmentSettings.in_batch_mode())
    t_env.get_config().set("table.local-time-zone", "UTC")

    t_env.execute_sql("""
        CREATE TABLE lake_raw (
            raw_value STRING, kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP(3), dt STRING
        ) PARTITIONED BY (dt) WITH (
            'connector' = 'filesystem', 'path' = 's3://raw/match_events', 'format' = 'parquet'
        )
    """)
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
            'connector' = 'filesystem', 'path' = 's3://clean/events', 'format' = 'parquet'
        )
    """)

    print("\n=== RAW (semua pesan Kafka apa adanya) ===")
    t_env.execute_sql("""
        SELECT COUNT(*) AS baris_raw, COUNT(DISTINCT kafka_partition) AS partisi,
               MIN(kafka_offset) AS offset_min, MAX(kafka_offset) AS offset_max
        FROM lake_raw
    """).print()

    print("\n=== CLEAN (event valid, dedup) ===")
    t_env.execute_sql("""
        SELECT COUNT(*) AS baris_clean, COUNT(DISTINCT event_id) AS event_unik,
               COUNT(DISTINCT match_id) AS pertandingan, ROUND(SUM(CAST(xg AS DOUBLE)), 2) AS xg_total
        FROM lake_clean
    """).print()


if __name__ == "__main__":
    main()
