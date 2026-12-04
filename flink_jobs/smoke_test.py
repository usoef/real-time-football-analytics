"""
Smoke test Flink <-> Kafka (mode batch, selesai sendiri).

Membaca seluruh isi topic match_events (sampai offset terakhir saat job mulai) sebagai teks mentah,
lalu memeriksa isinya dengan fungsi JSON bawaan Flink SQL. Tujuannya hanya memastikan:
  1. image Flink + PyFlink + connector Kafka bekerja,
  2. Flink di dalam Docker bisa menjangkau Kafka (kafka:9092),
  3. amplop pesan bisa di-parse.

Jalankan:
  docker exec flink-jobmanager flink run -py /opt/flink/jobs/smoke_test.py
"""
from pyflink.table import EnvironmentSettings, TableEnvironment


def main():
    t_env = TableEnvironment.create(EnvironmentSettings.in_batch_mode())

    # format 'raw': satu pesan = satu string. Pesan rusak tidak membuat job gagal,
    # nanti dipakai untuk memisahkan event valid dan invalid (DLQ).
    t_env.execute_sql("""
        CREATE TABLE raw_events (
            `value` STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'match_events',
            'properties.bootstrap.servers' = 'kafka:9092',
            'properties.group.id' = 'smoke-test',
            'scan.startup.mode' = 'earliest-offset',
            'scan.bounded.mode' = 'latest-offset',
            'format' = 'raw'
        )
    """)

    print("\n=== Ringkasan isi topic match_events ===")
    t_env.execute_sql("""
        SELECT
            COUNT(*)                                          AS total_pesan,
            COUNT(JSON_VALUE(`value`, '$.payload.id'))        AS pesan_dengan_event_id,
            COUNT(DISTINCT JSON_VALUE(`value`, '$.payload.id')) AS event_id_unik,
            COUNT(DISTINCT JSON_VALUE(`value`, '$.match_id')) AS jumlah_pertandingan
        FROM raw_events
    """).print()

    print("\n=== 5 tipe event terbanyak ===")
    t_env.execute_sql("""
        SELECT JSON_VALUE(`value`, '$.payload.type.name') AS tipe_event, COUNT(*) AS jumlah
        FROM raw_events
        GROUP BY JSON_VALUE(`value`, '$.payload.type.name')
        ORDER BY jumlah DESC
        LIMIT 5
    """).print()


if __name__ == "__main__":
    main()
