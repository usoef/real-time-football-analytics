"""
Smoke test for Flink and Kafka (batch mode, finishes on its own).

Reads everything currently in match_events as raw text and inspects it with Flink's JSON
functions. It only checks that:
  1. the Flink image, PyFlink and the Kafka connector work,
  2. Flink inside Docker can reach Kafka (kafka:9092),
  3. the message envelope can be parsed.

Run:
  docker exec flink-jobmanager flink run -py /opt/flink/jobs/smoke_test.py
"""
from pyflink.table import EnvironmentSettings, TableEnvironment


def main():
    t_env = TableEnvironment.create(EnvironmentSettings.in_batch_mode())

    # 'raw' format: one message = one string, so a broken message does not fail the job.
    # The real jobs use the same trick to split valid events from bad ones (DLQ).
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

    print("\n=== match_events summary ===")
    t_env.execute_sql("""
        SELECT
            COUNT(*)                                            AS total_messages,
            COUNT(JSON_VALUE(`value`, '$.payload.id'))          AS with_event_id,
            COUNT(DISTINCT JSON_VALUE(`value`, '$.payload.id')) AS distinct_event_ids,
            COUNT(DISTINCT JSON_VALUE(`value`, '$.match_id'))   AS matches
        FROM raw_events
    """).print()

    print("\n=== Top 5 event types ===")
    t_env.execute_sql("""
        SELECT JSON_VALUE(`value`, '$.payload.type.name') AS event_type, COUNT(*) AS total
        FROM raw_events
        GROUP BY JSON_VALUE(`value`, '$.payload.type.name')
        ORDER BY total DESC
        LIMIT 5
    """).print()


if __name__ == "__main__":
    main()
