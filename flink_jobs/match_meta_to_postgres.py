"""
Job Flink 3: Kafka (match_meta) -> dim_match + dim_competition (upsert).

Metadata pertandingan dikirim producer ke topic match_meta (satu pesan per pertandingan).
Struktur payload mengikuti file StatsBomb matches/<competition_id>/<season_id>.json:
  competition.{competition_id, competition_name, country_name}, season.{season_id, season_name},
  home_team.{home_team_id}, away_team.{away_team_id}, home_score, away_score

Jalankan:
  docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/match_meta_to_postgres.py
"""
import os

from pyflink.table import EnvironmentSettings, TableEnvironment

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
PG_HOST = os.environ.get("PG_HOST", "postgres")
PG_DB = os.environ["POSTGRES_DB"]
PG_USER = os.environ["POSTGRES_USER"]
PG_PASSWORD = os.environ["POSTGRES_PASSWORD"]
JDBC_URL = f"jdbc:postgresql://{PG_HOST}:5432/{PG_DB}?stringtype=unspecified"


def jdbc_options(table: str) -> str:
    return f"""
        'connector' = 'jdbc',
        'url' = '{JDBC_URL}',
        'table-name' = '{table}',
        'username' = '{PG_USER}',
        'password' = '{PG_PASSWORD}',
        'sink.buffer-flush.max-rows' = '200',
        'sink.buffer-flush.interval' = '1s',
        'sink.max-retries' = '3'
    """


def main():
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    cfg = t_env.get_config()
    cfg.set("pipeline.name", "football-match-meta")
    cfg.set("parallelism.default", "1")
    cfg.set("execution.checkpointing.interval", "10 s")

    t_env.execute_sql(f"""
        CREATE TABLE raw_meta (
            `value` STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'match_meta',
            'properties.bootstrap.servers' = '{BOOTSTRAP}',
            'properties.group.id' = 'match-meta-to-postgres',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'raw'
        )
    """)

    t_env.execute_sql("""
        CREATE TEMPORARY VIEW meta AS
        SELECT
            TRY_CAST(JSON_VALUE(`value`, '$.match_id') AS INT)                              AS match_id,
            TRY_CAST(JSON_VALUE(`value`, '$.match_date') AS DATE)                           AS match_date,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.competition.competition_id') AS INT)    AS competition_id,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.season.season_id') AS INT)              AS season_id,
            JSON_VALUE(`value`, '$.payload.competition.competition_name')                   AS competition_name,
            JSON_VALUE(`value`, '$.payload.season.season_name')                             AS season_name,
            JSON_VALUE(`value`, '$.payload.competition.country_name')                       AS country_name,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.home_team.home_team_id') AS INT)        AS home_team_id,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.away_team.away_team_id') AS INT)        AS away_team_id,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.home_score') AS INT)                    AS home_score,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.away_score') AS INT)                    AS away_score,
            TRY_CAST(JSON_VALUE(`value`, '$.payload.match_week') AS INT)                    AS match_week,
            JSON_VALUE(`value`, '$.payload.kick_off')                                       AS kick_off,
            JSON_VALUE(`value`, '$.payload.stadium.name')                                   AS stadium_name
        FROM raw_meta
        WHERE `value` IS JSON OBJECT
    """)

    t_env.execute_sql(f"""
        CREATE TABLE pg_dim_match (
            match_id INT, competition_id INT, season_id INT, match_date DATE,
            home_team_id INT, away_team_id INT, home_score INT, away_score INT,
            match_week INT, kick_off STRING, stadium_name STRING,
            PRIMARY KEY (match_id) NOT ENFORCED
        ) WITH ({jdbc_options('dim_match')})
    """)
    t_env.execute_sql(f"""
        CREATE TABLE pg_dim_competition (
            competition_id INT, season_id INT, competition_name STRING,
            season_name STRING, country_name STRING,
            PRIMARY KEY (competition_id, season_id) NOT ENFORCED
        ) WITH ({jdbc_options('dim_competition')})
    """)

    stmts = t_env.create_statement_set()
    stmts.add_insert_sql("""
        INSERT INTO pg_dim_match
        SELECT match_id, competition_id, season_id, match_date,
               home_team_id, away_team_id, home_score, away_score,
               match_week, kick_off, stadium_name
        FROM meta
        WHERE match_id IS NOT NULL AND match_date IS NOT NULL
    """)
    stmts.add_insert_sql("""
        INSERT INTO pg_dim_competition
        SELECT DISTINCT competition_id, season_id, competition_name, season_name, country_name
        FROM meta
        WHERE competition_id IS NOT NULL AND season_id IS NOT NULL
    """)
    stmts.execute()


if __name__ == "__main__":
    main()
