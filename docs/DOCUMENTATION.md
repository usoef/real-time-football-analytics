# Documentation

Technical documentation for the Football Match Analytics pipeline. For setup see the [README](../README.md), for operating and testing see the [runbook](RUNBOOK.md).

## 1. Purpose and scope

Event data for a match is delivered as nested JSON, one file per match. Statistics can only be computed after the match, data quality is not monitored, and there is no structured model to query across matches.

The pipeline receives events as a stream, validates and deduplicates them, stores them in a star schema and a data lake, and serves statistics to a dashboard within a few seconds.

The source is historical data replayed on the match clock, so the feed is simulated. Everything downstream of Kafka behaves as it would with a live feed.

## 2. Architecture

```mermaid
flowchart TD
  SB["StatsBomb Open Data (JSON)"] --> P["Replay producer (Python)"]
  P --> K[("Kafka: match_events, match_meta, events_dlq")]
  K --> J4["Job 4 Lake"]
  K --> J1["Job 1 Events"]
  K --> J2["Job 2 Window"]
  K --> J3["Job 3 Meta"]
  J1 -- "bad events" --> K
  J1 --> PG[("PostgreSQL: star schema")]
  J2 --> PG
  J3 --> PG
  J4 --> S3[("Silo S3: raw, clean, checkpoints")]
  PG --> G["Grafana"]
```

| Component | Version | Role |
|---|---|---|
| Kafka | apache/kafka 3.8.0, KRaft, one broker | Buffer and replay log |
| Flink | 1.18.1 with PyFlink | Stream processing in SQL |
| Flink connectors | Kafka 3.1.0-1.18, JDBC 3.1.2-1.18, Parquet 1.18.1, PostgreSQL driver 42.7.3, S3 plugin | I/O |
| PostgreSQL | 16 | Serving layer |
| Silo | pgsty/silo, S3-compatible | Data lake and Flink checkpoints |
| Grafana | 11.2.0 | Dashboard, provisioned from files |
| Producer | Python 3.10, confluent-kafka | Replay and fault injection |

Flink runs one JobManager and one TaskManager with 6 slots and 3 GB. Checkpoints go to `s3://flink-checkpoints` with the RocksDB state backend.

## 3. Data flow

### Topics

| Topic | Partitions | Key | Content |
|---|---|---|---|
| `match_events` | 3 | `match_id` | One message per match event |
| `match_meta` | 1 | `match_id` | Match metadata: competition, teams, score, week, stadium |
| `events_dlq` | 1 | none | Rejected messages with the reason |

Keying on `match_id` keeps the events of one match in order within a partition.

### Message envelope

```json
{
  "schema_version": 1,
  "replay_run_id": "run-20261129-091648",
  "match_id": 3754097,
  "match_date": "2015-08-08",
  "competition_id": 2,
  "season_id": 27,
  "event_time": "2026-11-29T02:16:50.173Z",
  "produced_at": "2026-11-29T02:16:50.801Z",
  "payload": { "...the StatsBomb event as is..." }
}
```

`event_time` is the replay clock and `produced_at` is the send time, both in UTC. End-to-end latency is `ingested_at` in PostgreSQL minus `event_time`. It is only meaningful in live mode.

### Replay producer

`producers/replay_producer.py` replays matches in waves of 10, the size of a matchday. The events of a wave are merged and ordered by match clock, so `event_time` stays consistent across matches.

- `live` mode follows the match clock, sped up by `--speed` (60x turns 90 minutes into about 1.7). `backfill` mode sends as fast as possible.
- Fault injection is off by default: `--dup-rate` sends events twice, `--bad-rate` corrupts them (missing `id` or `type`, a text `minute`, or broken JSON), and `--late-rate` holds events back by 1 to 200 messages. Injected IDs are written to `logs/injected_<run_id>.json`.
- `--skip` and `--limit` select matches, `--meta-only` sends metadata only, and `--dry-run` sends nothing.

## 4. Flink jobs

All jobs read from the earliest offset. Postgres sinks are idempotent.

| Job | Consumer group | Input | Logic | Output | Parallelism |
|---|---|---|---|---|---|
| `football-events-to-postgres` | `events-to-postgres` | `match_events` | Parse, validate, deduplicate, flatten | `fact_event`, `fact_shot`, `dim_team`, `dim_player`, `dim_event_type`, DLQ | 2 |
| `football-match-window` | `match-window-agg` | `match_events` | Deduplicate, aggregate per match, team and minute | `fact_match_window` | 1 |
| `football-match-meta` | `match-meta-to-postgres` | `match_meta` | Parse metadata | `dim_match`, `dim_competition` | 1 |
| `football-events-to-lake` | `events-to-lake` | `match_events` | Raw as received; clean is validated, deduplicated and flattened | Parquet on Silo | 1 |

**Validation.** A message is rejected with one of these reasons: `invalid_json`, `missing_event_id`, `missing_event_type`, `missing_match_id`, `missing_match_date`, `invalid_minute`.

**Deduplication.** The first event per `event_id` is kept, with the state bounded by a 2 hour TTL. The upsert on the Postgres primary key is the second line of defence.

**Aggregation.** Job 2 uses a keyed aggregate on (match, team, minute) instead of Flink time windows. The match minute is not the replay clock and every wave restarts at minute 0, so a watermark would drop later waves as late. A keyed aggregate puts late events in the right minute because the result is upserted. Mini-batching limits how often Postgres is updated.

**Delivery guarantees.** Checkpoints store Kafka offsets and state every 10 seconds, and 30 seconds for the lake job. The Postgres sinks are at-least-once but idempotent. The Parquet sink commits on checkpoints. The DLQ sink uses the default at-least-once setting, so after a recovery a bad event can appear twice.

**Restarts.** The JobManager has no high availability, so jobs are lost when the container is re-created. Submit them again with `scripts\submit_all_jobs.ps1`. This is safe for Postgres. Empty the lake buckets first, otherwise the lake gets duplicates.

## 5. Data model

A star schema keyed on business keys, which are the StatsBomb IDs. There are no foreign key constraints because rows arrive in no fixed order. Consistency is checked by reconciliation.

| Table | Grain | Key | Main columns |
|---|---|---|---|
| `fact_event` | one event | `(event_id, match_date)` | type, team, player, minute, location, outcome, `under_pressure`, `event_time` |
| `fact_shot` | one shot | `event_id` | `xg`, `outcome`, `body_part`, `is_goal`, `on_target` |
| `fact_match_window` | match, team, minute | `(match_id, team_id, window_start)` | `shots`, `xg_sum`, `passes`, `passes_completed`, `goals`, `shots_on_target`, `pressures`, `ball_recoveries`, `fouls_committed`, `possession_events` |
| `dim_match` | one match | `match_id` | date, home and away team, final score, `match_week`, `kick_off`, `stadium_name` |
| `dim_competition` | competition and season | `(competition_id, season_id)` | names, country |
| `dim_team`, `dim_player`, `dim_event_type` | one entity | `*_id` | name |
| `dim_date` | one day | `date_key` | 731 days, 2015 and 2016 |

Views: `v_match_minute` adds the possession percentage per minute, and `v_match_cumulative` holds running totals of xG, goals and shots.

`fact_event` is declared as range-partitioned on `match_date` with an index on `(match_id, event_index)`. Only the default partition exists today, so all rows share one partition.

### Metric rules

| Metric | Rule |
|---|---|
| Completed pass | A pass without an `outcome` field. In the source only failed passes have one. |
| Shot on target | Outcome `Goal`, `Saved` or `Saved to Post` |
| Team goals | Shots with outcome `Goal` plus `Own Goal For` events for that team. `Own Goal Against` is ignored so a goal is not counted twice. |
| xG | `statsbomb_xg` of the shot |
| Pressures, recoveries, fouls | Count of `Pressure`, `Ball Recovery` and `Foul Committed` events |
| Possession | Events while the team holds the ball, excluding non-play types such as Starting XI, Half Start, Half End and Substitution. The percentage is computed in the view. |

Possession is an estimate based on event counts, not time on the ball, and it is noisy per minute. The dashboard shows it per 15 minutes. StatsBomb minutes run on across periods, so first-half stoppage time can share a bucket with the start of the second half.

## 6. Data lake

| Layer | Path | Content |
|---|---|---|
| Raw | `s3://raw/match_events/dt=<ingest date>/` | Every message as received, with Kafka partition, offset and timestamp |
| Clean | `s3://clean/events/competition_id=../season_id=../match_date=YYYY-MM-DD/` | Valid, deduplicated, flattened events |
| Checkpoints | `s3://flink-checkpoints/` | Flink checkpoints |

Files are Parquet with Snappy compression. Files close on each checkpoint, so many small files accumulate and nothing compacts them. File names have no `.parquet` suffix but are valid Parquet. The date partition is a string, because a DATE column produced day numbers in the folder names.

## 7. Dashboard

The Grafana dashboard refreshes every 5 seconds and has a match selector. Panel titles are in Indonesian.

| Panel title | Shows |
|---|---|
| Info pertandingan | Week, date, kick-off time from the metadata, stadium, competition |
| Status pertandingan | Not started, in progress, half-time or finished, based on `Half Start` and `Half End` events |
| Menit pertandingan | Highest minute received so far |
| Data terakhir masuk | Seconds since the last event of the match arrived |
| Skor live | Goals per team |
| Statistik tim (kumulatif) | Goals, xG, shots, on target, pass accuracy, passes, pressures, recoveries, fouls |
| xG kumulatif per menit | Running xG per team |
| Possession per 15 menit (%) | Possession per 15 minute block |
| Pressure per 15 menit | Pressures per block |
| Log tembakan | Shot list with minute, player, xG, outcome, body part |
| Event masuk ke database per menit, Latensi end-to-end p95 | Pipeline throughput and latency, over the dashboard time range |
| Klasemen sementara | League table computed from pipeline goals for finished matches. It is not the official table and only covers loaded matches. |

A match counts as finished when its second-half `Half End` event has arrived.

## 8. Testing and results

| Check | Result |
|---|---|
| Source profile | 380 matches, 1,313,773 events, 3,457 per match on average (2,670 to 4,264), 33 event types, no duplicate IDs, 0.36% without player, 0.61% without location, 988 goals from shots and 38 own goals |
| Source vs database | Event, shot and 10 aggregate measures match exactly for 10 matches |
| Pipeline score vs official score | 100 of 100 matches match |
| Deduplication | 379 injected duplicates, none in `fact_event` |
| Dead-letter queue | 168 of 168 injected bad events quarantined |
| Late events | 341 injected, aggregates unchanged |
| Lake | Raw equals the Kafka message count, clean distinct events equals `fact_event` |
| Latency, live 60x, 35,005 events | Mean 1.98 s, p95 4.51 s, max 6.53 s |
| Capacity, backfill, all jobs running | 213 to 328 events per second |
| Crash recovery | Procedure in the runbook, phase E |

Reconciliation compares `scripts/verify_subset.py`, which computes expected values from the source files, against queries on PostgreSQL.

## 9. Performance

The bottleneck is TaskManager CPU, at 283 to 454% of roughly 600%. PostgreSQL stays at 3 to 10%. Each job parses the same raw JSON with dozens of `JSON_VALUE` calls per event. Setting `synchronous_commit=off` and `reWriteBatchedInserts` made no difference and were removed.

A real matchday produces about 5 to 7 events per second, so measured capacity has 30 to 50 times headroom. A 60x replay is a stress test close to the limit, which explains the 4.5 s p95. A full-season backfill of 1.3 million events takes roughly 1 to 1.7 hours.

## 10. Design decisions

| Decision | Alternative | Reason | Cost |
|---|---|---|---|
| Streaming with Kafka and Flink | Daily batch | Statistics are needed during the match | More to operate |
| Python producer | NiFi | Control over replay and fault injection, less memory | No visual flow editor |
| Four separate jobs | One job | A lake failure does not affect the serving path | JSON is parsed repeatedly |
| Business keys | Surrogate keys | No lookups in a stream | No dimension history |
| No foreign keys | Enforced constraints | Rows arrive in any order | Integrity is checked, not enforced |
| Keyed aggregation | Event-time windows and watermarks | Match minute differs from replay clock | State per key, bounded by TTL |
| Silo | MinIO | The official MinIO image is no longer published | Community fork |
| Grafana only | Metabase | Refreshes in seconds | Less ad hoc analysis |
| Parquet written by Flink | Iceberg | Simpler | Small files, no compaction |

## 11. Limitations and next steps

Limitations: replayed source, single node without high availability, jobs not persisted across restarts, small Parquet files, repeated JSON parsing, only the default Postgres partition, estimated possession, unofficial league table, at-least-once DLQ, no TLS or authentication.

Next steps: parse once and publish typed events to a second topic, Iceberg or scheduled compaction, high availability with savepoints, multi-broker Kafka, alerting, Airflow for backfills and quality checks, a second source for independent score checks, monthly partitions in PostgreSQL.

## 12. Operations

See the [runbook](RUNBOOK.md). In short:

- Start with `docker compose --profile stream up -d`, then `scripts\submit_all_jobs.ps1`.
- Cancel jobs with `scripts\cancel_jobs.ps1`. `flink cancel` does not work in this image.
- Pause with `docker compose --profile stream stop`. Avoid `down -v`.
- Kafka writes its log to the `kafka_data` volume (`KAFKA_LOG_DIRS`), so topics survive `down`.

## 13. Attribution

Data: [StatsBomb Open Data](https://github.com/hudl/open-data). Publications based on this data must credit StatsBomb and use their logo, available in the [media pack](https://statsbomb.com/media-pack/).
