# Runbook

How to reset the stack, run the test phases and fix common problems. All commands are PowerShell, run from the project folder. Replace `de_user` and `football` if your `.env` differs.

A full run takes about 1.5 to 2.5 hours, mostly waiting for the jobs to catch up with Kafka.

## 0. Rules

| Do not | Why | Instead |
|---|---|---|
| `docker compose down -v` outside a reset | Deletes Kafka, Postgres, Silo and Grafana data | Use it only in step 2 |
| `flink cancel` | Fails because the Hadoop jar bundles an old commons-cli | `scripts\cancel_jobs.ps1` or the UI on port 8081 |
| Re-submit the lake job without emptying the buckets | Raw and clean layers get duplicates | Empty them first, see phase F |
| Replay the same matches and expect new data | Writes are idempotent, so nothing changes | Use `--skip` to pick new matches |

To pause: `docker compose --profile stream stop`. To resume: `docker compose --profile stream start`, then submit the jobs again.

## 1. Prerequisites

- [ ] Docker Desktop is running and `docker info | Select-String "Total Memory"` shows about 9 GiB (`.wslconfig`: `memory=9GB`, `processors=6`)
- [ ] `.env` exists and is filled in
- [ ] `(Get-ChildItem data\statsbomb\events).Count` is 380, and the same for `lineups`
- [ ] `pip install -r producers/requirements.txt` has run
- [ ] At least 10 GB of free disk
- [ ] The Flink image is built: `docker compose --profile stream build`

## 2. Reset and start

```powershell
docker compose --profile stream down -v
docker compose --profile stream up -d
docker compose ps
```

`kafka` and `postgres` should be healthy. `kafka-init` and `minio-init` exit with code 0.

Check the infrastructure:

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec postgres psql -U de_user -d football -c "\dt"
docker exec postgres psql -U de_user -d football -c "SELECT count(*) FROM dim_date;"
docker compose run --rm --entrypoint aws minio-init --endpoint-url http://minio:9000 s3 ls
Invoke-RestMethod http://localhost:8081/overview | Select-Object taskmanagers, slots-total, slots-available
```

| Check | Expected |
|---|---|
| Topics | `events_dlq`, `match_events`, `match_meta` |
| Tables | The `dim_*` and `fact_*` tables including `fact_event_default`. `dim_date` has 731 rows. |
| Buckets | `raw`, `clean`, `flink-checkpoints` |
| Flink | 1 TaskManager, 6 slots |
| Grafana | http://localhost:3000, datasource `Football Postgres` passes Save & test, dashboard is in the Football folder |

## 3. Submit the jobs

```powershell
powershell -ExecutionPolicy Bypass -File scripts\submit_all_jobs.ps1
docker exec flink-jobmanager flink list
```

All four jobs should be RUNNING and show completed checkpoints in the UI after about 30 seconds. Confirm checkpoints reach Silo:

```powershell
docker compose run --rm --entrypoint aws minio-init --endpoint-url http://minio:9000 s3 ls s3://flink-checkpoints/ --recursive | Select-Object -First 5
```

If nothing is listed, stop here. The recovery test needs working checkpoints.

## 4. Test phases

### Helpers

Wait until every LAG column is 0:

```powershell
foreach ($g in "events-to-postgres","match-window-agg","events-to-lake","match-meta-to-postgres") { docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $g }
```

Message counts (add up the partitions):

```powershell
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic match_events
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic events_dlq
```

The SQL below selects matches with `ORDER BY match_date, kick_off, match_id`, the same order as the producer. `OFFSET` and `LIMIT` must equal the producer's `--skip` and `--limit`.

### Phase A: baseline backfill, matches 1 to 20

```powershell
python producers/replay_producer.py --limit 20 --mode backfill
```

Wait for lag 0, about 5 to 7 minutes. Expected values from the source files:

```powershell
python scripts/verify_subset.py --limit 20
```

Values in the database:

```powershell
docker exec postgres psql -U de_user -d football -c "SELECT count(*) AS events, count(DISTINCT event_id) AS distinct_events FROM fact_event WHERE match_id IN (SELECT match_id FROM dim_match ORDER BY match_date, kick_off, match_id OFFSET 0 LIMIT 20);"
docker exec postgres psql -U de_user -d football -c "SELECT count(*) AS shots, sum(is_goal::int) AS goals, sum(on_target::int) AS on_target, round(sum(xg),2) AS xg FROM fact_shot WHERE match_id IN (SELECT match_id FROM dim_match ORDER BY match_date, kick_off, match_id OFFSET 0 LIMIT 20);"
docker exec postgres psql -U de_user -d football -c "SELECT sum(shots) AS shots, round(sum(xg_sum),2) AS xg, sum(passes) AS passes, sum(passes_completed) AS passes_ok, sum(goals) AS goals, sum(shots_on_target) AS on_target, sum(pressures) AS pressures, sum(ball_recoveries) AS recoveries, sum(fouls_committed) AS fouls, sum(possession_events) AS possession FROM fact_match_window WHERE match_id IN (SELECT match_id FROM dim_match ORDER BY match_date, kick_off, match_id OFFSET 0 LIMIT 20);"
docker exec flink-jobmanager flink run -py /opt/flink/jobs/lake_check.py
```

Pass when every database value equals the `verify_subset` output, `events` equals `distinct_events` (69,834 for the first 20 matches), `distinct_events` in the clean layer equals the row count of `fact_event`, and `raw_rows` equals the Kafka message count. Record the numbers.

### Phase B: fault injection

```powershell
python producers/replay_producer.py --limit 10 --mode backfill --dup-rate 0.01 --bad-rate 0.005 --late-rate 0.01
```

After lag 0:

```powershell
docker exec postgres psql -U de_user -d football -c "SELECT count(*) AS total, count(DISTINCT event_id) AS distinct_events FROM fact_event;"
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic events_dlq
python -c "import json,glob;f=sorted(glob.glob('logs/injected_*.json'))[-1];d=json.load(open(f));print(f);print(d['stats'])"
```

Pass when `fact_event` is unchanged from phase A, the DLQ message count equals `bad_injected`, and the phase A aggregate query returns the same values. Open Kafka UI at http://localhost:8085 and look at the `reason` field in `events_dlq`.

### Phase C: live demo and latency

```powershell
python producers/replay_producer.py --skip 20 --limit 10 --mode live --speed 60
```

Reload the dashboard with Ctrl+F5, pick one of the new matches and watch the status, minute, score and xG change. The run takes about 2 minutes. Afterwards:

```powershell
docker exec postgres psql -U de_user -d football -c "SELECT count(*) AS events, round(avg(extract(epoch from (ingested_at - event_time)))::numeric,2) AS mean_s, round((percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch from (ingested_at - event_time))))::numeric,2) AS p95_s, round(max(extract(epoch from (ingested_at - event_time)))::numeric,2) AS max_s FROM fact_event WHERE match_id IN (SELECT match_id FROM dim_match ORDER BY match_date, kick_off, match_id OFFSET 20 LIMIT 10);"
```

Pass when p95 is under 5 seconds. Latency is only valid in live mode. Take screenshots while a match is in progress and after it finishes.

### Phase D: capacity

```powershell
python producers/replay_producer.py --skip 30 --limit 20 --mode backfill
docker stats --no-stream
```

Run `docker stats --no-stream` two or three times while the jobs work. When `fact_event` stops growing:

```powershell
docker exec postgres psql -U de_user -d football -c "SELECT count(*) AS events, round(extract(epoch from (max(ingested_at) - min(ingested_at)))::numeric,1) AS seconds, round((count(*) / NULLIF(extract(epoch from (max(ingested_at) - min(ingested_at))),0))::numeric) AS events_per_s FROM fact_event WHERE match_id IN (SELECT match_id FROM dim_match ORDER BY match_date, kick_off, match_id OFFSET 30 LIMIT 20);"
```

Record events per second and the CPU of `flink-taskmanager`, `postgres`, `kafka` and `minio`.

### Phase E: crash recovery

```powershell
python producers/replay_producer.py --skip 50 --limit 20 --mode backfill
```

After 60 to 90 seconds, while Flink is still working:

```powershell
docker kill flink-taskmanager
```

Wait about 10 seconds, then:

```powershell
docker start flink-taskmanager
docker exec flink-jobmanager flink list
```

Within one or two minutes all four jobs should be RUNNING again, restored from the last checkpoint without any action from you. After lag 0:

```powershell
python scripts/verify_subset.py --skip 50 --limit 20
docker exec postgres psql -U de_user -d football -c "SELECT count(*) AS events, count(DISTINCT event_id) AS distinct_events FROM fact_event WHERE match_id IN (SELECT match_id FROM dim_match ORDER BY match_date, kick_off, match_id OFFSET 50 LIMIT 20);"
docker exec postgres psql -U de_user -d football -c "SELECT sum(shots) AS shots, round(sum(xg_sum),2) AS xg, sum(passes) AS passes, sum(goals) AS goals, sum(pressures) AS pressures, sum(possession_events) AS possession FROM fact_match_window WHERE match_id IN (SELECT match_id FROM dim_match ORDER BY match_date, kick_off, match_id OFFSET 50 LIMIT 20);"
docker exec flink-jobmanager flink run -py /opt/flink/jobs/lake_check.py
```

Pass when the jobs recover on their own, nothing is lost or duplicated, and the clean layer matches `fact_event`. Record how long recovery took. If a job fails, save the text of its Exceptions tab.

### Phase F: Kafka durability

Note the offsets and the data size:

```powershell
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic match_events
docker exec kafka sh -c "du -sh /var/lib/kafka/data"
```

The size should be far above 4 KB. Re-create the containers without removing volumes:

```powershell
docker compose --profile stream down
docker compose --profile stream up -d
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic match_events
```

Pass when the offsets are identical. The Flink jobs are gone, so empty the lake and submit them again:

```powershell
docker compose run --rm --entrypoint aws minio-init --endpoint-url http://minio:9000 s3 rm s3://clean/events --recursive
docker compose run --rm --entrypoint aws minio-init --endpoint-url http://minio:9000 s3 rm s3://raw/match_events --recursive
powershell -ExecutionPolicy Bypass -File scripts\submit_all_jobs.ps1
```

Wait for lag 0, which can take several minutes to over half an hour, then run `lake_check` and compare with `fact_event`.

### Phase G: final audit

```powershell
docker exec postgres psql -U de_user -d football -c "SELECT count(*) AS matches, count(*) FILTER (WHERE s.ph = m.home_score AND s.pa = m.away_score) AS matching FROM dim_match m JOIN LATERAL (SELECT COALESCE(SUM(goals) FILTER (WHERE team_id = m.home_team_id),0) AS ph, COALESCE(SUM(goals) FILTER (WHERE team_id = m.away_team_id),0) AS pa FROM fact_match_window WHERE match_id = m.match_id) s ON true;"
docker exec postgres psql -U de_user -d football -c "SELECT (SELECT count(*) FROM fact_event) AS events, (SELECT count(*) FROM fact_shot) AS shots, (SELECT count(*) FROM dim_match) AS matches, (SELECT count(*) FROM dim_team) AS teams, (SELECT count(*) FROM dim_player) AS players;"
```

Pass when `matches` equals `matching`. Compare a few rows of the league table in the dashboard with a public source.

## 5. Run sheet

| Phase | Measure | Result |
|---|---|---|
| | Date and time of the run | |
| A | `fact_event` rows and distinct events, 20 matches | |
| A | Shots, goals, on target, xG | |
| A | Window sums: shots, xG, passes, goals, possession | |
| A | Lake: raw equals Kafka, clean equals `fact_event` | |
| B | Duplicates injected, `fact_event` changed | |
| B | Bad events injected, in DLQ | |
| B | Late events injected, aggregates changed | |
| C | Latency mean, p95, max in seconds | |
| D | Events per second, backfill | |
| D | CPU: TaskManager, Postgres, Kafka, Silo | |
| E | Jobs recovered on their own, time to recover | |
| E | Events lost or duplicated after recovery | |
| F | Kafka offsets before and after `down` | |
| G | Matches matching the official score | |

## 6. Screenshots

- Flink UI with four running jobs and the Checkpoints tab
- Kafka UI with the three topics and a `events_dlq` message showing its `reason`
- Silo console with `clean/events/competition_id=2/season_id=27/match_date=...` and the `raw` bucket
- Grafana: match info and status, score, xG, possession, shot log, pipeline panels, league table, attribution footer
- Terminal output for phases A to G

## 7. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `pull access denied for minio/minio` | The official image is no longer published | The compose file uses `pgsty/silo` |
| `ports are not available` | Windows reserves port ranges | `netsh interface ipv4 show excludedportrange protocol=tcp`, then change the host port in the compose file |
| `Encountered "period"` in a job | `period` is a reserved word in Flink SQL | Already fixed with the alias `period_v` |
| `flink cancel` fails with `NoSuchMethodError` | Old commons-cli in the Hadoop jar | `scripts\cancel_jobs.ps1`, the UI, or a REST PATCH with `?mode=cancel` |
| Job is RUNNING but no data arrives | The topic is empty | Check the offsets, replay the data, use `--meta-only` for metadata |
| `dim_match` columns are empty | Metadata not sent, or the meta job is not running | `python producers/replay_producer.py --meta-only --limit N` |
| Kafka data is gone after `down` | Log was inside the container, fixed by `KAFKA_LOG_DIRS` | Verify with phase F, then replay |
| Pipeline panels say No data | 15 minute range, and replays do not change `ingested_at` | Replay new matches with `--skip` |
| A job stays pending | All 6 slots are taken | Cancel old jobs or add slots in the compose file |
| Lake has duplicates | The lake job was re-submitted without emptying the buckets | Empty `clean/events` and `raw/match_events`, then submit the job again |
| Docker is slow or runs out of memory | WSL memory is too low | Set `.wslconfig` to `memory=9GB`, then `wsl --shutdown` |
