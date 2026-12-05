# Football Match Analytics (Streaming)

Near real-time match analytics for the 2015/16 Premier League. StatsBomb event data is replayed into Kafka, processed by Flink, stored in PostgreSQL and a Parquet data lake, and shown in Grafana.

The source is historical data replayed on the match clock, so the feed is simulated. The pipeline itself is a real streaming pipeline.

## Architecture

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

| Layer | Technology |
|---|---|
| Ingestion | Python producer, Kafka (KRaft) |
| Processing | Flink 1.18 with PyFlink SQL |
| Serving | PostgreSQL 16, Grafana 11 |
| Data lake | Parquet on Silo (S3-compatible) |
| Runtime | Docker Compose |

## Quick start

Requirements: Docker Desktop with about 9 GB of memory, Python 3.10 or newer.

```powershell
copy .env.example .env                       # then set the passwords
python scripts/download_statsbomb.py --competition 2 --season 27   # 380 matches, about 1 GB
docker compose --profile stream up -d --build
powershell -ExecutionPolicy Bypass -File scripts\submit_all_jobs.ps1
pip install -r producers/requirements.txt
python producers/replay_producer.py --limit 10 --mode live
```

On Linux or macOS, submit each job with `docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/<job>.py`.

| Service | URL |
|---|---|
| Grafana | http://localhost:3000 |
| Flink | http://localhost:8081 |
| Kafka UI | http://localhost:8085 |
| Silo console | http://localhost:19001 |
| PostgreSQL | localhost:5432 |

Open the Grafana dashboard "Football Match Analytics (Live)" and pick a match. The panel labels are in Indonesian.

## Repository layout

```
docker-compose.yml   .env.example
docs/          DOCUMENTATION.md, RUNBOOK.md
flink/         Dockerfile
flink_jobs/    the four streaming jobs, lake_check.py, smoke_test.py
producers/     replay_producer.py
scripts/       data download, profiling, reconciliation, job helpers
sql/           schema and migrations
grafana/       provisioned datasource and dashboard
```

## Documentation

- [docs/DOCUMENTATION.md](docs/DOCUMENTATION.md): design, jobs, data model, test results, trade-offs and limitations.
- [docs/RUNBOOK.md](docs/RUNBOOK.md): clean reset, test phases and troubleshooting.

## Restarting

Data lives in Docker volumes and survives `docker compose stop` and `down`. Flink jobs do not, so submit them again after a restart and empty the lake buckets first. Never use `down -v` unless you want to wipe everything. Details are in the runbook.

## Data and attribution

Match data is from [StatsBomb Open Data](https://github.com/hudl/open-data), formerly statsbomb/open-data. Anything published from this data must credit StatsBomb as the source and use the StatsBomb logo, available in their [media pack](https://statsbomb.com/media-pack/). See `LICENSE.pdf` in the source repository.

This project was built as a data engineering bootcamp final project.
