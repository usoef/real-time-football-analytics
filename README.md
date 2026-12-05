# Football Match Analytics (Streaming)

Platform streaming untuk event pertandingan sepak bola (replay StatsBomb Open Data).
Stack: Docker, Python, NiFi, Kafka (KRaft), Flink (PyFlink), MinIO, PostgreSQL, Grafana.

## Data dan atribusi

Data pertandingan: **StatsBomb Open Data** (https://github.com/hudl/open-data, sebelumnya statsbomb/open-data),
Premier League 2015/16, diputar ulang (replay) sebagai simulasi streaming.

Sesuai ketentuan repositori sumber, setiap publikasi, analisis, atau penyajian yang berbasis data ini wajib
menyebut **StatsBomb sebagai sumber data** dan memakai **logo StatsBomb** (Media Pack: https://statsbomb.com/media-pack/).
Baca juga `LICENSE.pdf` di repositori sumber. Proyek ini dibuat untuk keperluan belajar (final project bootcamp).

## Quick start

```bash
cp .env.example .env        # lalu ganti password
docker compose up -d        # inti: Kafka, Postgres, MinIO, Kafka UI
docker compose ps           # semua service harus running/healthy
```

Tambahkan komponen lain saat dibutuhkan (hemat RAM):

```bash
docker compose --profile ingest up -d             # NiFi
docker compose --profile stream up -d --build     # Flink (build image pertama kali agak lama)
```

## Alamat service

| Service | URL | Catatan |
|---|---|---|
| Kafka UI | http://localhost:8085 | lihat topic dan pesan |
| Grafana | http://localhost:3000 | login dari `.env`; datasource Postgres sudah otomatis |
| MinIO (Silo) Console | http://localhost:19001 | login dari `.env` |
| Flink UI | http://localhost:8081 | profil `stream` |
| NiFi | http://localhost:8080/nifi | profil `ingest` |
| PostgreSQL | localhost:5432 | database `football` |

Datasource Grafana (`Football Postgres`) di-provision otomatis dari `grafana/provisioning/`.

Jika dijalankan di VM cloud, akses lewat IP VM dan buka port yang diperlukan hanya untuk IP kamu
(jangan buka ke publik), atau pakai SSH tunnel. Isi `KAFKA_EXTERNAL_HOST` di `.env` dengan IP VM.

## Verifikasi cepat

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec postgres psql -U $POSTGRES_USER -d football -c '\dt'
```

Topic yang harus ada: `match_events`, `match_meta`, `events_dlq`.

## Struktur repo

```
docker-compose.yml   .env.example   sql/   grafana/   flink/   flink_jobs/   producers/   nifi/   scripts/   docs/
```

## Reset total (menghapus semua data)

```bash
docker compose down -v
```


## Menjalankan kembali setelah komputer dimatikan

Data aman: Kafka, Postgres, Silo (data lake), dan Grafana disimpan di volume Docker. Yang TIDAK tersimpan adalah
job Flink (JobManager tidak memakai HA), jadi job harus dikirim ulang.

```powershell
# Mematikan (sebelum istirahat). JANGAN memakai -v, itu menghapus semua data.
docker compose --profile stream down

# Menyalakan: buka Docker Desktop, tunggu "Engine running", lalu dari folder project
docker compose --profile stream up -d
docker compose ps

# Cek data masih ada
docker exec postgres psql -U de_user -d football -c "SELECT (SELECT count(*) FROM fact_event) AS event, (SELECT count(*) FROM dim_match) AS pertandingan;"

# Kosongkan layer lake (job lake akan membangunnya ulang dari Kafka; tanpa ini data menjadi ganda)
docker compose run --rm --entrypoint aws minio-init --endpoint-url http://minio:9000 s3 rm s3://clean/events --recursive
docker compose run --rm --entrypoint aws minio-init --endpoint-url http://minio:9000 s3 rm s3://raw/match_events --recursive

# Kirim ulang semua job (aman; sink Postgres idempoten)
powershell -ExecutionPolicy Bypass -File scripts\submit_all_jobs.ps1

# Tunggu job mengejar topic (kolom LAG = 0 untuk semua grup)
foreach ($g in "events-to-postgres","match-window-agg","events-to-lake","match-meta-to-postgres") { docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $g }
```

Jika muncul error "ports are not available", Windows memesan ulang rentang port saat reboot:
`netsh interface ipv4 show excludedportrange protocol=tcp`, lalu ubah port sisi kiri di `docker-compose.yml`.
