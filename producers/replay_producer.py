"""
Replay StatsBomb events ke Kafka sebagai simulasi pertandingan live.

Konsep:
  * Pertandingan diputar per "gelombang" (--concurrency, default 10 = satu matchday).
    Dalam satu gelombang event beberapa pertandingan digabung dan diurutkan menurut jam pertandingan.
  * Mode live     : mengikuti jam pertandingan, dipercepat --speed kali (default 60x -> 90 menit ~ 1,5 menit).
  * Mode backfill : tanpa jeda (secepat mungkin), event_time tetap dihitung dengan jam virtual yang sama.
  * Setiap pesan dibungkus amplop (envelope): match_id, match_date, replay_run_id, event_time, produced_at, payload.
      event_time  = waktu "seharusnya" event itu terjadi di jam replay (dipakai Flink sebagai event-time/watermark)
      produced_at = waktu pesan benar-benar dikirim (untuk mengukur latensi di mode live)
  * Injeksi uji (default mati): --dup-rate duplikat, --bad-rate event rusak (-> DLQ), --late-rate event terlambat.
    Daftar id yang disuntikkan disimpan di logs/injected_<run_id>.json untuk pembuktian saat uji.

Contoh:
  python producers/replay_producer.py --dry-run --limit 20 --mode backfill
  python producers/replay_producer.py --limit 10 --mode backfill
  python producers/replay_producer.py --limit 10 --mode live --speed 60 --dup-rate 0.01 --bad-rate 0.005 --late-rate 0.01
"""
import argparse
import json
import random
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# Offset awal tiap periode (ms) untuk membuat jam pertandingan menerus
PERIOD_OFFSET_MS = {1: 0, 2: 45 * 60_000, 3: 90 * 60_000, 4: 105 * 60_000, 5: 120 * 60_000}
GAP_BETWEEN_WAVES_S = 5.0  # jeda virtual antar gelombang (detik jam replay)


def clock_ms(ev: dict) -> int:
    """Jam pertandingan (ms sejak kick-off) dari period + timestamp."""
    try:
        h, m, s = ev["timestamp"].split(":")
        in_period = int((int(h) * 3600 + int(m) * 60 + float(s)) * 1000)
    except (KeyError, ValueError, AttributeError):
        in_period = int(ev.get("minute", 0)) * 60_000 + int(ev.get("second", 0)) * 1000 - PERIOD_OFFSET_MS.get(ev.get("period", 1), 0)
    return PERIOD_OFFSET_MS.get(ev.get("period", 1), 0) + in_period


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def dumps(obj) -> bytes:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


# ----------------------------------------------------------------------------- sink
class DrySink:
    """Tidak mengirim apa pun; menghitung (dan opsional menyimpan) pesan."""

    def __init__(self, dump_path=None):
        self.counts = Counter()
        self.errors = []
        self.fh = open(dump_path, "w", encoding="utf-8") if dump_path else None

    def send(self, topic, key, value: bytes):
        self.counts[topic] += 1
        if self.fh:
            self.fh.write(json.dumps({"topic": topic, "key": key, "value": value.decode("utf-8", "replace")}, ensure_ascii=False) + "\n")

    def flush(self):
        pass

    def close(self):
        if self.fh:
            self.fh.close()


class KafkaSink:
    def __init__(self, bootstrap: str, topics: list):
        try:
            from confluent_kafka import Producer
        except ImportError:
            sys.exit("Library belum terpasang. Jalankan: pip install -r producers/requirements.txt")
        self.p = Producer({
            "bootstrap.servers": bootstrap,
            "client.id": "football-replay-producer",
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
            "compression.type": "lz4",
            "queue.buffering.max.messages": 200000,
        })
        self.counts = Counter()
        self.errors = []
        md = self.p.list_topics(timeout=10)  # gagal cepat jika broker tidak terjangkau
        missing = [t for t in topics if t not in md.topics]
        if missing:
            sys.exit(f"Topic belum ada: {missing}. Pastikan service kafka-init sudah selesai.")

    def _cb(self, err, msg):
        if err is not None:
            self.errors.append(str(err))
        else:
            self.counts[msg.topic()] += 1

    def send(self, topic, key, value: bytes):
        while True:
            try:
                self.p.produce(topic, key=key, value=value, on_delivery=self._cb)
                break
            except BufferError:
                self.p.poll(0.5)
        self.p.poll(0)

    def flush(self):
        self.p.flush(30)

    def close(self):
        self.p.flush(60)


# ----------------------------------------------------------------------------- main
def main() -> int:
    ap = argparse.ArgumentParser(description="Replay StatsBomb events ke Kafka")
    ap.add_argument("--bootstrap", default="localhost:29092")
    ap.add_argument("--data-dir", default=str(ROOT / "data" / "statsbomb"))
    ap.add_argument("--competition", type=int, default=2)
    ap.add_argument("--season", type=int, default=27)
    ap.add_argument("--topic", default="match_events")
    ap.add_argument("--meta-topic", default="match_meta")
    ap.add_argument("--matches", help="daftar match_id dipisah koma (menimpa --limit)")
    ap.add_argument("--limit", type=int, help="batasi jumlah pertandingan (urut tanggal)")
    ap.add_argument("--skip", type=int, default=0, help="lewati N pertandingan pertama (urut tanggal), mis. --skip 10 untuk matchday 2")
    ap.add_argument("--mode", choices=["live", "backfill"], default="live")
    ap.add_argument("--speed", type=float, default=60.0, help="faktor percepatan jam pertandingan")
    ap.add_argument("--concurrency", type=int, default=10, help="jumlah pertandingan bersamaan per gelombang")
    ap.add_argument("--dup-rate", type=float, default=0.0)
    ap.add_argument("--bad-rate", type=float, default=0.0)
    ap.add_argument("--late-rate", type=float, default=0.0)
    ap.add_argument("--late-max-events", type=int, default=200, help="event terlambat ditunda 1..N pesan")
    ap.add_argument("--meta-only", action="store_true",
                    help="kirim HANYA metadata pertandingan ke topic match_meta (tanpa event); aman untuk dijalankan ulang")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--dry-run", action="store_true", help="tidak mengirim ke Kafka")
    ap.add_argument("--dump-jsonl", help="(dry-run) simpan semua pesan ke file JSONL")
    ap.add_argument("--log-dir", default=str(ROOT / "logs"))
    args = ap.parse_args()

    if args.dup_rate + args.bad_rate + args.late_rate >= 1:
        ap.error("jumlah dup/bad/late rate harus < 1")

    data = Path(args.data_dir)
    events_dir = data / "events"
    matches_path = data / "matches" / str(args.competition) / f"{args.season}.json"
    if not matches_path.exists():
        sys.exit(f"Tidak ditemukan: {matches_path}. Jalankan scripts/download_statsbomb.py dulu.")
    matches = {m["match_id"]: m for m in json.loads(matches_path.read_text(encoding="utf-8"))}

    if args.matches:
        ids = [int(x) for x in args.matches.split(",") if x.strip()]
    else:
        ordered = sorted(matches.values(), key=lambda m: (m.get("match_date", ""), m.get("kick_off", ""), m["match_id"]))
        ids = [m["match_id"] for m in ordered]
    ids = [i for i in ids if i in matches and (events_dir / f"{i}.json").exists()]
    if args.skip:
        ids = ids[args.skip:]
    if args.limit:
        ids = ids[: args.limit]
    if not ids:
        sys.exit("Tidak ada pertandingan yang bisa diputar (cek folder events/).")

    run_id = args.run_id or "run-" + datetime.now().strftime("%Y%m%d-%H%M%S")
    rng = random.Random(args.seed)
    sink = DrySink(args.dump_jsonl) if args.dry_run else KafkaSink(args.bootstrap, [args.topic, args.meta_topic])

    waves = [ids[i: i + args.concurrency] for i in range(0, len(ids), args.concurrency)]
    print(f"run_id={run_id} mode={args.mode} speed={args.speed}x pertandingan={len(ids)} gelombang={len(waves)}"
          f"{' [DRY-RUN]' if args.dry_run else ''}")
    print(f"injeksi: dup={args.dup_rate} bad={args.bad_rate} late={args.late_rate}")

    stats = Counter()
    injected = {"duplicate": [], "late": [], "bad": []}
    t_start = time.time()
    wave_base = t_start + 1.0  # jam replay virtual untuk gelombang berjalan (epoch detik)

    def send_event(env: dict, key: str):
        env["produced_at"] = iso(time.time())
        sink.send(args.topic, key, dumps(env))
        stats["events_sent"] += 1

    for wi, wave in enumerate(waves, 1):
        items = []
        for mid in wave:
            m = matches[mid]
            events = [] if args.meta_only else json.loads((events_dir / f"{mid}.json").read_text(encoding="utf-8"))
            meta_env = {"schema_version": 1, "kind": "match", "replay_run_id": run_id, "match_id": mid,
                        "match_date": m.get("match_date"), "competition_id": args.competition,
                        "season_id": args.season, "event_time": iso(wave_base),
                        "produced_at": iso(time.time()), "payload": m}
            sink.send(args.meta_topic, str(mid), dumps(meta_env))
            stats["meta_sent"] += 1
            for e in events:
                items.append((clock_ms(e), e.get("index", 0), mid, m.get("match_date"), e))
        items.sort(key=lambda x: (x[0], x[1], x[2]))
        pending = []  # event terlambat: [sisa_pesan, env, key]

        for clk, _idx, mid, mdate, e in items:
            sched = wave_base + clk / 1000.0 / args.speed
            if args.mode == "live":
                delay = sched - time.time()
                if delay > 0:
                    time.sleep(delay)
            env = {"schema_version": 1, "replay_run_id": run_id, "match_id": mid, "match_date": mdate,
                   "competition_id": args.competition, "season_id": args.season,
                   "event_time": iso(sched), "payload": e}
            key = str(mid)

            roll = rng.random()
            if roll < args.bad_rate:
                mode = rng.choice(["drop_id", "drop_type", "minute_string", "garbage"])
                injected["bad"].append({"match_id": mid, "index": e.get("index"), "event_id": e.get("id"), "mode": mode})
                if mode == "garbage":
                    sink.send(args.topic, key, b"{not valid json: " + str(e.get("id")).encode())
                    stats["events_sent"] += 1
                else:
                    p = dict(e)
                    if mode == "drop_id":
                        p.pop("id", None)
                    elif mode == "drop_type":
                        p.pop("type", None)
                    else:
                        p["minute"] = "abc"
                    env["payload"] = p
                    send_event(env, key)
                stats["bad_injected"] += 1
            elif roll < args.bad_rate + args.dup_rate:
                send_event(env, key)
                send_event(env, key)  # kirim ulang event yang sama
                injected["duplicate"].append(e.get("id"))
                stats["dup_injected"] += 1
            elif roll < args.bad_rate + args.dup_rate + args.late_rate:
                pending.append([rng.randint(1, args.late_max_events), env, key])
                injected["late"].append(e.get("id"))
                stats["late_injected"] += 1
            else:
                send_event(env, key)

            if pending:
                for item in pending:
                    item[0] -= 1
                due = [x for x in pending if x[0] <= 0]
                pending = [x for x in pending if x[0] > 0]
                for _n, penv, pkey in due:
                    send_event(penv, pkey)

        for _n, penv, pkey in pending:  # sisa event terlambat di akhir gelombang
            send_event(penv, pkey)
        sink.flush()

        duration_s = (max(i[0] for i in items) / 1000.0 / args.speed) if items else 0
        wave_base += duration_s + GAP_BETWEEN_WAVES_S
        el = time.time() - t_start
        print(f"  gelombang {wi}/{len(waves)} selesai | event terkirim: {stats['events_sent']:,} | {el:,.0f} dtk")

    sink.close()
    elapsed = time.time() - t_start
    log_dir = Path(args.log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / f"injected_{run_id}.json"
    log_path.write_text(json.dumps({"run_id": run_id, "args": vars(args), "stats": dict(stats), "injected": injected},
                                   indent=1, ensure_ascii=False), encoding="utf-8")

    print("\n===== RINGKASAN =====")
    print(f"Pesan event terkirim : {stats['events_sent']:,} (termasuk duplikat/rusak hasil injeksi)")
    print(f"Pesan metadata       : {stats['meta_sent']:,}")
    print(f"Injeksi              : duplikat={stats['dup_injected']} rusak={stats['bad_injected']} terlambat={stats['late_injected']}")
    print(f"Durasi               : {elapsed:,.1f} dtk | throughput ~ {stats['events_sent'] / max(elapsed, 1e-9):,.0f} event/dtk")
    if sink.errors:
        print(f"PERINGATAN: {len(sink.errors)} pesan gagal terkirim. Contoh: {sink.errors[:3]}")
    print(f"Log injeksi          : {log_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
