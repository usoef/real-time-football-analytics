"""
Profiling seluruh event StatsBomb yang sudah diunduh -> angka untuk slide Data Understanding.

Jalankan:  python scripts/profile_statsbomb.py
Opsi:      --competition 2 --season 27  --data-dir data/statsbomb

Output:
  - ringkasan di terminal
  - docs/data_profile.json            (semua angka)
  - docs/event_type_distribution.csv  (distribusi tipe event)
Memproses satu file per waktu, jadi hemat memori. Estimasi waktu: beberapa menit untuk ~1 GB.
"""
import argparse
import csv
import json
import statistics
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ON_TARGET = {"Goal", "Saved", "Saved to Post"}  # verifikasi dengan daftar outcome tembakan di output


def pct(a, b):
    return round(100.0 * a / b, 2) if b else 0.0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=str(ROOT / "data" / "statsbomb"))
    ap.add_argument("--competition", type=int, default=2)
    ap.add_argument("--season", type=int, default=27)
    ap.add_argument("--out-dir", default=str(ROOT / "docs"))
    args = ap.parse_args()

    data = Path(args.data_dir)
    events_dir = data / "events"
    files = sorted(events_dir.glob("*.json"))
    if not files:
        sys.exit(f"Tidak ada file event di {events_dir}")

    matches_path = data / "matches" / str(args.competition) / f"{args.season}.json"
    matches = {}
    if matches_path.exists():
        for m in json.loads(matches_path.read_text(encoding="utf-8")):
            matches[m["match_id"]] = m

    n_events = 0
    per_match = []
    type_counts = Counter()
    key_presence = Counter()
    period_counts = Counter()
    pass_outcomes, shot_outcomes = Counter(), Counter()
    seen_ids, dup_ids = set(), 0
    passes = shots = 0
    xg_sum = 0.0
    xg_missing = 0
    goals = on_target = own_goals = 0
    freeze_frame_shots = 0
    under_pressure = 0
    mismatch_goal_matches = 0
    goal_mismatch_detail = []
    bytes_total = 0

    for i, f in enumerate(files, 1):
        bytes_total += f.stat().st_size
        events = json.loads(f.read_text(encoding="utf-8"))
        per_match.append(len(events))
        match_goals = 0
        for e in events:
            n_events += 1
            t = e["type"]["name"]
            type_counts[t] += 1
            period_counts[e.get("period")] += 1
            for k in e:
                key_presence[k] += 1
            eid = e.get("id")
            if eid in seen_ids:
                dup_ids += 1
            else:
                seen_ids.add(eid)
            if e.get("under_pressure"):
                under_pressure += 1
            if t == "Pass":
                passes += 1
                pass_outcomes[(e.get("pass", {}).get("outcome") or {}).get("name", "(tanpa field outcome = sukses)")] += 1
            elif t == "Own Goal For":
                # gol bunuh diri dikreditkan ke tim yang diuntungkan (event 'Own Goal For');
                # 'Own Goal Against' (tim pelaku) tidak dihitung agar tidak terhitung dua kali
                own_goals += 1
                match_goals += 1
            elif t == "Shot":
                shots += 1
                s = e.get("shot", {})
                name = (s.get("outcome") or {}).get("name", "(kosong)")
                shot_outcomes[name] += 1
                xg = s.get("statsbomb_xg")
                if xg is None:
                    xg_missing += 1
                else:
                    xg_sum += xg
                if name == "Goal":
                    goals += 1
                    match_goals += 1
                if name in ON_TARGET:
                    on_target += 1
                if "freeze_frame" in s:
                    freeze_frame_shots += 1
        m = matches.get(int(f.stem)) if f.stem.isdigit() else None
        if m and "home_score" in m and "away_score" in m:
            if m["home_score"] + m["away_score"] != match_goals:
                mismatch_goal_matches += 1
                if len(goal_mismatch_detail) < 5:
                    goal_mismatch_detail.append(
                        {"match_id": m["match_id"], "skor_resmi": m["home_score"] + m["away_score"], "gol_dari_shot": match_goals}
                    )
        if i % 50 == 0 or i == len(files):
            print(f"  {i}/{len(files)} file diproses, {n_events:,} event")

    lineups = len(list((data / "lineups").glob("*.json"))) if (data / "lineups").exists() else 0
    pass_ok = pass_outcomes.get("(tanpa field outcome = sukses)", 0)

    profile = {
        "kompetisi": {"competition_id": args.competition, "season_id": args.season},
        "jumlah_file_event": len(files),
        "jumlah_file_lineup": lineups,
        "jumlah_pertandingan_metadata": len(matches),
        "ukuran_events_mb": round(bytes_total / 1024 / 1024, 1),
        "total_event": n_events,
        "event_per_pertandingan": {
            "rata2": round(statistics.mean(per_match), 1),
            "min": min(per_match),
            "max": max(per_match),
            "median": statistics.median(per_match),
        },
        "jumlah_tipe_event": len(type_counts),
        "duplikat_event_id": dup_ids,
        "periode": {str(k): v for k, v in sorted(period_counts.items(), key=lambda x: str(x[0]))},
        "kehadiran_field_level_atas_persen": {k: pct(v, n_events) for k, v in sorted(key_presence.items(), key=lambda x: -x[1])},
        "persen_event_tanpa_player": round(100 - pct(key_presence["player"], n_events), 2),
        "persen_event_tanpa_location": round(100 - pct(key_presence["location"], n_events), 2),
        "event_under_pressure": under_pressure,
        "umpan": {
            "total": passes,
            "sukses_tanpa_field_outcome": pass_ok,
            "pass_accuracy_persen": pct(pass_ok, passes),
            "outcome": dict(pass_outcomes),
        },
        "tembakan": {
            "total": shots,
            "gol": goals,
            "gol_bunuh_diri_own_goal_for": own_goals,
            "gol_total_shot_plus_own_goal": goals + own_goals,
            "on_target_menurut_aturan": on_target,
            "aturan_on_target": sorted(ON_TARGET),
            "xg_total": round(xg_sum, 3),
            "xg_kosong": xg_missing,
            "dengan_freeze_frame": freeze_frame_shots,
            "outcome": dict(shot_outcomes),
        },
        "validasi_gol": {
            "pertandingan_gol_tidak_cocok_dengan_skor_resmi": mismatch_goal_matches,
            "contoh": goal_mismatch_detail,
            "catatan": "gol = Shot outcome Goal + event Own Goal For; hasil yang diharapkan: 0 pertandingan tidak cocok",
        },
    }

    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "data_profile.json").write_text(json.dumps(profile, indent=2, ensure_ascii=False), encoding="utf-8")
    with open(out / "event_type_distribution.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["event_type", "count", "percent"])
        for name, n in type_counts.most_common():
            w.writerow([name, n, pct(n, n_events)])

    print("\n===== RINGKASAN =====")
    print(f"Pertandingan (file event) : {len(files)}  | lineup: {lineups}  | metadata: {len(matches)}")
    print(f"Total event               : {n_events:,}")
    e = profile["event_per_pertandingan"]
    print(f"Event/pertandingan        : rata2 {e['rata2']}  min {e['min']}  max {e['max']}  median {e['median']}")
    print(f"Ukuran file events        : {profile['ukuran_events_mb']} MB")
    print(f"Tipe event berbeda        : {len(type_counts)}")
    print(f"Duplikat event id         : {dup_ids}")
    print(f"Event tanpa player        : {profile['persen_event_tanpa_player']}%")
    print(f"Event tanpa location      : {profile['persen_event_tanpa_location']}%")
    print(f"Event under_pressure      : {under_pressure:,} ({pct(under_pressure, n_events)}%)")
    print(f"Umpan                     : {passes:,}  sukses {pass_ok:,} ({pct(pass_ok, passes)}%)")
    print(f"Tembakan                  : {shots:,}  gol {goals:,} + bunuh diri {own_goals:,}  on target {on_target:,}  xG total {xg_sum:,.1f}  xG kosong {xg_missing}")
    print(f"Outcome tembakan          : {dict(shot_outcomes)}")
    print(f"Outcome umpan             : {dict(pass_outcomes)}")
    print(f"Gol tak cocok skor resmi (setelah memasukkan gol bunuh diri): {mismatch_goal_matches} pertandingan {goal_mismatch_detail}")
    print("\nTop 12 tipe event:")
    for name, n in type_counts.most_common(12):
        print(f"  {name:<24} {n:>9,}  {pct(n, n_events):>5}%")
    print(f"\nTersimpan: {out / 'data_profile.json'}\n           {out / 'event_type_distribution.csv'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
