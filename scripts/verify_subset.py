"""
Rekonsiliasi: hitung angka yang SEHARUSNYA ada di database untuk N pertandingan pertama
(urutan dan syarat pemilihan sama dengan replay_producer.py), langsung dari file sumber.
Bandingkan hasilnya dengan query Postgres.

Jalankan:  python scripts/verify_subset.py --limit 10
"""
import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ON_TARGET = {"Goal", "Saved", "Saved to Post"}
NON_PLAY = {"Starting XI", "Half Start", "Half End", "Tactical Shift", "Substitution",
            "Player Off", "Player On", "Injury Stoppage", "Referee Ball-Drop"}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default=str(ROOT / "data" / "statsbomb"))
    ap.add_argument("--competition", type=int, default=2)
    ap.add_argument("--season", type=int, default=27)
    ap.add_argument("--limit", type=int, default=10)
    ap.add_argument("--skip", type=int, default=0, help="lewati N pertandingan pertama (sama dengan --skip di producer)")
    args = ap.parse_args()

    data = Path(args.data_dir)
    matches = json.loads((data / "matches" / str(args.competition) / f"{args.season}.json").read_text(encoding="utf-8"))
    ordered = sorted(matches, key=lambda m: (m.get("match_date", ""), m.get("kick_off", ""), m["match_id"]))
    ids = [m["match_id"] for m in ordered if (data / "events" / f"{m['match_id']}.json").exists()][args.skip: args.skip + args.limit]

    n = shots = goals = on_target = 0
    passes = passes_ok = pressures = recoveries = fouls = own_goals = poss = 0
    xg = 0.0
    teams, players, types = set(), set(), set()
    for mid in ids:
        for e in json.loads((data / "events" / f"{mid}.json").read_text(encoding="utf-8")):
            n += 1
            types.add(e["type"]["id"])
            if "team" in e:
                teams.add(e["team"]["id"])
            if "player" in e:
                players.add(e["player"]["id"])
            tname = e["type"]["name"]
            if "team" in e:
                passes += tname == "Pass"
                passes_ok += tname == "Pass" and "outcome" not in e.get("pass", {})
                pressures += tname == "Pressure"
                recoveries += tname == "Ball Recovery"
                fouls += tname == "Foul Committed"
                own_goals += tname == "Own Goal For"
            if "possession_team" in e and tname not in NON_PLAY:
                poss += 1
            if e["type"]["name"] == "Shot":
                s = e.get("shot", {})
                shots += 1
                xg += s.get("statsbomb_xg") or 0.0
                name = (s.get("outcome") or {}).get("name")
                goals += name == "Goal"
                on_target += name in ON_TARGET

    print(f"Pertandingan diperiksa : {len(ids)}  -> {ids}")
    print("\nHARUSNYA ada di database:")
    print(f"  fact_event  (baris)         : {n}")
    print(f"  fact_shot   (baris)         : {shots}")
    print(f"  fact_shot   gol / on_target : {goals} / {on_target}")
    print(f"  fact_shot   xG total        : {xg:.2f}   (toleransi +-0.01 karena pembulatan 4 desimal per baris)")
    print(f"  dim_team / dim_player / dim_event_type : {len(teams)} / {len(players)} / {len(types)}")
    print("\nHARUSNYA ada di fact_match_window (jumlah seluruh baris):")
    print(f"  shots={shots}  xg_sum={xg:.2f}  passes={passes}  passes_completed={passes_ok}")
    print(f"  goals={goals + own_goals} (tembakan bergol {goals} + gol bunuh diri {own_goals})  shots_on_target={on_target}")
    print(f"  pressures={pressures}  ball_recoveries={recoveries}  fouls_committed={fouls}  possession_events={poss}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
