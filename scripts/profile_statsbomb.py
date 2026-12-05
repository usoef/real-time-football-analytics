"""
Profile all downloaded StatsBomb event files.

Usage:   python scripts/profile_statsbomb.py
Options: --competition 2 --season 27 --data-dir data/statsbomb

Output:
  - summary in the terminal
  - docs/data_profile.json            all figures
  - docs/event_type_distribution.csv  event type counts

Reads one file at a time, so memory use stays low. Takes a few minutes for ~1 GB.
"""
import argparse
import csv
import json
import statistics
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ON_TARGET = {"Goal", "Saved", "Saved to Post"}  # compare with the shot outcome list in the output
NO_OUTCOME = "(no outcome field = completed)"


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
        sys.exit(f"No event files in {events_dir}")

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
                pass_outcomes[(e.get("pass", {}).get("outcome") or {}).get("name", NO_OUTCOME)] += 1
            elif t == "Own Goal For":
                # Own goals are credited to the team that benefits ('Own Goal For').
                # 'Own Goal Against' is ignored so a goal is not counted twice.
                own_goals += 1
                match_goals += 1
            elif t == "Shot":
                shots += 1
                s = e.get("shot", {})
                name = (s.get("outcome") or {}).get("name", "(missing)")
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
                        {"match_id": m["match_id"], "official_goals": m["home_score"] + m["away_score"], "goals_from_events": match_goals}
                    )
        if i % 50 == 0 or i == len(files):
            print(f"  {i}/{len(files)} files processed, {n_events:,} events")

    lineups = len(list((data / "lineups").glob("*.json"))) if (data / "lineups").exists() else 0
    pass_ok = pass_outcomes.get(NO_OUTCOME, 0)

    profile = {
        "competition": {"competition_id": args.competition, "season_id": args.season},
        "event_files": len(files),
        "lineup_files": lineups,
        "matches_in_metadata": len(matches),
        "events_size_mb": round(bytes_total / 1024 / 1024, 1),
        "total_events": n_events,
        "events_per_match": {
            "mean": round(statistics.mean(per_match), 1),
            "min": min(per_match),
            "max": max(per_match),
            "median": statistics.median(per_match),
        },
        "event_types": len(type_counts),
        "duplicate_event_ids": dup_ids,
        "periods": {str(k): v for k, v in sorted(period_counts.items(), key=lambda x: str(x[0]))},
        "top_level_field_presence_pct": {k: pct(v, n_events) for k, v in sorted(key_presence.items(), key=lambda x: -x[1])},
        "pct_events_without_player": round(100 - pct(key_presence["player"], n_events), 2),
        "pct_events_without_location": round(100 - pct(key_presence["location"], n_events), 2),
        "events_under_pressure": under_pressure,
        "passes": {
            "total": passes,
            "completed": pass_ok,
            "completion_pct": pct(pass_ok, passes),
            "outcomes": dict(pass_outcomes),
        },
        "shots": {
            "total": shots,
            "goals": goals,
            "own_goals_for": own_goals,
            "goals_total": goals + own_goals,
            "on_target": on_target,
            "on_target_rule": sorted(ON_TARGET),
            "xg_total": round(xg_sum, 3),
            "xg_missing": xg_missing,
            "with_freeze_frame": freeze_frame_shots,
            "outcomes": dict(shot_outcomes),
        },
        "goal_check": {
            "matches_not_matching_official_score": mismatch_goal_matches,
            "examples": goal_mismatch_detail,
            "note": "goals = Shot outcome Goal + Own Goal For events; expected mismatches: 0",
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

    print("\n===== SUMMARY =====")
    print(f"Matches (event files)   : {len(files)} | lineups: {lineups} | metadata: {len(matches)}")
    print(f"Total events            : {n_events:,}")
    e = profile["events_per_match"]
    print(f"Events per match        : mean {e['mean']}  min {e['min']}  max {e['max']}  median {e['median']}")
    print(f"Event files size        : {profile['events_size_mb']} MB")
    print(f"Distinct event types    : {len(type_counts)}")
    print(f"Duplicate event ids     : {dup_ids}")
    print(f"Events without player   : {profile['pct_events_without_player']}%")
    print(f"Events without location : {profile['pct_events_without_location']}%")
    print(f"Events under pressure   : {under_pressure:,} ({pct(under_pressure, n_events)}%)")
    print(f"Passes                  : {passes:,} completed {pass_ok:,} ({pct(pass_ok, passes)}%)")
    print(f"Shots                   : {shots:,} goals {goals:,} + own goals {own_goals:,} on target {on_target:,} xG total {xg_sum:,.1f} xG missing {xg_missing}")
    print(f"Shot outcomes           : {dict(shot_outcomes)}")
    print(f"Pass outcomes           : {dict(pass_outcomes)}")
    print(f"Goals not matching official score (own goals included): {mismatch_goal_matches} matches {goal_mismatch_detail}")
    print("\nTop 12 event types:")
    for name, n in type_counts.most_common(12):
        print(f"  {name:<24} {n:>9,}  {pct(n, n_events):>5}%")
    print(f"\nSaved: {out / 'data_profile.json'}\n       {out / 'event_type_distribution.csv'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
