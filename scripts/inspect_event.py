"""
Quick look at one StatsBomb event file: field names, event types and outcome values.

Usage: python scripts/inspect_event.py [path/to/events.json]
Without an argument it uses the first file in data/statsbomb/events/.
"""
import json
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EVENTS_DIR = ROOT / "data" / "statsbomb" / "events"

if len(sys.argv) > 1:
    path = Path(sys.argv[1])
else:
    files = sorted(EVENTS_DIR.glob("*.json"))
    if not files:
        sys.exit(f"No files in {EVENTS_DIR}. Run download_statsbomb.py first.")
    path = files[0]

events = json.loads(path.read_text(encoding="utf-8"))
print(f"File         : {path.name}")
print(f"Events       : {len(events)}")
print(f"Top-level fields: {sorted({k for e in events for k in e})}\n")

types = Counter(e["type"]["name"] for e in events)
print("Event types:")
for name, n in types.most_common():
    print(f"  {name:<28} {n}")


def sample(type_name):
    return next((e for e in events if e["type"]["name"] == type_name), None)


for t in ("Shot", "Pass", "Pressure", "Ball Recovery", "Foul Committed"):
    ev = sample(t)
    print(f"\n=== Sample event: {t} ===")
    print(json.dumps(ev, indent=1, ensure_ascii=False)[:1800] if ev else "(none in this file)")

pass_outcomes = Counter(
    (e.get("pass", {}).get("outcome", {}) or {}).get("name", "<no outcome field>")
    for e in events if e["type"]["name"] == "Pass"
)
shot_outcomes = Counter(
    (e.get("shot", {}).get("outcome", {}) or {}).get("name", "<missing>")
    for e in events if e["type"]["name"] == "Shot"
)
print("\nPass outcomes:", dict(pass_outcomes))
print("Shot outcomes:", dict(shot_outcomes))
print("Shot fields  :", sorted(sample("Shot").get("shot", {}).keys()) if sample("Shot") else "-")
print("Pass fields  :", sorted(sample("Pass").get("pass", {}).keys()) if sample("Pass") else "-")
