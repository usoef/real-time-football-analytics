"""
Inspeksi cepat satu file event StatsBomb untuk memverifikasi nama field dan nilai outcome.
Jalankan: python scripts/inspect_event.py [path_file_event.json]
Jika path tidak diberikan, dipakai file event pertama di data/statsbomb/events/.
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
        sys.exit(f"Tidak ada file di {EVENTS_DIR}. Jalankan download_statsbomb.py dulu.")
    path = files[0]

events = json.loads(path.read_text(encoding="utf-8"))
print(f"File           : {path.name}")
print(f"Jumlah event   : {len(events)}")
print(f"Field level atas (union): {sorted({k for e in events for k in e})}\n")

types = Counter(e["type"]["name"] for e in events)
print("Tipe event (jumlah):")
for name, n in types.most_common():
    print(f"  {name:<28} {n}")


def sample(type_name):
    return next((e for e in events if e["type"]["name"] == type_name), None)


for t in ("Shot", "Pass", "Pressure", "Ball Recovery", "Foul Committed"):
    ev = sample(t)
    print(f"\n=== Contoh event: {t} ===")
    print(json.dumps(ev, indent=1, ensure_ascii=False)[:1800] if ev else "(tidak ada di file ini)")

# Nilai outcome
pass_outcomes = Counter(
    (e.get("pass", {}).get("outcome", {}) or {}).get("name", "<TIDAK ADA FIELD outcome>")
    for e in events if e["type"]["name"] == "Pass"
)
shot_outcomes = Counter(
    (e.get("shot", {}).get("outcome", {}) or {}).get("name", "<TIDAK ADA>")
    for e in events if e["type"]["name"] == "Shot"
)
print("\nOutcome umpan  :", dict(pass_outcomes))
print("Outcome tembakan:", dict(shot_outcomes))
print("Contoh field shot:", sorted(sample("Shot").get("shot", {}).keys()) if sample("Shot") else "-")
print("Contoh field pass:", sorted(sample("Pass").get("pass", {}).keys()) if sample("Pass") else "-")
