"""
Download the parts of StatsBomb Open Data this project needs (not the whole repo).

Usage:
  python scripts/download_statsbomb.py --list
  python scripts/download_statsbomb.py --competition 2 --season 27 --limit 3
  python scripts/download_statsbomb.py --competition 2 --season 27

Files go to data/statsbomb/, which is git-ignored. Existing files are skipped, so the
script can be re-run safely. Standard library only.

Source: https://github.com/hudl/open-data (formerly statsbomb/open-data; the old URL redirects).
If you publish anything based on this data, credit StatsBomb and use their logo.
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

BASE = "https://raw.githubusercontent.com/statsbomb/open-data/master/data"
ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "statsbomb"


def fetch(rel_path: str, retries: int = 3) -> bytes:
    url = f"{BASE}/{rel_path}"
    last = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "football-streaming-student-project"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                return resp.read()
        except (urllib.error.URLError, TimeoutError) as e:
            last = e
            time.sleep(2 * attempt)
    raise RuntimeError(f"Failed to download {url}: {last}")


def save(rel_path: str, force: bool = False) -> bool:
    """Save a file unless it already exists. Returns True if it was downloaded."""
    dest = OUT / rel_path
    if dest.exists() and dest.stat().st_size > 0 and not force:
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(fetch(rel_path))
    return True


def main() -> int:
    ap = argparse.ArgumentParser(description="Download a subset of StatsBomb Open Data")
    ap.add_argument("--list", action="store_true", help="list available competitions and seasons, then exit")
    ap.add_argument("--competition", type=int, help="competition_id")
    ap.add_argument("--season", type=int, help="season_id")
    ap.add_argument("--limit", type=int, default=None, help="only the first N matches, for a quick test")
    ap.add_argument("--delay", type=float, default=0.3, help="pause between downloads in seconds")
    ap.add_argument("--no-lineups", action="store_true", help="skip lineup files")
    args = ap.parse_args()

    save("competitions.json", force=True)
    comps = json.loads((OUT / "competitions.json").read_text(encoding="utf-8"))

    if args.list:
        print(f"{'comp_id':>7} {'season_id':>9}  competition / season")
        for c in sorted(comps, key=lambda x: (x["competition_name"], x["season_name"])):
            print(f"{c['competition_id']:>7} {c['season_id']:>9}  "
                  f"{c['country_name']} | {c['competition_name']} | {c['season_name']}")
        return 0

    if args.competition is None or args.season is None:
        ap.error("--competition and --season are required (or use --list)")

    match_ = [c for c in comps if c["competition_id"] == args.competition and c["season_id"] == args.season]
    if not match_:
        print("That competition/season is not in the open data. Run with --list.")
        return 1
    c = match_[0]
    print(f"Competition: {c['country_name']} | {c['competition_name']} | {c['season_name']}")

    matches_rel = f"matches/{args.competition}/{args.season}.json"
    save(matches_rel, force=True)
    matches = json.loads((OUT / matches_rel).read_text(encoding="utf-8"))
    print(f"Matches in metadata: {len(matches)}")

    if args.limit:
        matches = matches[: args.limit]
        print(f"Limited to {len(matches)} matches (--limit)")

    new = skipped = 0
    for i, m in enumerate(matches, 1):
        mid = m["match_id"]
        wanted = [f"events/{mid}.json"] + ([] if args.no_lineups else [f"lineups/{mid}.json"])
        for rel in wanted:
            try:
                if save(rel):
                    new += 1
                    time.sleep(args.delay)
                else:
                    skipped += 1
            except RuntimeError as e:
                print(f"  ! {e}")
        if i % 10 == 0 or i == len(matches):
            print(f"  {i}/{len(matches)} matches processed (new files: {new}, already present: {skipped})")

    total = sum(f.stat().st_size for f in OUT.rglob("*.json"))
    print(f"Done. Folder: {OUT} | total size: {total / 1024 / 1024:.1f} MB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
