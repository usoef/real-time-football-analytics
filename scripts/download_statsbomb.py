"""
Unduh sebagian StatsBomb Open Data (hanya yang dibutuhkan, bukan seluruh repo).

Contoh:
    python scripts/download_statsbomb.py --list                         # lihat kompetisi yang tersedia
    python scripts/download_statsbomb.py --competition 2 --season 27 --limit 3   # uji 3 pertandingan
    python scripts/download_statsbomb.py --competition 2 --season 27             # semua pertandingan

Hasil disimpan di data/statsbomb/ (folder ini sudah di-.gitignore dan di-mount ke NiFi).
Hanya memakai library standar Python, jadi tidak perlu pip install.

Sumber: https://github.com/statsbomb/open-data
Wajib: cantumkan StatsBomb sebagai sumber data (lihat LICENSE/user agreement di repo tersebut).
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
    raise RuntimeError(f"Gagal mengunduh {url}: {last}")


def save(rel_path: str, force: bool = False) -> bool:
    """Simpan file jika belum ada. Return True kalau baru diunduh."""
    dest = OUT / rel_path
    if dest.exists() and dest.stat().st_size > 0 and not force:
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(fetch(rel_path))
    return True


def main() -> int:
    ap = argparse.ArgumentParser(description="Unduh StatsBomb Open Data (subset)")
    ap.add_argument("--list", action="store_true", help="tampilkan daftar kompetisi/musim lalu keluar")
    ap.add_argument("--competition", type=int, help="competition_id")
    ap.add_argument("--season", type=int, help="season_id")
    ap.add_argument("--limit", type=int, default=None, help="batasi jumlah pertandingan (untuk uji coba)")
    ap.add_argument("--delay", type=float, default=0.3, help="jeda antar unduhan (detik)")
    ap.add_argument("--no-lineups", action="store_true", help="lewati file lineups")
    args = ap.parse_args()

    save("competitions.json", force=True)
    comps = json.loads((OUT / "competitions.json").read_text(encoding="utf-8"))

    if args.list:
        print(f"{'comp_id':>7} {'season_id':>9}  kompetisi / musim")
        for c in sorted(comps, key=lambda x: (x["competition_name"], x["season_name"])):
            print(f"{c['competition_id']:>7} {c['season_id']:>9}  "
                  f"{c['country_name']} | {c['competition_name']} | {c['season_name']}")
        return 0

    if args.competition is None or args.season is None:
        ap.error("--competition dan --season wajib diisi (atau pakai --list)")

    match_ = [c for c in comps if c["competition_id"] == args.competition and c["season_id"] == args.season]
    if not match_:
        print("Kombinasi competition/season tidak ada di open data. Jalankan dengan --list.")
        return 1
    c = match_[0]
    print(f"Kompetisi: {c['country_name']} | {c['competition_name']} | {c['season_name']}")

    matches_rel = f"matches/{args.competition}/{args.season}.json"
    save(matches_rel, force=True)
    matches = json.loads((OUT / matches_rel).read_text(encoding="utf-8"))
    print(f"Jumlah pertandingan di metadata: {len(matches)}")

    if args.limit:
        matches = matches[: args.limit]
        print(f"Dibatasi ke {len(matches)} pertandingan (--limit)")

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
            print(f"  {i}/{len(matches)} pertandingan diproses (baru: {new}, sudah ada: {skipped})")

    total = sum(f.stat().st_size for f in OUT.rglob("*.json"))
    print(f"Selesai. Folder: {OUT}  | total ukuran: {total / 1024 / 1024:.1f} MB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
