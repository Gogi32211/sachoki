"""N0.2 — refresh the Superchart TABLE-row parts of the PROD era before N0.3 marks (2026-11-29).

Until now research_out/cooccur_v3/data_extra/table_parts was built once (last 2026-10-30), so every T|… mark (▽△, BUY, RSI, CCI, VOL7, PV,
SHAPE, UDN★, L-VX, OVD, ECHO, 💥15m, ⚖️W …) stopped at that date in the lake. Now, every night (≈ 10 min):
  1. research_out/cooccur_v3/build_table_marks.py           (prod; deletes only its own parts)
  2. research_out/rows_a_hist/build.py / build_s2 / build_s3 / build_s4 prod   (📦 BOX · 🏛 TR · 🏛 ფაზა·ტიპი · 🕯 W2 · WICK · 89↺ ·
     🎬 მოქმედება · 〰 RSI-C · 〰 FURIE ×5 · 🏆 RS დღე · 523 ACC# · 📈E1 — the 20-year twins are in table_parts_hist, built once)
  3. research_out/tz_rows_lake/build.py prod   (2026-12-14: TZ 1D ↑↓ arrows · TZ W · TZ M · TZ 4H · TZ 1H from the app's arrow stores
     data/tz_arrows*.parquet; hist twins built once. Those stores are written AFTER this node — they read the lake — so the newest
     day's TZ rows enter the lake one night later.)
Each step is independent; a failed step keeps its previous parts. Exit 1 if any step failed (N0.3 does not depend on this node)."""
import os, subprocess, sys, time
from . import paths

ROOT = os.path.dirname(paths.RESEARCH)
STEPS = [["research_out/cooccur_v3/build_table_marks.py"]] + [[f"research_out/rows_a_hist/{f}", "prod"] for f in ("build.py", "build_s2.py", "build_s3.py", "build_s4.py")]
STEPS += [["research_out/tz_rows_lake/build.py", "prod"]]


def main():
    bad = 0
    for st in STEPS:
        t0 = time.time()
        r = subprocess.run([sys.executable, *st], cwd=ROOT, capture_output=True, text=True)
        tail = (r.stdout or r.stderr or "").strip().splitlines()[-1:] or [""]
        print(f"N0.2 {'✓' if r.returncode == 0 else '✗'} {st[0]} ({time.time() - t0:.0f}s) {tail[0][:160]}", flush=True)
        bad += r.returncode != 0
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
