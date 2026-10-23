"""h1_capit_build.py — rebuild backend/onehour_capit.json, the 1H "VX-climax → R2X reclaim" day set (2026-10-23).

WHY THIS FILE EXISTS
  The 🕐 1H-CONFIRMED BOTTOM setup (H1B, 2026-06-29, project_h1_confirmed_bottom) reads its 1H events from
  onehour_capit.json — "precomputed, refresh periodically". The original builder was never committed and the
  JSON itself was gone (stale-data audit 2026-10-23: not on disk anywhere), so for months:
    · edge_replay `h1c` was always False → E_h1bottom / E_h1bottom_SC never fired (Superchart, Ultra, brain);
    · /api/h1-bottom-scan returned nothing;
    · the 🕐1H-confirm badge in washout_reversal_scan and l43_triple_scan never appeared.
  This rebuilds it from the definition recorded with the validation, and runs nightly.

DEFINITION (memory project_h1_confirmed_bottom, h1_bottom_scan.py docstring)
  Per ticker on the 1H timeframe (studio 1h DB, deduplicated per ticker × timestamp):
    VX-climax  = a 1H bar whose bar_line5 carries the VIX-Fix spike token 'VX' AND rsi_14 < 30
    R2X        = a 1H bar whose bar_line5 carries 'R2X' (RSI2 cross back up out of oversold), not a VB bar
    event      = an R2X bar with a VX-climax among the PRIOR 10 1H bars (the reclaim after the climax)
  The event is stamped on the R2X bar's calendar day (the daily bar of that same session), so it is known by
  that day's close — the daily setups enter at the next open.
  Check: MRNA 2025-11-20 20:30 VX RSI 23.9 → 2025-11-21 14:30 VR-PS-R2X (B) = event 2025-11-21 (the bottom the
  setup was born from); the original file held ~184k ticker-days over ~4.7k tickers.

OUTPUT  backend/onehour_capit.json  {"events": {TICKER: [YYYY-MM-DD, ...]}, "as_of", "built_at", "n_days", ...}
        atomic replace. Read-only on the DB.
"""
from __future__ import annotations
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
OUT = os.path.join(HERE, "onehour_capit.json")
LOOKBACK = 10          # prior 1H bars searched for the VX-climax
RSI_CLIMAX = 30.0


def build() -> dict:
    import duckdb
    from studio.db import tf_db_path
    con = duckdb.connect(tf_db_path("1h"), read_only=True)
    try:
        rows = con.execute(f"""
            WITH b AS (
                SELECT ticker, date, coalesce(bar_line5, '') l5, rsi_14, coalesce(vol_bucket, '') vb
                FROM bars
                QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1),
            f AS (
                SELECT ticker, date, vb,
                       (l5 LIKE '%R2X%') AS r2x,
                       CASE WHEN l5 LIKE '%VX%' AND rsi_14 < {RSI_CLIMAX} THEN 1 ELSE 0 END AS climax
                FROM b),
            w AS (
                SELECT ticker, date, vb, r2x,
                       max(climax) OVER (PARTITION BY ticker ORDER BY date
                                         ROWS BETWEEN {LOOKBACK} PRECEDING AND 1 PRECEDING) AS prior_climax
                FROM f)
            SELECT DISTINCT ticker, CAST(CAST(date AS DATE) AS VARCHAR) d
            FROM w WHERE r2x AND vb <> 'VB' AND prior_climax = 1
            ORDER BY ticker, d""").fetchall()
        as_of = str(con.execute("SELECT max(date) FROM bars").fetchone()[0])[:10]
    finally:
        con.close()
    ev: dict = {}
    for t, d in rows:
        ev.setdefault(t, []).append(d)
    return {"events": ev, "as_of": as_of, "built_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "n_tickers": len(ev), "n_days": len(rows),
            "definition": f"1H R2X bar (not VB) with a VX-climax (bar_line5 VX and RSI14 < {RSI_CLIMAX:g}) in the prior "
                          f"{LOOKBACK} 1H bars; stamped on the R2X bar's day. Rebuilt 2026-10-23 (h1_capit_build.py)."}


def main():
    t0 = time.time()
    out = build()
    tmp = OUT + ".tmp"
    with open(tmp, "w") as f:
        json.dump(out, f)
    os.replace(tmp, OUT)
    print(f"onehour_capit.json: {out['n_days']} ticker-days · {out['n_tickers']} tickers · as_of {out['as_of']} · "
          f"{time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
