"""🗓 Weekly context store → data/weekly_ctx.parquet (nightly, after the ⚖️ EVIDENCE store).

WEEKLY_CTX_V1 (2026-10-24, sealed aef893466f9bfea2, k=3) measured the PREVIOUS complete ISO week's context on
daily Edge fires (book exit vs ATR-matched control, day-clustered, VERIFY 2024-26):
  B  ⚖️W ≥ 5 in the previous week          +0.51 pp [+0.16, +0.84] vs the rest, every year, MINE +0.65 → booster
  C  the fire's own Edge code fired on the  −0.67 pp [−1.19, −0.15], every year, MINE −0.25 → haircut
     previous week's WEEKLY bar
  A  🔄+W rank ≥ 8                           +0.15, CI spans 0 → not used
This store carries exactly the two tested inputs per (ticker, ISO week): evw = the union of the stored 3-bar-window
⚖️ letters over the week's sessions (the study's definition — it can include up to 2 sessions before the week),
and w_codes = the Edge codes that fired on that week's bar in data/studio_1w.duckdb (edge_replay._pull's query +
_prep; studio_1w stamps the Sunday BEFORE the week). brain/live.py reads the row of the week before the signal bar.
Read-only inputs, atomic replace.
"""
from __future__ import annotations

import inspect
import os
import sys
import time

import duckdb
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE); os.chdir(HERE)
ROOT = os.path.dirname(HERE); DATA = os.path.join(ROOT, "data"); OUT = os.path.join(DATA, "weekly_ctx.parquet")
from studio.paths import db_path          # noqa: E402
t0 = time.time()
log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)


def wkey(dates) -> pd.Series:
    iso = pd.to_datetime(pd.Series(dates)).dt.isocalendar()
    return (iso.year.astype(int) * 100 + iso.week.astype(int)).reset_index(drop=True)


def weekly_codes() -> pd.DataFrame:
    import edge_replay as ER
    src = inspect.getsource(ER._pull)
    sql = src[src.index("WITH r AS"):src.index('""").fetchdf()')]
    sql = (sql.replace("{dv_floor}", "3000000").replace("{_tkf}", "")
              .replace("AND date >= DATE '{as_of}' - INTERVAL {int(months)*31 + 40} DAY", ""))
    c = duckdb.connect(db_path("studio_1w.duckdb"), read_only=True)
    try:
        df = c.execute(sql).fetchdf()
    finally:
        c.close()
    df = ER._prep(df)
    import datetime as _dt
    def _k(d: str) -> int:
        y, w, _ = (_dt.date.fromisoformat(d) + _dt.timedelta(days=1)).isocalendar()
        return y * 100 + w
    rows = []
    for tk, g in df.groupby("ticker", sort=False):
        for d, codes in ER._edges_from_group(g).items():
            if codes:
                rows.append((tk, _k(d), " ".join(codes)))
    return pd.DataFrame(rows, columns=["ticker", "k", "w_codes"])


def main():
    ev = pd.read_parquet(os.path.join(DATA, "evidence.parquet"), columns=["ticker", "date", "ev_ax"])
    ev["k"] = wkey(ev["date"].astype(str).str[:10]).to_numpy(); ev["ev_ax"] = ev["ev_ax"].fillna("")
    ew = ev.groupby(["ticker", "k"]).ev_ax.agg(lambda s: len(set("".join(s)))).rename("evw").reset_index()
    log("evw", len(ew))
    wc = weekly_codes(); log("weekly edge weeks", len(wc))
    out = ew.merge(wc, on=["ticker", "k"], how="outer")
    out["w_codes"] = out["w_codes"].fillna("")
    tmp = OUT + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, OUT)
    log("wrote", OUT, len(out), "rows")


if __name__ == "__main__":
    main()
