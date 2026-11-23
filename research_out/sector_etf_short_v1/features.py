"""SECTOR_ETF_SHORT_V1 — features only (NO outcomes). usage (repo root): backend/.venv/bin/python research_out/sector_etf_short_v1/features.py
Input data/etf_1d.parquet (build_etf.py: Massive grouped daily, split-adjusted at source; GDX < 2006-05-22 and IHI < 2006-05-05
are a different fund on a reused ticker → dropped).
Per ETF: Wilder ATR14 % (atrp), backend/tr_range.compute(h, l, c) (causal), eligible bar = ≥ 250 bars of the ETF's history.
  S1 row = the bar whose tr_ev holds 'SOW→…' (close below the live box floor = breakdown bar); short at the next open.
  S2 row = first bar q in (t, t+15] with high ≥ old floor and close < old floor, no earlier close back above the floor (failed retest).
  S3 = S1 and SPY close(t) < EMA200(SPY close)(t).
Output data/bars.parquet (sym, d, o, h, l, c, atrp, ok, spy_dn) and data/events.parquet (arm, sym, d, row, floor)."""
import os, sys
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from tr_range import compute

X = pd.read_parquet(f"{H}/data/etf_1d.parquet")
X = X[~((X.sym == "GDX") & (X.d < "2006-05-22")) & ~((X.sym == "IHI") & (X.d < "2006-05-05"))]
X = X.sort_values(["sym", "d"]).reset_index(drop=True)
spy = X[X.sym == "SPY"].set_index("d").c
spy_dn = (spy < spy.ewm(span=200, adjust=False).mean()) & (np.arange(len(spy)) >= 200)
B, E = [], []
for s, g in X[X.sym != "SPY"].groupby("sym"):
    g = g.reset_index(drop=True)
    h, l, c = (g[k].to_numpy(float) for k in ("h", "l", "c"))
    tr = np.maximum(h - l, np.maximum(np.abs(h - np.r_[np.nan, c[:-1]]), np.abs(l - np.r_[np.nan, c[:-1]])))
    tr[0] = h[0] - l[0]
    g["atrp"] = pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().to_numpy() / c
    g["ok"] = np.arange(len(g)) >= 250
    g["spy_dn"] = spy_dn.reindex(g.d).fillna(False).to_numpy(bool)
    r = compute(h, l, c); prev = None
    for i, x in enumerate(r):
        ev = (x or {}).get("tr_ev") or []
        if any(v.startswith("SOW→") for v in ev) and prev:
            lo = float(prev["tr_lo"])
            E.append(("S1", s, i, lo))
            if g.spy_dn[i]:
                E.append(("S3", s, i, lo))
            for q in range(i + 1, min(i + 16, len(g))):
                if c[q] > lo:
                    break
                if h[q] >= lo and c[q] < lo:
                    E.append(("S2", s, q, lo)); break
        prev = x if x and x.get("tr_id") else (prev if not x else None)
    B.append(g)
B = pd.concat(B, ignore_index=True)
off = B.groupby("sym").cumcount().to_numpy(); B["i"] = off
E = pd.DataFrame(E, columns=["arm", "sym", "i", "floor"]).merge(B[["sym", "i", "d", "ok"]], on=["sym", "i"])
E = E[E.ok].drop(columns="ok")
B.to_parquet(f"{H}/data/bars.parquet", index=False); E.to_parquet(f"{H}/data/events.parquet", index=False)
E["w"] = np.where(E.d <= "2012-12-31", "MINE", np.where(E.d <= "2021-12-31", "VERIFY", "HOLDOUT"))
print(E.groupby(["arm", "w"]).agg(n=("d", "size"), days=("d", "nunique"), etfs=("sym", "nunique")).to_string())
print(E[E.arm == "S1"].groupby("sym").size().to_string())
