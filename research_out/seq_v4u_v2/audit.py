"""SEQ_V4U_V2 magnitude audit (POST-HOC, descriptive; the sealed verdict is in RESULT.json). Questions:
1. DN passers: 952 / 984 contain x_mtf_conf_0 (mtf_score_conf 0/3, already a V4 −5 'HARD SKIP' key). Is the effect the ORDER, or
   just "x_mtf_conf_0 on t-1 / t" whatever comes next? (event-level x = A2w − ATR-decile mean of the universe, same window)
2. Concentration of the top passers on both sides: days, tickers, share from the 10 most extreme days / 5 tickers, years,
   dollar volume vs the universe (a coverage / liquidity proxy?).
usage: backend/.venv/bin/python research_out/seq_v4u_v2/audit.py"""
import collections
import json
import os
import sys

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]
S = pd.read_parquet(f"{ROOT}/data/v4_signals.parquet", columns=["ticker", "date", "v4_keys"]).sort_values(["ticker", "date"]).reset_index(drop=True)
TW = json.load(open(f"{ROOT}/frontend/src/lib/v4UniqueMap.json"))["twin"]
ks = S.v4_keys.fillna("").map(lambda s: " " + " ".join(sorted({TW.get(k, k) for k in s.split()})) + " ").to_numpy()
del S["v4_keys"]
_HC = {}


def has(k):
    if k not in _HC:
        _HC[k] = np.fromiter((f" {k} " in s for s in ks), bool, len(ks))
    return _HC[k]


tk = S.ticker.to_numpy(); dt = pd.to_datetime(S.date).to_numpy()
same = np.r_[False, (tk[1:] == tk[:-1]) & ((dt[1:] - dt[:-1]) <= np.timedelta64(7, "D"))]
sh = lambda m, k=1: np.r_[np.zeros(k, bool), m[:-k]] & same & (np.r_[False, same[:-1]] if k == 2 else True)

bk = Book21(first="2021-07-01", last="2026-10-28")
r = bk.rows_of("sym", tk, S.date.to_numpy()); okr = r >= 0
el = np.zeros(len(S), bool); el[okr] = bk.ok[r[okr]] & np.isfinite(bk.A2[r[okr]])
ATRP = np.full(len(S), np.nan); ATRP[okr] = bk.atrp[r[okr]]
ENDED = np.zeros(len(S), bool); ENDED[el] = (r[el] + 61) >= bk.ends_of[r[el]]
UNI = el & (ATRP <= 0.10) & ~ENDED
DV = np.full(len(S), np.nan); DV[okr] = bk.c[r[okr]] * bk.B.avg_vol_20d.to_numpy(float)[r[okr]]
A2 = np.full(len(S), np.nan); A2[el] = bk.A2[r[el]]
DAY = np.full(len(S), "", object); DAY[el] = bk.D[r[el]]
X = np.full(len(S), np.nan); W = {}
for w in ("MINE", "VERIFY"):
    m = np.zeros(len(S), bool); m[el] = bk.in_window(r[el], *WIN[w]); m &= UNI; W[w] = m
    lo, hi = np.quantile(A2[m], [0.01, 0.99]); a = np.clip(A2[m], lo, hi)
    dec = np.searchsorted(np.quantile(ATRP[m], np.arange(1, 10) / 10), ATRP[m], side="right")
    X[m] = a - pd.Series(a).groupby(dec).transform("mean").to_numpy()
dv_med = {w: float(np.nanmedian(DV[W[w]])) for w in W}


def desc(m):
    out = {}
    for w in W:
        mm = m & W[w]; x = X[mm]
        if len(x) == 0:
            out[w] = {"n": 0}; continue
        d = DAY[mm]; t = tk[mm]; ds = pd.Series(x).groupby(d).sum(); ts = pd.Series(x).groupby(t).sum()
        sgn = np.sign(x.sum()) or 1
        out[w] = {"n": int(len(x)), "days": int(len(ds)), "tickers": int(len(ts)), "mean": round(float(x.mean()), 2), "median": round(float(np.median(x)), 2),
                  "share_10_days": round(float(ds.sort_values(ascending=sgn > 0).tail(10).sum() / x.sum()), 3),
                  "share_5_tickers": round(float(ts.sort_values(ascending=sgn > 0).tail(5).sum() / x.sum()), 3),
                  "dollar_vol_median_vs_universe": round(float(np.nanmedian(DV[mm]) / dv_med[w]), 3),
                  "atr_pct_median": round(float(np.nanmedian(ATRP[mm]) * 100), 2),
                  "by_year": pd.Series(x).groupby(pd.Series(d).str[:4]).mean().round(2).to_dict()}
    return out


M0 = has("x_mtf_conf_0")
out = {"x_mtf_conf_0_on_t": desc(M0), "x_mtf_conf_0_on_t-1": desc(sh(M0)), "x_mtf_conf_0_on_t-1_and_t": desc(sh(M0) & M0),
       "x_mtf_conf_0_on_t-2_t-1_t": desc(sh(M0, 2) & sh(M0) & M0), "x_mtf_conf_0_on_t-1_not_t": desc(sh(M0) & ~M0)}
R = json.load(open(f"{H}/RESULT.json"))
seqs = {}
for side in ("UP", "DN"):
    for p in R["selected"][side]["passing_top100"][:8]:
        k = p["seq"].split(" → ")
        m = has(k[-1]) & sh(has(k[-2]))
        if len(k) == 3:
            m &= sh(has(k[0]), 2)
        seqs[f"{side} {p['seq']}"] = desc(m)
    # union of all passing events (top 100) — how many distinct events / names carry the side
    U = np.zeros(len(S), bool)
    for p in R["selected"][side]["passing_top100"]:
        k = p["seq"].split(" → "); m = has(k[-1]) & sh(has(k[-2]))
        if len(k) == 3:
            m &= sh(has(k[0]), 2)
        U |= m
    seqs[f"{side} UNION of top-100 passers"] = desc(U)
out["sequences"] = seqs
json.dump(out, open(f"{H}/AUDIT.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps(out, indent=1, ensure_ascii=False, default=str))
