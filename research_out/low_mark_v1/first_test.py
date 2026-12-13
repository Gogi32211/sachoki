"""LOW_MARK_V1 — FIRST TEST (user-approved 2026-12-13 "ki, meore — T11/T12 da L43"). Historical data is ALREADY SEEN (IGNITION_MAP_V1 screened
all liquid rows 2004-26 and found these marks), so this is descriptive and decides only whether a forward is worth sealing.
Arms (k = 2): A = T11 or T12 (sig_t11 | sig_t12) · B = L43 (v4:l43), each "present in the 3 bars ending at the decision row".
Question: on a confirmed low (IGNITION_MAP_V1 events; decision D = t+3, the marks looked at t+1 … t+3 = D−2 … D), does the LOW add anything
beyond the mark itself? STOP rule (same as LOW_RS_AGE_V1): interaction = M(low ∧ mark) − M(no-low row with the mark in its last 3 bars), same
date × ATR quintile × price band, pooled 2004-21, < +0.19 → STOP that arm. M = Book21 market excess (Book exit) at the decision row.
Descriptive: within lows, mark vs no mark (same cells), in M and in stop-trade R; the combination A ∧ B.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/low_mark_v1/first_test.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from analytics import paths  # noqa: E402

t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
ARMS = {"T11/T12": ["sig_t11", "sig_t12"], "L43": ["v4:l43"]}
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; M2 = bk.market_excess(); A2 = bk.A2
tk = bk.tk; D = bk.D; ends = bk.ends_of
dcode, days = pd.factorize(pd.Series(D), sort=True); days = pd.Series(days).astype(str); year = days.str[:4].astype(int).to_numpy()[dcode]
atrq = np.searchsorted(bk.qs, bk.atrp); band = bk.band
LT = pq.read_table(paths.BARS, columns=["ticker", "d"]).to_pandas()
ltk = LT.ticker.astype("category"); code = ltk.cat.codes.to_numpy(); cats = ltk.cat.categories
st_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; en_ = np.r_[st_[1:], len(code)]
rngmap = {cats[code[a]]: (int(a), int(b_)) for a, b_ in zip(st_, en_)}; ld = LT.d.astype(str).to_numpy(); NL = len(LT); del LT
b2l = np.full(n, -1, np.int64); Ds = D.astype(str)
for s, e in zip(bk.starts, np.r_[bk.starts[1:], n]):
    t = tk[s]
    if t not in rngmap: continue
    a, b_ = rngmap[t]; pos = a + np.searchsorted(ld[a:b_], Ds[s:e])
    okp = pos < b_; okp[okp] = ld[pos[okp]] == Ds[s:e][okp]; b2l[s:e] = np.where(okp, pos, -1)
lstart = np.full(NL, 0, np.int64)
for a, b_ in zip(st_, en_): lstart[a:b_] = a
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")
li = np.arange(NL)
win3 = {}
for arm, atoms in ARMS.items():
    bm = np.zeros(NL + 1, bool)
    for nm in atoms:
        j = names.index(nm); bm[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])] = True
    cs = np.r_[0, np.cumsum(bm[:NL], dtype=np.int32)]
    lo = np.maximum(li - 2, lstart)
    any3 = (cs[li + 1] - cs[lo]) > 0                                   # mark in the 3 lake bars ending at this row
    win3[arm] = np.where(b2l >= 0, any3[np.maximum(b2l, 0)], False)
    log(arm, "rows with the mark in the last 3 bars (ok)", int((win3[arm] & bk.ok).sum()))

E = pd.read_parquet(f"{RO}/ignition_map_v1/data/events.parquet")
Dr = E.row_t.to_numpy() + 3
E["M"] = np.where(bk.ok[Dr], M2[Dr], np.nan); E["A2"] = np.where(bk.ok[Dr], A2[Dr], np.nan)
E["cell"] = dcode[Dr].astype(np.int64) * 15 + atrq[Dr] * 3 + band[Dr]; E["yr"] = year[Dr]
for arm in ARMS: E[arm] = win3[arm][Dr]
E["both"] = E["T11/T12"] & E["L43"]
sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
near = np.zeros(n + 1, np.int32)
np.add.at(near, np.maximum(Dr - 10, sof[Dr]), 1); np.add.at(near, np.minimum(Dr + 11, ends[Dr]), -1)
near = np.cumsum(near)[:n] > 0
cell_all = dcode.astype(np.int64) * 15 + atrq * 3 + band
ERAS = {"2004-12": (2004, 2012), "2013-21": (2013, 2021), "2022-26": (2022, 2026)}


def interaction(arm, lo_y, hi_y):
    nl = bk.ok & np.isfinite(M2) & win3[arm] & ~near
    cm = pd.Series(M2[nl]).groupby(cell_all[nl]).mean(); cn = pd.Series(M2[nl]).groupby(cell_all[nl]).size()
    ca = pd.Series(A2[nl]).groupby(cell_all[nl]).mean()
    x = E[E[arm] & np.isfinite(E.M) & (E.yr >= lo_y) & (E.yr <= hi_y)].copy()
    x["cm"] = x.cell.map(cm); x["cn"] = x.cell.map(cn); x["ca"] = x.cell.map(ca); x = x[x.cn >= 3]
    d = x.M - x.cm; da = x.A2 - x.ca
    dayid = x.cell.to_numpy() // 15
    sums = pd.Series(d.to_numpy()).groupby(dayid).sum().to_numpy(); cnts = pd.Series(d.to_numpy()).groupby(dayid).size().to_numpy()
    byday = sums / cnts
    rng = np.random.default_rng(20261213)
    bs = []
    for _ in range(2000):                                               # day-cluster bootstrap of the EVENT-weighted mean
        k = rng.integers(0, len(sums), len(sums)); bs.append(sums[k].sum() / cnts[k].sum())
    r = {"n_low_with_mark": int(len(x)), "days": int(len(byday)), "no_low_rows_with_mark": int(nl.sum()),
         "M_low": round(float(x.M.mean()), 3), "M_nolow_same_cells": round(float(x.cm.mean()), 3), "interaction_M": round(float(d.mean()), 3),
         "day_bootstrap_95%": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)], "interaction_A2": round(float(da.mean()), 3),
         "interaction_M_equal_per_day": round(float(byday.mean()), 3), "share_of_events_on_top5pct_days_%": round(100 * float(np.sort(cnts)[::-1][:max(1, len(cnts) // 20)].sum() / cnts.sum()), 1)}
    for e_, (a, b_) in ERAS.items():
        mm = (x.yr >= a) & (x.yr <= b_)
        if mm.any(): r[e_] = round(float(d[mm].mean()), 3)
    yy = d.groupby(x.yr).mean()
    r["years_positive"] = f"{int((yy > 0).sum())}/{len(yy)}"
    return r


def within_lows(arm, col):
    x = E[np.isfinite(E[col])].copy()
    g = x.groupby(["cell", arm])[col].mean().unstack().dropna()
    w = x[x[arm]].groupby("cell").size().reindex(g.index)
    d = g[True] - g[False]; yrs = days.str[:4].astype(int).to_numpy()[g.index.to_numpy() // 15]
    out = {"diff": round(float(np.average(d, weights=w)), 3), "cells": int(len(g))}
    for e_, (a, b_) in ERAS.items():
        m = (yrs >= a) & (yrs <= b_)
        out[e_] = round(float(np.average(d[m], weights=w[m])), 3) if m.any() else None
    return out


OUT = {}
for arm in ARMS:
    OUT[arm] = {"FIRST_TEST_2004_21": interaction(arm, 2004, 2021), "first_test_2022_26": interaction(arm, 2022, 2026)}
    OUT[arm]["STOP"] = bool(OUT[arm]["FIRST_TEST_2004_21"]["interaction_M"] < 0.19)
    OUT[arm]["within_lows_M"] = within_lows(arm, "M"); OUT[arm]["within_lows_R"] = within_lows(arm, "R")
    OUT[arm]["lows_with_mark"] = {"n": int(E[arm].sum()), "share_%": round(100 * float(E[arm].mean()), 2), "M": round(float(E.M[E[arm]].mean()), 3),
                                  "R": round(float(E.R[E[arm]].mean()), 3), "win_%": round(100 * float((E["ret_%"][E[arm]] > 0).mean()), 1)}
OUT["both_descriptive"] = {"n": int(E.both.sum()), "M": round(float(E.M[E.both].mean()), 3), "R": round(float(E.R[E.both].mean()), 3)}
OUT["all_lows"] = {"M": round(float(E.M.mean()), 3), "R": round(float(E.R.mean()), 3)}
json.dump(OUT, open(f"{H}/first_test.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)); log("done")
