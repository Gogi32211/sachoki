"""LOW_MARK_V1 — FIRST TEST 2 (user 2026-12-14: "L34 dabal wertilze, an xshirad aris L43 da shemdeg barze L34"). Same design as first_test.py
(IGNITION_MAP_V1 confirmed lows, decision row D = t+3, M = Book21 market excess with the Book exit, cells = date x ATR quintile x price band).
Historical data is ALREADY SEEN -> descriptive; arms 3 and 4 of this family (multiplicity: 4 looks).
Arms: L34 = v4:l34 on any bar of D-2..D · SEQ = L43 on bar i-1 and L34 on bar i, i in D-2..D (so L43 may sit on the low bar t itself).
Rule stated before the run (same as first_test.py): interaction = M(low & arm) - M(no-low row with the arm in its last 3 bars), same cells,
pooled 2004-21, < +0.19 -> STOP that arm.
Descriptive: does the L34 follow-up add to L43? lows with SEQ vs lows with L43 in D-3..D-1 NOT followed by L34 (same cells); position of the
sequence; base rate P(L34 next bar | L43) vs P(L34).
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/low_mark_v1/first_test2.py"""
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


def bitmap(nm):
    bm = np.zeros(NL, bool); j = names.index(nm); bm[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])] = True
    return bm


b34 = bitmap("v4:l34"); b43 = bitmap("v4:l43")
seq = b34.copy(); seq[1:] &= b43[:-1]; seq[0] = False; seq &= (li - 1) >= lstart            # L43 on i-1 and L34 on i, same ticker
l43_nofollow = b43.copy(); l43_nofollow[:-1] &= ~b34[1:]                                       # L43 not followed by L34 on the next bar
base = {"P(L34 next bar | L43) %": round(100 * float(seq.sum() / max(1, b43[:-1].sum())), 1), "P(L34) all bars %": round(100 * float(b34.mean()), 1),
        "P(L43) all bars %": round(100 * float(b43.mean()), 2), "seq rows": int(seq.sum())}
log("base rates", base)


def any_in(bm, back_lo, back_hi):
    """any mark on lake rows li-back_lo .. li-back_hi (same ticker)."""
    cs = np.r_[0, np.cumsum(bm, dtype=np.int32)]
    lo = np.maximum(li - back_lo, lstart); hi = np.maximum(li - back_hi + 1, lo)
    return (cs[hi] - cs[lo]) > 0


toB = lambda x: np.where(b2l >= 0, x[np.maximum(b2l, 0)], False)
win = {"L34": toB(any_in(b34, 2, 0)), "SEQ": toB(any_in(seq, 2, 0)), "L43": toB(any_in(b43, 2, 0)),
       "L43w_noL34": toB(any_in(l43_nofollow, 3, 1)) & ~toB(any_in(seq, 2, 0))}
for k, v in win.items(): log(k, "ok rows", int((v & bk.ok).sum()))

E = pd.read_parquet(f"{RO}/ignition_map_v1/data/events.parquet")
Dr = E.row_t.to_numpy() + 3
E["M"] = np.where(bk.ok[Dr], M2[Dr], np.nan); E["A2"] = np.where(bk.ok[Dr], A2[Dr], np.nan)
E["cell"] = dcode[Dr].astype(np.int64) * 15 + atrq[Dr] * 3 + band[Dr]; E["yr"] = year[Dr]
for arm in win: E[arm] = win[arm][Dr]
lD = b2l[Dr]; okl = lD >= 3
for k, off in (("seq_at_t+1", 2), ("seq_at_t+2", 1), ("seq_at_t+3", 0)):
    E[k] = np.where(okl, seq[np.maximum(lD - off, 0)], False)
E["l43_on_low_bar"] = np.where(okl, b43[np.maximum(lD - 3, 0)], False)
sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
near = np.zeros(n + 1, np.int32)
np.add.at(near, np.maximum(Dr - 10, sof[Dr]), 1); np.add.at(near, np.minimum(Dr + 11, ends[Dr]), -1)
near = np.cumsum(near)[:n] > 0
cell_all = dcode.astype(np.int64) * 15 + atrq * 3 + band
ERAS = {"2004-12": (2004, 2012), "2013-21": (2013, 2021), "2022-26": (2022, 2026)}


def interaction(arm, lo_y, hi_y):
    nl = bk.ok & np.isfinite(M2) & win[arm] & ~near
    cm = pd.Series(M2[nl]).groupby(cell_all[nl]).mean(); cn = pd.Series(M2[nl]).groupby(cell_all[nl]).size()
    x = E[E[arm] & np.isfinite(E.M) & (E.yr >= lo_y) & (E.yr <= hi_y)].copy()
    x["cm"] = x.cell.map(cm); x["cn"] = x.cell.map(cn); x = x[x.cn >= 3]
    d = x.M - x.cm
    dayid = x.cell.to_numpy() // 15
    sums = pd.Series(d.to_numpy()).groupby(dayid).sum().to_numpy(); cnts = pd.Series(d.to_numpy()).groupby(dayid).size().to_numpy()
    byday = sums / cnts
    rng = np.random.default_rng(20261214); bs = []
    for _ in range(2000):
        k = rng.integers(0, len(sums), len(sums)); bs.append(sums[k].sum() / cnts[k].sum())
    r = {"n_low_with_arm": int(len(x)), "days": int(len(byday)), "tickers": int(x.sym.nunique()) if "sym" in x else None, "no_low_rows_with_arm": int(nl.sum()),
         "M_low": round(float(x.M.mean()), 3), "M_nolow_same_cells": round(float(x.cm.mean()), 3), "interaction_M": round(float(d.mean()), 3),
         "day_bootstrap_95%": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)],
         "interaction_M_equal_per_day": round(float(byday.mean()), 3),
         "share_of_events_on_top5pct_days_%": round(100 * float(np.sort(cnts)[::-1][:max(1, len(cnts) // 20)].sum() / cnts.sum()), 1)}
    for e_, (a, b_) in ERAS.items():
        mm = (x.yr >= a) & (x.yr <= b_)
        if mm.any(): r[e_] = round(float(d[mm].mean()), 3)
    yy = d.groupby(x.yr).mean(); r["years_positive"] = f"{int((yy > 0).sum())}/{len(yy)}"
    return r


def contrast(a_col, b_col, col):
    """lows with a vs lows with b, same cells, weighted by the a count."""
    x = E[np.isfinite(E[col]) & (E[a_col] | E[b_col])].copy(); x["g"] = np.where(x[a_col], "a", "b")
    g = x.groupby(["cell", "g"])[col].mean().unstack().dropna()
    w = x[x.g == "a"].groupby("cell").size().reindex(g.index)
    d = g["a"] - g["b"]; yrs = days.str[:4].astype(int).to_numpy()[g.index.to_numpy() // 15]
    out = {"diff": round(float(np.average(d, weights=w)), 3), "cells": int(len(g)), "n_a_in_cells": int(w.sum())}
    for e_, (a, b_) in ERAS.items():
        m = (yrs >= a) & (yrs <= b_)
        out[e_] = round(float(np.average(d[m], weights=w[m])), 3) if m.any() else None
    return out


def desc(mask):
    x = E[mask]
    return {"n": int(len(x)), "share_of_lows_%": round(100 * float(mask.mean()), 2), "M": round(float(x.M.mean()), 3), "R": round(float(x.R.mean()), 3),
            "win_%": round(100 * float((x["ret_%"] > 0).mean()), 1),
            "M_by_era": {e_: round(float(x.M[(x.yr >= a) & (x.yr <= b_)].mean()), 3) for e_, (a, b_) in ERAS.items()},
            "R_by_era": {e_: round(float(x.R[(x.yr >= a) & (x.yr <= b_)].mean()), 3) for e_, (a, b_) in ERAS.items()}}


OUT = {"base_rates": base}
for arm in ("L34", "SEQ"):
    OUT[arm] = {"FIRST_TEST_2004_21": interaction(arm, 2004, 2021), "first_test_2022_26": interaction(arm, 2022, 2026), "lows": desc(E[arm])}
    OUT[arm]["STOP"] = bool(OUT[arm]["FIRST_TEST_2004_21"]["interaction_M"] < 0.19)
OUT["lows_L43_no_L34_next"] = desc(E["L43w_noL34"])
OUT["SEQ_vs_L43_without_L34_next"] = {"M": contrast("SEQ", "L43w_noL34", "M"), "R": contrast("SEQ", "L43w_noL34", "R")}
OUT["SEQ_position"] = {k: desc(E[k]) for k in ("seq_at_t+1", "seq_at_t+2", "seq_at_t+3")}
OUT["L43_on_low_bar"] = desc(E.l43_on_low_bar); OUT["L43_on_low_bar_then_L34"] = desc(E["seq_at_t+1"])
OUT["L43_on_low_bar_no_L34_next"] = desc(E.l43_on_low_bar & ~E["seq_at_t+1"])
OUT["all_lows"] = {"n": int(len(E)), "M": round(float(E.M.mean()), 3), "R": round(float(E.R.mean()), 3), "win_%": round(100 * float((E["ret_%"] > 0).mean()), 1)}
json.dump(OUT, open(f"{H}/first_test2.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)); log("done")
