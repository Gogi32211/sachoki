"""LOW_RS_AGE_V1 — FIRST TEST (user-approved plan 2026-12-13 "ki, daiwye"). Historical data is ALREADY SEEN (IGNITION_MAP_V1 screened all
liquid rows 2004-26), so this is descriptive; it decides only whether a forward is worth sealing.
Question: on a confirmed low (IGNITION_MAP_V1 events: 11-bar closing low + 3 closes not lower, decision day D = t+3, entry next open),
does RS held 21-60 days add anything BEYOND the known RS_AGE effect (RS_AGE_V1, live in Brain gates)?
STOP rule (pre-stated in the plan): interaction = M(low ∧ RS 21-60) − M(no-low ∧ RS 21-60), same date × ATR quintile × price band,
pooled 2004-21, < +0.19 → STOP (it is RS_AGE re-found). M = Book exit market excess (Book21 M2) at the decision row.
Also descriptive (H1 / H2 of the plan): low ∧ RS 21-60 vs low ∧ (fresh 1-20 or broken), in M and in stop-trade R.
RS age = consecutive lake days with C:rs == 1 (as in RS_AGE_V1), read at the decision row.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/low_rs_age_v1/first_test.py"""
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
tk = bk.tk; D = bk.D; ends = bk.ends_of; idx = np.arange(n)
dcode, days = pd.factorize(pd.Series(D), sort=True); days = pd.Series(days).astype(str); year = days.str[:4].astype(int).to_numpy()[dcode]
atrq = np.searchsorted(bk.qs, bk.atrp); band = bk.band
log("frame", n)

# RS age in lake space
LT = pq.read_table(paths.BARS, columns=["ticker", "d"]).to_pandas()
ltk = LT.ticker.astype("category"); code = ltk.cat.codes.to_numpy(); cats = ltk.cat.categories
st_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; en_ = np.r_[st_[1:], len(code)]
rngmap = {cats[code[a]]: (int(a), int(b_)) for a, b_ in zip(st_, en_)}; ld = LT.d.astype(str).to_numpy(); NL = len(LT)
rs = np.load(f"{LA}/dense/C:rs.npy", mmap_mode="r"); rs = np.asarray(rs[:NL]).astype(np.int8)
is1 = rs == 1; li = np.arange(NL); tstart = np.zeros(NL, bool); tstart[st_] = True
r_ = np.where(~is1, li, np.where(tstart, li - 1, -1)); last = np.maximum.accumulate(r_)
age_l = np.where(is1, li - last, 0).astype(np.int32); age_l[rs < 0] = -1
del LT, r_, last
log("lake rows", NL, "RS-intact share", round(float(is1.mean()), 3))

# Book21 row → lake row
b2l = np.full(n, -1, np.int64)
Ds = D.astype(str)
for s, e in zip(bk.starts, np.r_[bk.starts[1:], n]):
    t = tk[s]
    if t not in rngmap:
        continue
    a, b_ = rngmap[t]; pos = a + np.searchsorted(ld[a:b_], Ds[s:e])
    okp = (pos < b_); okp[okp] = ld[pos[okp]] == Ds[s:e][okp]
    b2l[s:e] = np.where(okp, pos, -1)
age = np.where(b2l >= 0, age_l[np.maximum(b2l, 0)], -1)
log("book→lake match", round(float((b2l >= 0)[bk.ok].mean()), 4))

# events (IGNITION_MAP_V1)
E = pd.read_parquet(f"{RO}/ignition_map_v1/data/events.parquet")
Dr = E.row_t.to_numpy() + 3
E["age"] = age[Dr]; E["M"] = np.where(bk.ok[Dr], M2[Dr], np.nan); E["A2"] = np.where(bk.ok[Dr], A2[Dr], np.nan)
E["cell"] = dcode[Dr].astype(np.int64) * 15 + atrq[Dr] * 3 + band[Dr]
E["yr"] = year[Dr]
E["grp"] = np.select([(E.age >= 21) & (E.age <= 60), (E.age >= 1) & (E.age <= 20), E.age == 0, E.age > 60], ["RS21-60", "fresh1-20", "broken", "RS>60"], "unknown")
log("events by RS group", E.grp.value_counts().to_dict())

# no-low RS 21-60 rows: ok rows, age 21-60, not within ±10 bars of an event decision row of the same chain
near = np.zeros(n + 1, np.int32); sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
np.add.at(near, np.maximum(Dr - 10, sof[Dr]), 1); np.add.at(near, np.minimum(Dr + 11, ends[Dr]), -1)
near = np.cumsum(near)[:n] > 0
nl = bk.ok & np.isfinite(M2) & (age >= 21) & (age <= 60) & ~near
cell_all = dcode.astype(np.int64) * 15 + atrq * 3 + band
NLdf = pd.DataFrame({"cell": cell_all[nl], "M": M2[nl], "A2": A2[nl], "yr": year[nl]})
cm = NLdf.groupby("cell").M.mean(); ca = NLdf.groupby("cell").A2.mean(); cn = NLdf.groupby("cell").size()
log("no-low RS21-60 rows", int(nl.sum()))

def interaction(sub, lab):
    x = sub[np.isfinite(sub.M)].copy()
    x["ctrl_M"] = x.cell.map(cm); x["ctrl_A2"] = x.cell.map(ca); x["ctrl_n"] = x.cell.map(cn)
    x = x[x.ctrl_n >= 3]
    d = x.M - x.ctrl_M; da = x.A2 - x.ctrl_A2
    dayid = x.cell.to_numpy() // 15
    sums = pd.Series(d.to_numpy()).groupby(dayid).sum().to_numpy(); cnts = pd.Series(d.to_numpy()).groupby(dayid).size().to_numpy()
    days_ = pd.Series(sums / cnts)
    rng = np.random.default_rng(20261213); bs = []
    for _ in range(2000):                                               # day-cluster bootstrap of the EVENT-weighted mean (fixed 2026-12-13)
        k = rng.integers(0, len(sums), len(sums)); bs.append(sums[k].sum() / cnts[k].sum())
    return {"label": lab, "n": int(len(x)), "days": int(len(days_)), "M_low": round(float(x.M.mean()), 3), "M_nolow_same_cells": round(float(x.ctrl_M.mean()), 3),
            "interaction_M": round(float(d.mean()), 3), "day_bootstrap_95%": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)],
            "interaction_A2": round(float(da.mean()), 3), "interaction_M_equal_per_day": round(float(days_.mean()), 3),
            "by_era": {e_: round(float(d[(x.yr >= a) & (x.yr <= b_)].mean()), 3) for e_, (a, b_) in {"2004-12": (2004, 2012), "2013-21": (2013, 2021), "2022-26": (2022, 2026)}.items()},
            "years_positive_2004_21": f"{int((d.groupby(x.yr).mean().loc[2004:2021] > 0).sum())}/18"}

OUT = {}
L = E[E.grp == "RS21-60"]
OUT["FIRST_TEST_pooled_2004_21"] = interaction(L[L.yr <= 2021], "low ∧ RS21-60 minus no-low RS21-60, 2004-21 (decides the STOP)")
OUT["first_test_2022_26"] = interaction(L[L.yr >= 2022], "same, 2022-26")
OUT["STOP"] = bool(OUT["FIRST_TEST_pooled_2004_21"]["interaction_M"] < 0.19)
# H1 / H2 descriptive: within lows, RS21-60 vs fresh/broken, same cells
def within_lows(col):
    x = E[np.isfinite(E[col]) & E.grp.isin(["RS21-60", "fresh1-20", "broken"])].copy()
    x["is_rs"] = x.grp == "RS21-60"
    g = x.groupby(["cell", "is_rs"])[col].mean().unstack()
    g = g.dropna()
    w = x[x.is_rs].groupby("cell").size().reindex(g.index)
    d = (g[True] - g[False])
    out = {"diff": round(float(np.average(d, weights=w)), 3), "cells": int(len(g))}
    yr_ = (g.index.to_numpy() // 15)
    for e_, (a, b_) in {"2004-12": (2004, 2012), "2013-21": (2013, 2021), "2022-26": (2022, 2026)}.items():
        m = (year_of_day := days.str[:4].astype(int).to_numpy()[yr_]) >= a
        m &= year_of_day <= b_
        out[e_] = round(float(np.average(d[m], weights=w[m])), 3) if m.any() else None
    return out
OUT["H1_desc_M_RS21-60_vs_fresh_or_broken_within_lows"] = within_lows("M")
OUT["H2_desc_R_RS21-60_vs_fresh_or_broken_within_lows"] = within_lows("R")
OUT["group_means"] = {g_: {"n": int((E.grp == g_).sum()), "M": round(float(E.M[E.grp == g_].mean()), 3), "R": round(float(E.R[E.grp == g_].mean()), 3),
                          "win_%": round(100 * float((E["ret_%"][E.grp == g_] > 0).mean()), 1)} for g_ in ["RS21-60", "fresh1-20", "broken", "RS>60", "unknown"]}
# forward power inputs: events per year with RS21-60, per-event M sd
OUT["power_inputs"] = {"events_RS21-60_per_year": round(float(len(L) / 23), 0), "sd_M_event": round(float(L.M.std()), 2),
                       "decision_days_per_year": round(float(L.cell.floordiv(15).nunique() / 23), 0)}
json.dump(OUT, open(f"{H}/first_test.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)); log("done")
