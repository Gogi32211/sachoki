"""E1_BOOK_V1 — descriptive follow-up (user 2026-11-29 'daiwye 2022-26 analizi'): why did the E1 book lag SPY in 2022-26?
Per year 2004-26 (no new sealed claim):
  SPY      SPY calendar-year return
  EW       equal-weight return of every eligible liquid lake stock (daily mean of close/prev-close − 1 over Book21.ok rows, compounded)
  E1_M     E1 per-event market excess: Book-exit return − same-day mean Book-exit return of all eligible bars (the event edge vs the average stock)
  E1_raw / PL_raw  mean Book-exit return of E1 events / of every eligible bar
  books    E1_BOOK_V1 yearly median account returns (E1 overlay / sleeve, placebo overlay) from RESULT.json
Decomposition of the account gap: E1 book − SPY ≈ (EW − SPY) [breadth: average stock vs the cap-weighted index] + (E1 vs average stock)."""
import os, sys, json, glob, gzip, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from analytics import paths
from analytics.engine import Store
from book2 import Book21
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
src = open(os.path.join(ROOT, "research_out", "system_v1", "run.py")).read()
exec(src[src.index("@njit"):src.index("st = Store.get()")].replace("@njit(cache=False)", "from numba import njit\n@njit(cache=False)"))   # sim()
st = Store.get(); days = np.asarray(st.days).astype(str); N = st.N
bk = Book21(first="2004-01-02", last=str(days[-1]), hist=paths.BARS); D = bk.D; tk = bk.tk; c = bk.c; S = 0.0015
px = {}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY": px[os.path.basename(p)[:10]] = r["c"]; break
spy = pd.Series(px).sort_index(); spy = spy[spy.index >= "2003-12-31"]
yr_spy = spy.groupby(spy.index.str[:4]).last().pct_change() * 100
same = np.r_[False, tk[1:] == tk[:-1]]; ret = np.where(same, c / np.r_[np.nan, c[:-1]] - 1, np.nan)
k = bk.ok & np.isfinite(ret) & (np.abs(ret) < 0.8)
ew_d = pd.Series(ret[k]).groupby(D[k]).mean(); ew_y = (1 + ew_d).groupby(ew_d.index.str[:4]).prod() * 100 - 100
el = np.flatnonzero(bk.ok & np.isfinite(bk.atrp) & (np.arange(N) + 1 < bk.ends_of))
R_all, _, _ = sim(bk.o, bk.h, bk.l, bk.c, bk.atrp, el.astype(np.int64), bk.ends_of, S, 1, 0.15, 1, 0, 0)
R = np.full(N, np.nan); R[el] = R_all
dm = pd.Series(R[el]).groupby(D[el]).mean(); M = R - dm.reindex(D).to_numpy()
Cd = pd.read_parquet(os.path.join(ROOT, "research_out", "system_v1", "data", "cands.parquet")); e1 = Cd[Cd.kind == "E1"].row.to_numpy()
e1 = e1[np.isfinite(R[e1])]
Y = lambda x, rows: pd.Series(x[rows]).groupby(D[rows].astype("U4"))
T = pd.DataFrame({"SPY": yr_spy.round(1), "EW": ew_y.round(1), "EW−SPY": (ew_y - yr_spy).round(1),
                  "E1_M": Y(M, e1).mean().round(2), "E1_M_med": Y(M, e1).median().round(2), "E1_n": Y(M, e1).size(),
                  "E1_raw": Y(R, e1).mean().round(2), "ALL_raw": pd.Series(R[el]).groupby(D[el].astype("U4")).mean().round(2)})
B = json.load(open(f"{H}/RESULT.json"))["arms"]
for a in ("E1_OVERLAY", "E1_SLEEVE", "PLACEBO_OVERLAY"):
    T[a] = pd.Series(B[a]["yearly_med"]).astype(float).round(1)
T = T.loc[[y for y in T.index if "2004" <= y <= "2026"]]
T["OVL−SPY"] = (T.E1_OVERLAY - T.SPY).round(1)
print(T.to_string())
def per(lo, hi):
    x = T.loc[lo:hi]; return {c_: round(float(x[c_].mean()), 2) for c_ in ("SPY", "EW", "EW−SPY", "E1_M", "E1_OVERLAY", "PLACEBO_OVERLAY", "OVL−SPY")}
summ = {"2004-12": per("2004", "2012"), "2013-21": per("2013", "2021"), "2022-26": per("2022", "2026")}
for k_, v in summ.items(): print(k_, v)
T.to_csv(f"{H}/why_2022.csv"); json.dump(summ, open(f"{H}/why_2022.json", "w"), indent=1)
log("end")
