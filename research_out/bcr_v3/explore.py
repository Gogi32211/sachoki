"""BCR v3 on 20 years (descriptive, user: 'es kodi gamianalize'). Book.adj (hbook) at the event bar, halves 2004-12 / 2013-21,
years, bands; controls: the same release WITHOUT an active compression setup; holdout 2021-26 (production, survivorship-biased)."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, H); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1")); sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from port import bcr
from hbook import HBook
from common import Book
from studio.db import UNIVERSE_PRIORITY_SQL as U
COLS = ["bcz_start", "bcr", "out", "brk", "eng", "score", "body_out", "brk_raw", "bcz_raw", "bull", "sc_noncomp", "comp_any"]
Q = "SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, coalesce(t_sig,'') t, coalesce(z_sig,'') z FROM bars"


def run(X):
    tk = X.ticker.to_numpy(); st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en = np.r_[st[1:], len(X)]
    M = bcr(*(X[k].to_numpy(float) for k in "ohlc"), st.astype(np.int64), en.astype(np.int64))
    F = pd.DataFrame(M, columns=COLS); F["tz"] = np.where(X.t.to_numpy() != "", X.t.to_numpy(), X.z.to_numpy())
    return F


def summarise(F, x, d, band=None, tag=""):
    y = d.astype("U4"); half = np.where(d <= "2012-12-31", "A", "B"); ok = np.isfinite(x); R = {}
    act = (F.bcz_raw.to_numpy() > 0)
    ev = {"BCR all": F.bcr > 0, "BCR-OUT": F.out > 0, "BCR-BRK": F.brk > 0, "BCR-ENG": F.eng > 0, "BCZ start (buy the compression)": F.bcz_start > 0,
          "BODY OUT anywhere": F.body_out > 0, "BODY OUT, bull ctx, no BCZ in last 6 bars": (F.body_out > 0) & (F.bull > 0) & ~pd.Series(act).rolling(7, min_periods=1).max().astype(bool).to_numpy(),
          "BRK raw, bull ctx, no BCZ in last 6 bars": (F.brk_raw > 0) & (F.bull > 0) & ~pd.Series(act).rolling(7, min_periods=1).max().astype(bool).to_numpy(),
          "BCR, BCZ reached WITHOUT any compression item": (F.bcr > 0) & (F.score.notna()) & False}
    for nm, m in ev.items():
        m = np.asarray(m, bool) & ok
        if m.sum() == 0: continue
        r = {"n": int(m.sum()), "mean": round(float(x[m].mean()), 3)}
        for hv in ("A", "B"):
            mm = m & (half == hv)
            if mm.any(): r[hv] = round(float(x[mm].mean()), 3)
        if d.min() < "2013":
            yy = pd.Series(x[m]).groupby(y[m]).mean(); r["years_pos"] = f"{int((yy > 0).sum())}/{len(yy)}"
        R[nm] = r
    m = (F.bcr.to_numpy() > 0) & ok; sc = F.score.to_numpy()
    R["BCR by setup score"] = {f"{lo}-{hi}": round(float(x[m & (sc >= lo) & (sc <= hi)].mean()), 3) for lo, hi in ((55, 65), (70, 80), (85, 100)) if (m & (sc >= lo) & (sc <= hi)).sum() >= 30}
    R["BCR TZ codes"] = pd.Series(F.tz.to_numpy()[m]).value_counts(normalize=True).head(8).round(3).to_dict()
    if band is not None:
        R["BCR bands"] = {lab: round(float(x[m & (band == b)].mean()), 3) for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+")) if (m & (band == b)).sum() >= 30}
    print(f"\n=== {tag}"); [print(f"  {k:48s} {v}") for k, v in R.items()]
    return R


X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute(
    f"{Q} WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date").fetchdf()
F = run(X)
Bk = HBook(seed=20261121, first="2004-01-02", last="2021-09-30"); el = np.flatnonzero(Bk.ok); A = np.full(Bk.n, np.nan); A[el] = Bk.adj(el)
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D])); hi = pos.reindex(pd.MultiIndex.from_arrays([X.ticker, X.d])).to_numpy(); okh = np.isfinite(hi)
ii = np.where(okh, hi, 0).astype(np.int64); x = np.where(okh, A[ii], np.nan); band = np.where(okh, Bk.band[ii], -1)
R = {"hist": summarise(F, x, X.d.to_numpy(), band, "HIST 2004-2021")}; del Bk, A, X, F
P = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute(
    f"{Q} WHERE universe <> 'index' AND date >= DATE '2021-06-01' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date").fetchdf()
BkP = Book(seed=20261121); assert len(P) == BkP.n; elP = np.flatnonzero(BkP.ok); AP = np.full(BkP.n, np.nan); AP[elP] = BkP.adj(elP)
FP = run(P); dP = P.d.to_numpy(); AP[(dP < "2021-10-04") | (dP > "2026-07-20")] = np.nan
R["holdout"] = summarise(FP, AP, dP, BkP.band, "HOLDOUT 2021-26 (survivorship-biased)")
json.dump(R, open(f"{H}/explore.json", "w"), indent=1, default=str)
