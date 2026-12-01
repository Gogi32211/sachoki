"""EDGE_RS_SPY_FWD_V1 — frozen arm definitions + measuring unit, shared by the nightly snapshot (N6.6), the dry run and read.py.
Base fire = any Edge fire on t (lake atoms EDGE:* ∪ v4:x_edges_any) ∧ C:rs = 1 (sector-RS intact). Arms by C:spy at t (SPY close vs its
EMA200 × 20-d realised vol, n21_atoms): DOWN = C:spy ∈ {2, 3}, UP = C:spy ∈ {0, 1}. All known at the close of t; entry next open (lake R)."""
import os, sys
import numpy as np, pandas as pd
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "backend"))
from analytics import paths
from analytics.engine import Store

ARMS = {"DOWN": (2, 3), "UP": (0, 1)}


def edge_mask(st):
    m = np.zeros(st.N, bool)
    for n in [n for n in st.idx if n.startswith("EDGE:")] + ["v4:x_edges_any"]:
        if n in st.idx:
            m[st.atom_rows(n)] = True
    return m


def fires(st, lo, hi, elig_only=True):
    """{arm: row index} of base fires in [lo, hi] split by the SPY state of that day."""
    E = edge_mask(st); rs = np.asarray(st.dense_arr("C:rs")) == 1; spy = np.asarray(st.dense_arr("C:spy"))
    dlo, dhi = np.searchsorted(st.days, lo), np.searchsorted(st.days, hi, side="right") - 1
    day = np.asarray(st.day); base = E & rs & (day >= dlo) & (day <= dhi)
    if elig_only:
        base &= np.asarray(st.elig)
    return {a: np.flatnonzero(base & np.isin(spy, v)) for a, v in ARMS.items()}


def frame(st, k="h20"):
    """per-row raw R, market-excess M (R − same-day mean over eligible rows with finite R), sym, d, ticker, band, matured index."""
    O = pd.read_parquet(paths.OUTCOMES, columns=[f"R_{k}", "sym", "d", "ticker", "band"])
    r = O[f"R_{k}"].to_numpy(np.float64); day = np.asarray(st.day).astype(np.int64); el = np.asarray(st.elig); nd = len(st.days)
    ok = el & np.isfinite(r); n = np.bincount(day[ok], minlength=nd); s_ = np.bincount(day[ok], r[ok], minlength=nd)
    mu = np.divide(s_, n, out=np.full(nd, np.nan), where=n > 0)
    return {"R": r, "M": r - mu[day], "sym": O.sym.to_numpy(), "d": O.d.astype(str).to_numpy(), "tk": O.ticker.to_numpy(),
            "band": O.band.to_numpy(), "mat": np.asarray(st.Mkind[k])}
