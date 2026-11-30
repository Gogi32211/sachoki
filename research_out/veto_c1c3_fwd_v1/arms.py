"""VETO_C1C3_FWD_V1 — the frozen arm definitions + measuring unit, shared by snap (nightly), power (pre-seal) and read.py.
M = R_book60 − same-day mean of R_book60 over all eligible lake bars with a finite R (Protocol v3 market-excess); R_book60 = the
lake's raw Book exit (Book21 A2-identical frame, next-open entry). Fires are lake rows (eligible, bar-close marks) of the terms below."""
import os, sys
import numpy as np, pandas as pd
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "backend"))
from analytics import paths
from analytics.engine import Store, rows_for

ARMS = {
    "C1": [{"atom": "T|v2|BUY"}, {"atom": "wyc_phase:MARKUP", "not": True}, {"atom": "v4:_ph_s3d", "not": True}],
    "C3": [{"atom": "v4:_lt_ema200"}, {"atom": "P:rsi", "in": [3, 4]}],
}
OVERLAP = {"S2D_gate_atom": [{"atom": "PHYS:S2D"}]}      # descriptive overlap only (the live gate_s2d_rally is a Brain gate, approximated by PHYS:S2D)


def fires(st, terms, lo, hi):
    return rows_for(st, terms, lo, hi)


def outcome_M(st, k="book60"):
    """raw R and market-excess M arrays over all lake rows + matured-day index."""
    O = pd.read_parquet(paths.OUTCOMES, columns=[f"R_{k}", "sym", "d", "ticker", "band", f"A_{k}"])
    r = O[f"R_{k}"].to_numpy(np.float64); day = np.asarray(st.day).astype(np.int64); el = np.asarray(st.elig); nd = len(st.days)
    ok = el & np.isfinite(r); n = np.bincount(day[ok], minlength=nd); s_ = np.bincount(day[ok], r[ok], minlength=nd)
    mu = np.divide(s_, n, out=np.full(nd, np.nan), where=n > 0)
    return r, r - mu[day], O.sym.to_numpy(), O.d.astype(str).to_numpy(), np.asarray(st.Mkind[k])


def frame(st, k="h20"):
    """per-row arrays for the read: raw R, market-excess M, A2 (descriptive), sym, d, ticker, band, matured-day index."""
    O = pd.read_parquet(paths.OUTCOMES, columns=[f"R_{k}", f"A_{k}", "sym", "d", "ticker", "band"])
    r = O[f"R_{k}"].to_numpy(np.float64); day = np.asarray(st.day).astype(np.int64); el = np.asarray(st.elig); nd = len(st.days)
    ok = el & np.isfinite(r); n = np.bincount(day[ok], minlength=nd); s_ = np.bincount(day[ok], r[ok], minlength=nd)
    mu = np.divide(s_, n, out=np.full(nd, np.nan), where=n > 0)
    return {"R": r, "M": r - mu[day], "A2": O[f"A_{k}"].to_numpy(np.float64), "sym": O.sym.to_numpy(), "d": O.d.astype(str).to_numpy(),
            "tk": O.ticker.to_numpy(), "band": O.band.to_numpy(), "mat": np.asarray(st.Mkind[k])}
