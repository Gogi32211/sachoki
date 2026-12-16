"""DELTA_SIG_V1 features — NO outcomes. The app's candle-delta signals (backend/delta_engine.compute_delta, Pine 260403 Delta V2,
default parameters, exactly as main.py / turbo_engine use them) recomputed per Book21 chain on the stitched 1D frame
(split-adjusted OHLCV). All inputs end at the close of t (rolling / shift(+k) only). Warm-up: the first 20 bars of a chain are blank.
Rows kept: liquid-500 EVAL rows (up_combo_mine_v1/data/rows.parquet: row, sym, d).
Signals (d_ = app name): strong_bull, absorb_bull, div_bull, cd_bull, surge_bull, blast_bull, vd_div_bull, spring, absorb_bear, upthrust.
r60 = c / c 60 bars earlier − 1 within the chain. Descriptive join: real 1m delta share + residual z (resid_delta_v1/data/l500_daily.parquet).
-> data/rows.parquet, data/meta.json"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from delta_engine import compute_delta  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SIGS = ["strong_bull", "absorb_bull", "div_bull", "cd_bull", "surge_bull", "blast_bull", "vd_div_bull", "spring", "absorb_bear", "upthrust"]
WARM = 20
bk = Book21(first="2004-01-02", last="2026-12-31")
tk = np.asarray(bk.tk).astype(str); n = bk.n
F = pd.DataFrame({"open": bk.o, "high": bk.h, "low": bk.l, "close": bk.c, "volume": bk.B["volume"].to_numpy(float)})
tid = pd.factorize(tk, sort=False)[0]
starts = np.r_[0, np.flatnonzero(np.diff(tid) != 0) + 1]; ends = np.r_[starts[1:], n]
OUT = {s: np.zeros(n, bool) for s in SIGS}; pos = np.zeros(n, np.int64); r60 = np.full(n, np.nan)
for a, e in zip(starts, ends):
    pos[a:e] = np.arange(e - a)
    if e - a <= WARM: continue
    sig = compute_delta(F.iloc[a:e])
    for s in SIGS: OUT[s][a:e] = sig[s].to_numpy(bool)
    cc = bk.c[a:e]; r60[a + 60:e] = cc[60:] / cc[:-60] - 1
assert len(starts) == len(np.unique(tk)), "chains not contiguous in the frame"
log("delta computed on", len(starts), "chains")
E = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row", "sym", "d"])
row = E.row.to_numpy(np.int64)
assert (bk.D.astype(str)[row] == E.d.astype(str).to_numpy()).all(), "row/date misaligned"
assert (np.asarray(bk.B["sym"]).astype(str)[row] == E.sym.to_numpy()).all(), "row/sym misaligned"
E = E[pos[row] >= WARM].reset_index(drop=True); row = E.row.to_numpy(np.int64)
for s in SIGS: E[s] = OUT[s][row]
E["r60"] = r60[row]; E["d"] = E.d.astype(str)
L = pd.read_parquet(f"{RO}/resid_delta_v1/data/l500_daily.parquet", columns=["sym", "d", "dpct", "resid_z"]); L["d"] = L.d.dt.strftime("%Y-%m-%d")
E = E.merge(L, on=["sym", "d"], how="left")
E.to_parquet(f"{H}/data/rows.parquet", index=False)
y = E.d.str[:4]
meta = {"rows": len(E), "dup_row": int(E.row.duplicated().sum()), "syms": int(E.sym.nunique()), "d_min": E.d.min(), "d_max": E.d.max(),
        "fire_rate_%": {s: round(float(E[s].mean() * 100), 3) for s in SIGS}, "n": {s: int(E[s].sum()) for s in SIGS},
        "absorb_bull_by_year": E[E.absorb_bull].groupby(y).size().to_dict(), "spring_by_year": E[E.spring].groupby(y).size().to_dict(),
        "dpct_match_%": round(float(E.dpct.notna().mean() * 100), 2)}
json.dump(meta, open(f"{H}/data/meta.json", "w"), indent=1); log(json.dumps(meta))
