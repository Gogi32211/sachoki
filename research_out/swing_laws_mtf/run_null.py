"""SWING_LAWS_MTF — RANDOM-WALK NULL on 1D: every ticker's daily bars are re-ordered at random (seed 20261124). Each bar keeps its own
shape relative to the previous close (open / high / low / close ÷ previous close) and its volume; the ORDER is destroyed (no trends,
no volatility clustering, no mean reversion), the drift and the return distribution stay. Same liquid flags and years by position.
A law that also appears here is geometry of randomness, not a market property.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/swing_laws_mtf/run_null.py"""
import json
import os
import sys
import time

import numpy as np
import pandas as pd
from numba import njit

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_)
sys.path.insert(0, H_); sys.path.insert(0, f"{RO}/ll_count_turn_v1")
import run as LLC  # noqa: E402
import analyze as AN  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


@njit(cache=False)
def shuffle_series(o, h, l, c, v, starts, ends, seed):
    np.random.seed(seed)
    O = o.copy(); Hh = h.copy(); L = l.copy(); C = c.copy(); V = v.copy()
    for si in range(len(starts)):
        s = starts[si]; e = ends[si]
        if e - s < 3:
            continue
        m = e - s - 1
        ro = np.empty(m); rh = np.empty(m); rl = np.empty(m); rc = np.empty(m); rv = np.empty(m)
        for j in range(m):
            pc = c[s + j]
            if pc > 0 and c[s + j + 1] > 0:
                ro[j] = o[s + j + 1] / pc; rh[j] = h[s + j + 1] / pc; rl[j] = l[s + j + 1] / pc; rc[j] = c[s + j + 1] / pc
            else:
                ro[j] = 1.0; rh[j] = 1.0; rl[j] = 1.0; rc[j] = 1.0
            rv[j] = v[s + j + 1]
        perm = np.random.permutation(m)
        prev = c[s] if c[s] > 0 else 1.0
        for j in range(m):
            k = perm[j]; t = s + j + 1
            O[t] = prev * ro[k]; Hh[t] = prev * rh[k]; L[t] = prev * rl[k]; C[t] = prev * rc[k]; V[t] = rv[k]
            prev = C[t]
    return O, Hh, L, C, V


def main():
    bk = LLC.Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; D = bk.D; vol = bk.B.volume.to_numpy(float)
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy()
    liq = bk.ok & (rk <= 500)
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], len(tk)].astype(np.int64)
    O, Hh, L, C, V = shuffle_series(bk.o.astype(float), bk.h.astype(float), bk.l.astype(float), bk.c.astype(float), vol, starts, ends, 20261124)
    ok = np.isfinite(C) & (C > 0)
    log("shuffled", len(C), "bars, finite", int(ok.sum()))
    A = {"o": O, "h": Hh, "l": L, "c": C, "v": V, "year": pd.Series(D).str[:4].astype(np.int16).to_numpy(), "liquid": liq & ok,
         "starts": starts, "ends": ends, "series_ticker": tk[starts]}
    R = AN.analyze("1D-NULL", A)
    json.dump(R, open(f"{H_}/laws_1D_NULL.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("done")


if __name__ == "__main__":
    main()
