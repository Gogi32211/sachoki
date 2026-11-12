"""RSI_COIL_RETEST_V1 — features (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/rsi_coil_retest_v1/features.py

RSI14 = the stitched frame's rsi_14 (Wilder), per chain, causal (known at the close of t).
Definition v2 (2026-11-12, BEFORE the seal: v1 'retest holds 45-52' caught neither of the user's examples, COKE 2025-09/10 and
AMD 2026-03/04; no outcome was looked at). For every bar t with RSI[t] > 50 and RSI[t−1] <= 50 (a reclaim of 50), window W = t−N .. t−1:
  coil(t)      = all RSI in W within [lo, hi]
  pushpull(t)  = some bar p in W with RSI >= push, and a LATER bar q in W (p < q) with RSI < 50   (first push, then the retest down)
  kind:  signal     = coil AND pushpull           (the user's pattern; entry next open)
         plain      = coil AND NOT pushpull       (a 50-reclaim inside the coil without the push-and-retest)       → H2 base
         nocoil_pp  = NOT coil AND pushpull       (push-and-retest reclaim, but RSI left [lo, hi] in W)          → H3 base
         other      = neither
Variants: main (lo 35, hi 70, N 20, push 55) · hi65 · lo30 · lo40 · n15 · n30 · push60 (plateau, descriptive)."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, numba  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
VARIANTS = {"main": (35.0, 70.0, 20, 55.0), "hi65": (35.0, 65.0, 20, 55.0), "lo30": (30.0, 70.0, 20, 55.0), "lo40": (40.0, 70.0, 20, 55.0),
            "n15": (35.0, 70.0, 15, 55.0), "n30": (35.0, 70.0, 30, 55.0), "push60": (35.0, 70.0, 20, 60.0)}


@numba.njit(cache=True)
def kernel(rsi, starts, ends, lo, hi, N, push):
    n = len(rsi); cap = n // 4
    e_row = np.empty(cap, np.int64); e_kind = np.empty(cap, np.int8); ne = 0
    for s in range(len(starts)):
        a, b = starts[s], ends[s]
        for t in range(a + N + 1, b):
            x = rsi[t]; x1 = rsi[t - 1]
            if np.isnan(x) or np.isnan(x1) or not (x > 50.0 and x1 <= 50.0):
                continue
            inb = True; bad = False; seen_push = False; pp = False
            for j in range(t - N, t):
                v = rsi[j]
                if np.isnan(v):
                    bad = True; break
                if v < lo or v > hi:
                    inb = False
                if v >= push:
                    seen_push = True
                elif seen_push and v < 50.0:
                    pp = True
            if bad:
                continue
            e_row[ne] = t; e_kind[ne] = (1 if pp else 2) if inb else (3 if pp else 0); ne += 1
    return e_row[:ne], e_kind[:ne]


bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
rsi = bk.B["rsi_14"].to_numpy(np.float64)
log("frame", n, "rsi non-null", round(float(np.isfinite(rsi).mean()), 4))
out = []
KIND = np.array(["other", "signal", "plain", "nocoil_pp"])
for v, (lo, hi, N, push) in VARIANTS.items():
    er, ek = kernel(rsi, starts, ends, lo, hi, N, push)
    out.append(pd.DataFrame({"ticker": tk[er], "d": bk.D[er], "kind": KIND[ek], "variant": v, "ok": bk.ok[er], "sym": bk.B["sym"].to_numpy()[er]}))
    o = out[-1][out[-1].ok]
    log(v, o.groupby("kind").size().to_dict())
E = pd.concat(out, ignore_index=True); E.to_parquet(f"{H}/data/events.parquet", index=False)
# definition check on the user's two charts (no outcomes)
for sym, a, b in (("COKE", "2025-08-15", "2025-10-31"), ("AMD", "2026-03-01", "2026-04-30")):
    m = (E.sym == sym) & (E.d >= a) & (E.d <= b) & (E.variant == "main")
    print(f"--- {sym} {a}..{b}", flush=True); print(E[m][["d", "kind"]].to_string(index=False), flush=True)
    rr = np.flatnonzero((bk.B["sym"].to_numpy() == sym) & (bk.D >= a) & (bk.D <= b))
    print("RSI:", " ".join(f"{bk.D[i][5:]}:{rsi[i]:.0f}" for i in rr), flush=True)
log("done")
