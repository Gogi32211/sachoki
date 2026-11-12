"""RSI_FLAT_DIV_V1 — features (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/rsi_flat_div_v1/features.py

Per chain, causal (window = the N bars ending at t, all inside the chain; RSI = the frame's rsi_14, Wilder 14):
  pchg   = exp(slope(log close) · (N−1)) − 1      (OLS slope over the window → the fitted total price change)
  rng    = max high / min low − 1 over the window
  rrise  = slope(RSI) · (N−1)                     (fitted RSI change over the window, points)
  flat   = |pchg| <= P and rng <= 30 %
  states:  DIV   = flat and rrise >= R and RSI[t] > 50          (the user's pattern)
           NORSI = flat and rrise <= 0                           (H2 base: flat base, RSI flat or falling)
           BELOW = flat and rrise >= R and RSI[t] <= 50          (H3 base: RSI rose but only back toward 50 — mechanical drift)
  event = the FIRST bar of a state (state on t, not on t−1); entry next open.
Variants: main (N 40, R 12, P 5 %) · n30 · n60 · r8 · r16 · p3 · p8 (plateau, descriptive)."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
VARIANTS = {"main": (40, 12.0, 0.05), "n30": (30, 12.0, 0.05), "n60": (60, 12.0, 0.05), "r8": (40, 8.0, 0.05), "r16": (40, 16.0, 0.05),
            "p3": (40, 12.0, 0.03), "p8": (40, 12.0, 0.08)}
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; tk = bk.tk; D = bk.D
st0 = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; pos = np.arange(n) - np.repeat(st0, np.diff(np.r_[st0, n]))
c = bk.c.astype(float); h = bk.h.astype(float); l = bk.l.astype(float); rsi = bk.B["rsi_14"].to_numpy(float)
lc = np.log(np.maximum(c, 1e-9)); idx = np.arange(n, dtype=float)


def slope(y, N):
    y0 = np.where(np.isfinite(y), y, 0.0); bad = (~np.isfinite(y)).astype(float)
    cs = np.r_[0, np.cumsum(y0)]; ci = np.r_[0, np.cumsum(idx * y0)]; cb = np.r_[0, np.cumsum(bad)]
    t = np.arange(n); a = np.maximum(t - N + 1, 0)
    sy = cs[t + 1] - cs[a]; siy = ci[t + 1] - ci[a]; sxy = siy - a * sy            # x = i − a
    sx = N * (N - 1) / 2; sxx = (N - 1) * N * (2 * N - 1) / 6
    b = (N * sxy - sx * sy) / (N * sxx - sx * sx)
    b[(pos < N - 1) | ((cb[t + 1] - cb[a]) > 0)] = np.nan
    return b


out = []
for v, (N, R, P) in VARIANTS.items():
    pchg = np.exp(slope(lc, N) * (N - 1)) - 1; rrise = slope(rsi, N) * (N - 1)
    rng = pd.Series(h).rolling(N).max().to_numpy() / pd.Series(l).rolling(N).min().to_numpy() - 1; rng[pos < N - 1] = np.nan
    ok = np.isfinite(pchg) & np.isfinite(rrise) & np.isfinite(rng) & np.isfinite(rsi) & (pos >= 60)
    flat = ok & (np.abs(pchg) <= P) & (rng <= 0.30)
    S = {"DIV": flat & (rrise >= R) & (rsi > 50), "NORSI": flat & (rrise <= 0), "BELOW": flat & (rrise >= R) & (rsi <= 50)}
    for k, s in S.items():
        prev = np.r_[False, s[:-1]]; prev[pos == 0] = False
        ev = np.flatnonzero(s & ~prev)
        out.append(pd.DataFrame({"ticker": tk[ev], "d": D[ev], "kind": k, "variant": v, "ok": bk.ok[ev], "sym": bk.B["sym"].to_numpy()[ev],
                                 "pchg": np.round(pchg[ev] * 100, 2), "rrise": np.round(rrise[ev], 1), "rsi": np.round(rsi[ev], 1), "rng": np.round(rng[ev] * 100, 1)}))
    o = pd.concat(out[-3:]); o = o[o.ok]; log(v, o.groupby("kind").size().to_dict())
    if v == "main":
        m = (bk.B["sym"].to_numpy() == "AMD") & (D >= "2026-01-20") & (D <= "2026-04-30")
        print("AMD check (main): d  pchg%  rng%  rrise  rsi  state", flush=True)
        for i in np.flatnonzero(m):
            stt = "DIV" if S["DIV"][i] else "NORSI" if S["NORSI"][i] else "BELOW" if S["BELOW"][i] else ""
            print(f"  {D[i]} {pchg[i] * 100:+6.1f} {rng[i] * 100:5.1f} {rrise[i]:+6.1f} {rsi[i]:5.1f} {stt}", flush=True)
E = pd.concat(out, ignore_index=True); E.to_parquet(f"{H}/data/events.parquet", index=False)
log("done")
