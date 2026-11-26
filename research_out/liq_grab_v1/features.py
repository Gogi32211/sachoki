"""LIQ_GRAB_V1 — features (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/liq_grab_v1/features.py

On the Book21 rename-stitched 1D frame, per chain, causal (everything known at the close of bar i):
  window W_i   = bars i-27 .. i-3 (25 bars; the last two bars before i are excluded so the level is "established")
  S_i          = min low over W_i (the support)
  touches_i    = number of bars j in W_i with low[j] <= S_i * 1.01 (the low bar itself counts) — key level if >= 2
  atr          = ATR14 of bar i-1 (atrp * close of i-1), so bar i's own range does not set its own threshold
  fresh        = low[i-2] > S and low[i-1] > S + 0.25*atr  (level not pierced in the last two bars; price approaches from above)
  depth        = (S - low[i]) / atr  (> 0 = pierced)
Event kinds on a fresh bar with close[i] > S (reclaim) unless noted:
  grab         0 < depth <= 0.5                       (a shallow stop-run below the level, closed back above)
  grab_mid     0.5 < depth <= 1.0                     (descriptive)
  grab_deep    depth > 1.0                            (descriptive)
  touch        -0.25 <= depth <= 0  i.e. S <= low <= S + 0.25*atr  (reached the level, did not pierce)
  breakdown    depth > 0 and close <= S               (descriptive; pierced and did not reclaim)
Each event carries `key` (touches >= 2) and `touches`.
Spring / D+L1 overlap: research_out/edge_hist_v1/fires.parquet (20-year production edge masks, same-day match on ticker).
Output data/events.parquet (ticker, d, kind, key, touches, depth, ok, spring, dl1)."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, numba  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
GRAB, MID, DEEP, TOUCH, BRKD = 0, 1, 2, 3, 4


@numba.njit(cache=True)
def kernel(l, c, atr, starts, ends):
    n = len(l)
    er = np.empty(n // 3, np.int64); ek = np.empty(n // 3, np.int8); et = np.empty(n // 3, np.int16); ed = np.empty(n // 3, np.float32)
    ne = 0
    for s in range(len(starts)):
        a, b = starts[s], ends[s]
        for i in range(a + 28, b):
            A = atr[i - 1]
            if not (np.isfinite(A) and A > 0):
                continue
            S = 1e300
            for j in range(i - 27, i - 2):
                if l[j] < S:
                    S = l[j]
            if not np.isfinite(S) or S <= 0:
                continue
            if not (l[i - 2] > S and l[i - 1] > S + 0.25 * A):
                continue
            t = 0
            for j in range(i - 27, i - 2):
                if l[j] <= S * 1.01:
                    t += 1
            dep = (S - l[i]) / A
            k = -1
            if dep > 0 and c[i] <= S:
                k = BRKD
            elif c[i] > S:
                if dep > 1.0:
                    k = DEEP
                elif dep > 0.5:
                    k = MID
                elif dep > 0:
                    k = GRAB
                elif dep >= -0.25:
                    k = TOUCH
            if k >= 0:
                er[ne] = i; ek[ne] = k; et[ne] = t; ed[ne] = dep; ne += 1
    return er[:ne], ek[:ne], et[:ne], ed[:ne]


bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
assert (bk.D[1:][tk[1:] == tk[:-1]] > bk.D[:-1][tk[1:] == tk[:-1]]).all(), "frame not sorted by (chain, date)"
atr = (bk.atrp * bk.c).astype(np.float64)
log("frame", n, "chains", len(starts), "last date", bk.D.max())
er, ek, et, ed = kernel(bk.l.astype(np.float64), bk.c.astype(np.float64), atr, starts, ends)
KIND = np.array(["grab", "grab_mid", "grab_deep", "touch", "breakdown"])
E = pd.DataFrame({"ticker": tk[er], "sym": bk.B["sym"].to_numpy()[er], "d": bk.D[er], "kind": KIND[ek], "touches": et, "key": et >= 2,
                  "depth": ed, "ok": bk.ok[er]})
F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet")
for nm, st in (("spring", ["Spring"]), ("dl1", ["D+L1"])):
    f = F[F.setup.isin(st)]; key = set(zip(f.ticker, f.d.astype(str).str[:10]))
    E[nm] = [(a, d) in key or (b_, d) in key for a, b_, d in zip(E.ticker, E.sym, E.d)]
E.to_parquet(f"{H}/data/events.parquet", index=False)
ok = E[E.ok]
log("events", E.groupby("kind").size().to_dict())
log("eligible events by kind × key:"); print(ok.groupby(["kind", "key"]).size().unstack().to_string(), flush=True)
m = ok[(ok.kind == "grab") & ok.key & (ok.d <= "2012-12-31")]
log("MINE key-grab n", len(m), "overlap Spring", round(m.spring.mean() * 100, 2), "% · D+L1", round(m.dl1.mean() * 100, 2),
    "% · either", round((m.spring | m.dl1).mean() * 100, 2), "%")
log("edge_hist_v1 Spring/D+L1 rows matched at all:", int(E.spring.sum()), int(E.dl1.sum()))
log("done")
