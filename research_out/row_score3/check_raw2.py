"""ROW_SCORE3_RAW check v2 — equal-size deciles (ties broken at random, seed 20261124; the first check's tied ranks left the bottom
decile with 57 bars in 2022). Raw outcomes A / B / C by year 2022-26 and pooled; n per cell."""
import json, os, sys
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/research_out/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from numba import njit
from analytics import paths
from analytics.engine import Store
from book2 import Book21
H = os.path.dirname(os.path.abspath(__file__)); S = 0.0015
z = np.load(f"{H}/data_scores_raw.npz"); el = z["el"]; yr = z["yr"]
st = Store.get(); D_last = pd.read_parquet(paths.BARS, columns=["d"]).d.astype(str).max()
bk = Book21(first="2004-01-02", last=D_last, hist=paths.BARS)
o, h, l, c = (np.asarray(x, np.float64) for x in (bk.o, bk.h, bk.l, bk.c)); ends = np.asarray(bk.ends_of, np.int64)
@njit(cache=False)
def sim(o, h, l, c, idx, ends, S, stop, target, hold):
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends[b]
        if b + hold >= jend: continue
        e = o[b + 1] * (1 + S)
        if not (e > 0): continue
        sp = e * (1 - stop) if stop > 0 else -1.0; tp = e * (1 + target) if target > 0 else 1e300; r = np.nan
        for q in range(b + 1, b + hold + 1):
            if q > b + 1 and o[q] <= sp: r = o[q] / e - 1 - S; break
            if q > b + 1 and o[q] >= tp: r = o[q] / e - 1 - S; break
            if l[q] <= sp: r = sp / e - 1 - S; break
            if h[q] >= tp: r = tp / e - 1 - S; break
        if r != r: r = c[b + hold] / e - 1 - S
        out[k] = r * 100
    return out
R = {"A": sim(o, h, l, c, el, ends, S, 0.0, 0.0, 20), "B": sim(o, h, l, c, el, ends, S, 0.08, 0.0, 20), "C": sim(o, h, l, c, el, ends, S, 0.07, 0.10, 20)}
rng = np.random.default_rng(20261124); jit = rng.random(len(el)) * 1e-3
res = {}
for s in "ABC":
    sc = z[s].astype(float) + jit; res[s] = {}
    for y in (2022, 2023, 2024, 2025, 2026, "2022-26", "2004-21"):
        msk = (yr == y) if isinstance(y, int) else ((yr >= 2022) if y == "2022-26" else (yr <= 2021))
        q = pd.Series(sc[msk]).rank(pct=True).to_numpy(); b = np.minimum((q * 10).astype(int), 9); v = R[s][msk]
        dec = [round(float(np.nanmean(v[b == d])), 2) for d in range(10)]; win = [round(float(np.nanmean(v[b == d] > 0) * 100), 1) for d in range(10)]
        res[s][str(y)] = {"dec": dec, "win": win, "n_per_decile": int((b == 0).sum()), "top_minus_bottom": round(dec[9] - dec[0], 2),
                          "score_top_min": round(float(np.percentile(z[s][msk], 90)), 1), "score_bot_max": round(float(np.percentile(z[s][msk], 10)), 1)}
        print(s, y, "Δ", res[s][str(y)]["top_minus_bottom"], "dec", dec, "win", win[0], "→", win[9], "| n/dec", res[s][str(y)]["n_per_decile"], flush=True)
json.dump(res, open(f"{H}/check_raw2.json", "w"), indent=1)
