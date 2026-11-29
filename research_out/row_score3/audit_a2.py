"""ROW_SCORE3_RAW audit 2 — lookahead + scale checks for score A.
(1) delayed entry: buy at open t+2 (one extra day) and t+3 → a leak about bar t+1 would collapse the spread.
(2) dispersion: std of the raw A20 cross-section per window (a wider 2022-26 cross-section inflates any decile spread).
(3) spread in units of that std."""
import os, sys
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/research_out/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from analytics import paths
from analytics.engine import Store
from book2 import Book21
H = os.path.dirname(os.path.abspath(__file__)); S = 0.0015
z = np.load(f"{H}/data_scores_raw.npz"); el = z["el"]; yr = z["yr"]; NE = len(el)
st = Store.get(); D_last = pd.read_parquet(paths.BARS, columns=["d"]).d.astype(str).max()
bk = Book21(first="2004-01-02", last=D_last, hist=paths.BARS)
o, c = np.asarray(bk.o, float), np.asarray(bk.c, float); ends = np.asarray(bk.ends_of, np.int64)
rng = np.random.default_rng(20261124); jit = rng.random(NE) * 1e-3
def fwd(delay, hold=20):
    e = el + delay; x = e + hold - 1; ok = x < ends[el]; r = np.full(NE, np.nan)
    r[ok] = (c[x[ok]] / (o[e[ok]] * (1 + S)) - 1 - S) * 100; return r
for s in "ABC":
    sc = z[s].astype(float) + jit
    for delay in (1, 2, 3, 6):
        R = fwd(delay)
        out = []
        for nm, msk in (("04-21", yr <= 2021), ("22-26", yr >= 2022)):
            q = pd.Series(sc[msk]).rank(pct=True).to_numpy(); b = np.minimum((q * 10).astype(int), 9); v = R[msk]
            sp = np.nanmean(v[b == 9]) - np.nanmean(v[b == 0]); sd = np.nanstd(v)
            out.append(f"{nm} Δ {sp:+.2f} (sd {sd:.1f}, Δ/sd {sp / sd:+.3f})")
        print(f"score {s} entry open t+{delay}:", " | ".join(out), flush=True)
