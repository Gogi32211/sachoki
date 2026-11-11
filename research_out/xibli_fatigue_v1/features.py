"""XIBLI_FATIGUE_V1 — Miner's rule on support levels. NO outcomes read (bars <= t only).
Per chain (stitched 1D frame):
  level   S_t = min(low[t-27 .. t-3])  (causal 25-bar low, shifted 3 — the Zone-Retest support)
  zone    low <= S_t × 1.03  ('in the level')
  episode a visit = consecutive in-zone bars; it starts on a bar whose previous bar was not in the zone (level-anchored on S_t)
  load    depth_j = max(0, S_t × 1.03 − low_j) / ATR14_j ; an episode's amplitude = its max depth
  damage  d = (amp / 0.25)^3 if amp >= 0.25 else 0   (Basquin m = 3; endurance limit 0.25 ATR) ; D = Σ d over PRIOR episodes in t-60 .. t-1
  event   bar t starts a new episode, holds (close > S_t, close >= open, low >= 0.90 × S_t), with >= 1 prior episode (tests = prior + 1)
Output data/events.parquet: ticker, d, S (level), tests, D, Dmax (largest single damage), atrp."""
import os, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
from multiprocessing import Pool
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
LB, SH, WIN, ZONE, END, M_EXP = 25, 3, 60, 0.03, 0.25, 3.0


def run(args):
    tk, d, o, l, c, atr = args
    n = len(c); out = []
    if n < WIN + 30:
        return out
    S = pd.Series(l).rolling(LB, min_periods=LB).min().shift(SH).to_numpy()
    for t in range(WIN + 1, n):
        s = S[t]
        if not np.isfinite(s) or s <= 0:
            continue
        top = s * (1 + ZONE)
        if not (l[t] <= top and l[t - 1] > top and c[t] > s and c[t] >= o[t] and l[t] >= 0.90 * s):
            continue
        lo = t - WIN
        inz = l[lo:t] <= top
        if not inz.any():
            continue
        starts = np.flatnonzero(inz & ~np.r_[l[lo - 1] <= top, inz[:-1]])
        if len(starts) == 0:
            continue
        a = atr[lo:t]
        dep = np.where(inz & np.isfinite(a) & (a > 0), (top - l[lo:t]) / np.where(a > 0, a, np.nan), 0.0)
        ends = np.r_[starts[1:], len(inz)]
        amps = np.array([np.nanmax(dep[s0:e0][inz[s0:e0]]) if inz[s0:e0].any() else 0.0 for s0, e0 in zip(starts, ends)])
        dmg = np.where(amps >= END, (amps / END) ** M_EXP, 0.0)
        out.append((tk, d[t], round(float(s), 4), int(len(starts) + 1), round(float(dmg.sum()), 3), round(float(dmg.max()), 3),
                    round(float(atr[t] / c[t] * 100), 2) if np.isfinite(atr[t]) else np.nan))
    return out


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "open", "low", "close", "atr_14"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    jobs = [(tk, g.d.to_numpy(), g.open.to_numpy(float), g.low.to_numpy(float), g.close.to_numpy(float), g.atr_14.to_numpy(float))
            for tk, g in B.groupby("ticker", sort=False)]
    del B
    jobs.sort(key=lambda x: -len(x[1]))
    rows = []
    with Pool(6) as P:
        for k, r in enumerate(P.imap_unordered(run, jobs, chunksize=4)):
            rows += r
            if k % 2000 == 0:
                print(k, len(jobs), len(rows), f"[{time.time()-t0:.0f}s]", flush=True)
    E = pd.DataFrame(rows, columns=["ticker", "d", "S", "tests", "D", "Dmax", "atrp"])
    E.to_parquet(f"{H}/data/events.parquet", index=False)
    from scipy.stats import spearmanr
    print("events", len(E), "tests", E.tests.clip(upper=6).value_counts().sort_index().to_dict(), "D>0 share", round(float((E.D > 0).mean()), 3),
          "spearman(D, tests)", round(float(spearmanr(E.D, E.tests).correlation), 3), f"[{time.time()-t0:.0f}s]", flush=True)
