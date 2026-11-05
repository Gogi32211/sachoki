"""N0.7 — junk / pump & dump risk tiers (docs/analytics_brain_architecture.html, #junk). One causal tier per lake row → dense atom
atoms/dense/C:junk.npy (int8), so every report, miner and gate can cut ALL · J0 only · J1-J3 only.

  J1 fragile   close < $5 at least once in the last 250 bars · chain age < 250 bars (new IPO / de-SPAC) · avg $vol20 < $10M
  J2 pump      in the last 20 bars: ret10 ≥ +100 % with volume ≥ 10× the 60-bar mean · or ≥ 2 gaps ≥ +30 % · or ret5 ≥ +50 % at ATR% > 15
  J3 collapse  in the last 60 bars: −50 % from a J2 peak within 20 bars · or a gap ≤ −40 %
  tier = highest of J1 (1) · J2 (2) · J3 (3); 0 = clean. Every input is ≤ t (rows are sorted (ticker, d); lags stay on the chain).
Not built (no data in the lake): reverse-split history and share-count growth (SEC companyfacts), and the delisting-return
sensitivity of ended series — that belongs to the outcome side and is reported as a caveat, never used as an entry condition."""
import os, sys, json, time
import numpy as np, pandas as pd
from . import paths

A = os.path.join(paths.LAKE, "atoms"); DN = os.path.join(A, "dense")


def _roll_any(flag, tid, w):
    """flag true at any of the last w bars of the same chain (incl. t)."""
    s = pd.Series(flag.astype(np.int8)).groupby(tid).transform(lambda x: x.rolling(w, min_periods=1).max())
    return s.to_numpy().astype(bool)


def build(log=print):
    t0 = time.time()
    B = pd.read_parquet(paths.BARS, columns=["open", "close", "volume", "atr_14", "avg_vol_20d"])
    tid = np.load(os.path.join(A, "tid.npy"))
    c, o, v = B.close.to_numpy(float), B.open.to_numpy(float), B.volume.to_numpy(float)
    atrp = B.atr_14.to_numpy(float) / c * 100; dv = c * B.avg_vol_20d.to_numpy(float); del B
    first = np.r_[True, tid[1:] != tid[:-1]]
    age = np.arange(len(tid)) - np.maximum.accumulate(np.where(first, np.arange(len(tid)), 0))
    def lag(x, k):
        y = np.full(len(x), np.nan); y[k:] = x[:-k]; y[age < k] = np.nan; return y
    pc = lag(c, 1)
    # J1
    under5 = _roll_any(c < 5, tid, 250)
    j1 = under5 | (age < 250) | (dv < 10e6)
    # J2
    v60 = pd.Series(v).groupby(tid).transform(lambda x: x.shift(1).rolling(60, min_periods=20).mean()).to_numpy()
    r10 = c / lag(c, 10) - 1; r5 = c / lag(c, 5) - 1; gap = o / pc - 1
    pump_bar = ((r10 >= 1.0) & (v >= 10 * v60)) | ((r5 >= 0.5) & (atrp > 15))
    g30 = pd.Series((gap >= 0.30).astype(np.int8)).groupby(tid).transform(lambda x: x.rolling(20, min_periods=1).sum()).to_numpy()
    j2 = _roll_any(pump_bar, tid, 20) | (g30 >= 2)
    # J3: collapse after a J2 peak, or a −40 % gap
    pk = pd.Series(np.where(j2, c, np.nan)).groupby(tid).transform(lambda x: x.rolling(20, min_periods=1).max()).to_numpy()
    crash = (np.isfinite(pk) & (c <= 0.5 * pk)) | (gap <= -0.40)
    j3 = _roll_any(crash, tid, 60)
    tier = np.where(j3, 3, np.where(j2, 2, np.where(j1, 1, 0))).astype(np.int8)
    np.save(os.path.join(DN, "C:junk.npy"), tier)
    meta_p = os.path.join(A, "atoms.json"); meta = json.load(open(meta_p))
    if "C:junk" not in meta["dense"]:
        meta["dense"].append("C:junk"); json.dump(meta, open(meta_p, "w"), ensure_ascii=False)
    elig = np.load(os.path.join(A, "out", "elig.npy"))
    share = {f"J{k}": round(float((tier[elig] == k).mean() * 100), 2) for k in range(4)}
    log("N0.7 junk tiers (% of eligible rows)", share, f"[{time.time()-t0:.0f}s]")
    json.dump({"built": time.strftime("%FT%T"), "share_eligible_pct": share}, open(os.path.join(paths.LAKE, "junk.json"), "w"))


if __name__ == "__main__":
    build(); sys.exit(0)
