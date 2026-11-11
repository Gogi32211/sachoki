"""XIBLI_V1 — causal port of the user's Pine 261111_GAP_ACC v2 (pine/261111_GAP_ACC_v2.pine) on the stitched 20-year 1D frame.
NO outcomes read (only open/high/low/close/volume of bars <= t).

Pine semantics kept bar by bar (defaults: gap 5 %, maxAge 60, minAge 8, durFull 30, tightMax 0.6, undercut 3 %, volLen 50,
brkVolX 1.5, armThr 50, failBars 3, scWin 5, climaxX 2.0, lowLen 60, holdTol 3 %):
  ta.sma / ta.lowest / ta.highest include the current bar and are na until `length` bars exist.
  Trigger: gap-down (open <= close[1] × 0.95) or, with no live base, a selling climax (volume >= 2 × sma50 and low = 60-bar low).
  v2 fixes: BRK armed by score[1] (previous bar), HOLD only when age > scWin.
Outputs (data/):
  events.parquet  ticker, d, kind ∈ {brk, hold, base}, age, score, trig (G/C), spring, tight, sV, sU, drop
                  'base' = every live base bar with age > scWin and age % 3 == 0 that is not a brk/hold bar (the control pool)
  bases.parquet   ticker, d0 (trigger day), trig, end ∈ {brk, failed, expired, filled, regap, open}, end_age  (descriptive hazard)"""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
from multiprocessing import Pool
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
GAP, MAXAGE, MINAGE, DURFULL, TIGHTMAX, UNDERCUT = 5.0, 60, 8, 30, 0.6, 3.0
VOLLEN, BRKVOLX, ARMTHR, FAILBARS, SCWIN, CLIMAXX, LOWLEN, HOLDTOL = 50, 1.5, 50.0, 3, 5, 2.0, 60, 3.0


def sma(x, n):
    s = pd.Series(x).rolling(n, min_periods=n).mean().to_numpy()
    return s


def run(args):
    tk, d, o, h, l, c, v = args
    n = len(c); ev = []; bases = []
    if n < 70:
        return ev, bases
    volAvg = sma(v, VOLLEN); volRecent = sma(v, 5)
    lowestLow = pd.Series(l).rolling(LOWLEN, min_periods=LOWLEN).min().to_numpy()
    refTopA = pd.Series(c).rolling(20, min_periods=20).max().to_numpy()
    gapBar = -1; gapTop = panicLow = baseHi = baseLo = np.nan
    upVol = dnVol = 0.0; spring = False; belowCnt = 0; trig = "-"; lastHold = -100
    prev_score = np.nan; d0 = None
    for i in range(n):
        gapDown = i > 0 and np.isfinite(c[i - 1]) and o[i] <= c[i - 1] * (1.0 - GAP / 100.0)
        prevHi = baseHi
        va = volAvg[i]
        climax = np.isfinite(va) and np.isfinite(lowestLow[i]) and v[i] >= CLIMAXX * va and l[i] <= lowestLow[i]
        climaxStart = climax and gapBar < 0 and not gapDown
        if gapDown or climaxStart:
            if gapBar >= 0:                                       # a new gap replaces a live base
                bases.append((tk, d0, trig, "regap", i - gapBar))
            gapBar = i; d0 = d[i]
            if gapDown:
                gapTop = c[i - 1]; trig = "G"
            else:
                gapTop = refTopA[i]; trig = "C"
            panicLow = l[i]; baseHi = baseLo = np.nan; upVol = dnVol = 0.0; spring = False; belowCnt = 0
        elif gapBar >= 0:
            if np.isnan(baseHi):
                baseHi, baseLo = h[i], l[i]
            else:
                baseHi = max(baseHi, h[i]); baseLo = min(baseLo, l[i])
            if c[i] >= o[i]:
                upVol += v[i]
            else:
                dnVol += v[i]
            if i - gapBar <= SCWIN:
                panicLow = min(panicLow, l[i])
            if l[i] < panicLow and c[i] > panicLow:
                spring = True
            if c[i] < panicLow * (1.0 - UNDERCUT / 100.0):
                belowCnt += 1
            else:
                belowCnt = 0
        age = i - gapBar if gapBar >= 0 else 0
        active = age >= 1
        score = np.nan; sT = sV = sU = 0.0; tight = np.nan
        if active:
            dropSz = gapTop - panicLow; rng = baseHi - baseLo
            tight = rng / dropSz if dropSz > 0 else 1.0
            sT = max(0.0, min(1.0, 1.0 - tight / TIGHTMAX))
            vr = volRecent[i] / va if (np.isfinite(va) and va > 0 and np.isfinite(volRecent[i])) else 1.0
            sV = max(0.0, min(1.0, (1.0 - vr) / 0.5))
            tot = upVol + dnVol
            us = upVol / tot if tot > 0 else 0.5
            sU = max(0.0, min(1.0, (us - 0.5) / 0.2))
            sD = max(0.0, min(1.0, age / float(DURFULL)))
            score = 100.0 * sD * (0.35 * sT + 0.25 * sV + 0.25 * sU + 0.15 * (1.0 if spring else 0.0))
        pscore = prev_score if (active and age >= 2) else np.nan
        failed = active and belowCnt >= FAILBARS
        expired = active and age > MAXAGE
        filled = active and c[i] > gapTop
        brk = (active and not gapDown and age >= MINAGE and not np.isnan(prevHi) and c[i] > prevHi
               and np.isfinite(va) and v[i] > BRKVOLX * va and np.isfinite(pscore) and pscore >= ARMTHR)
        testZone = active and age > SCWIN and l[i] <= panicLow * (1.0 + HOLDTOL / 100.0)
        heldClose = c[i] > panicLow and c[i] >= l[i] + 0.5 * (h[i] - l[i])
        quiet = np.isfinite(va) and v[i] < va
        hold = testZone and heldClose and quiet and age >= 3 and i - lastHold >= 5
        if hold:
            lastHold = i
        if active:
            dp = round((gapTop - panicLow) / gapTop * 100, 2) if gapTop > 0 else np.nan
            rec = (round(float(score), 2), trig, int(spring), round(float(tight), 3), round(sV, 3), round(sU, 3), dp)
            if brk:
                ev.append((tk, d[i], "brk", age) + rec)
            if hold:
                ev.append((tk, d[i], "hold", age) + rec)
            if not brk and not hold and age > SCWIN and age % 3 == 0:
                ev.append((tk, d[i], "base", age) + rec)
        prev_score = score
        if brk or failed or expired or filled:
            bases.append((tk, d0, trig, "brk" if brk else "failed" if failed else "expired" if expired else "filled", age))
            gapBar = -1
    if gapBar >= 0:
        bases.append((tk, d0, trig, "open", n - 1 - gapBar))
    return ev, bases


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "open", "high", "low", "close", "volume"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    jobs = [(tk, g.d.to_numpy(), g.open.to_numpy(float), g.high.to_numpy(float), g.low.to_numpy(float), g.close.to_numpy(float),
             np.nan_to_num(g.volume.to_numpy(float), nan=0.0)) for tk, g in B.groupby("ticker", sort=False)]
    del B
    jobs.sort(key=lambda x: -len(x[1]))
    print("chains", len(jobs), f"[{time.time()-t0:.0f}s]", flush=True)
    E, BS = [], []
    with Pool(6) as P:
        for k, (e, b) in enumerate(P.imap_unordered(run, jobs, chunksize=4)):
            E += e; BS += b
            if k % 1000 == 0:
                print(k, len(jobs), len(E), f"[{time.time()-t0:.0f}s]", flush=True)
    E = pd.DataFrame(E, columns=["ticker", "d", "kind", "age", "score", "trig", "spring", "tight", "sV", "sU", "drop"])
    E["age"] = E.age.astype(np.int16); E["spring"] = E.spring.astype(np.int8)
    E.to_parquet(f"{H}/data/events.parquet", index=False)
    BS = pd.DataFrame(BS, columns=["ticker", "d0", "trig", "end", "end_age"])
    BS.to_parquet(f"{H}/data/bases.parquet", index=False)
    print("events", E.kind.value_counts().to_dict(), "bases", BS.end.value_counts().to_dict(), f"[{time.time()-t0:.0f}s]", flush=True)
