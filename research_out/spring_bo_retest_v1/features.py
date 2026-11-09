"""SPRING_BO_RETEST_V1 — causal base events on the stitched 20-year 1D frame with the 📦 Bases detector (backend/ai_journal/bases.py
_base_at / _excursions, cfg 1d). NO outcomes read.
Per chain: the detector runs as of every 3rd bar t (box from bars ≤ t, pivots confirmed by t). For bar i the live box = the latest
detection t_d with i−3 <= t_d <= i−1.
  exit    first close c[i] > ceil + tol of the live box (one per box; a new box needs a detection after the exit)
  spring  the live box at the exit has ≥ 1 DOWN excursion (closes < floor − ½ATR for ≤ 15 bars, ≥ 2 ATR deep, back inside)
  retest  after an exit, within 60 bars, before any close < ceil − tol: once a high ≥ ceil + 1.5·ATR was seen, the first bar with
          low ≤ ceil × 1.03 and close > ceil (box frozen at the exit)
  back_in the first close < ceil − tol within 60 bars after the exit (descriptive)
  spring_ret (descriptive) the first detection bar t_d whose box shows a down excursion not seen before (stamped at t_d, causal)"""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
from multiprocessing import Pool
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from ai_journal.bases import TF_CFG, _base_at, _excursions, _pivots   # noqa: E402
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
CFG = TF_CFG["1d"]; STEP = 3; WIN = 60


def run(args):
    tk, d, h, l, c, atr = args
    n = len(c); out = []
    if n < CFG["min_len"] + 10:
        return out
    atr = np.where(np.isfinite(atr) & (atr > 0), atr, np.nan)
    pl, ph = _pivots(l, CFG["k"], False), _pivots(h, CFG["k"], True)
    det = {}
    seen_exc = set()
    for t in range(CFG["min_len"] - 1, n, STEP):
        try:
            b = _base_at(h, l, c, atr, pl, ph, t, CFG)
        except Exception:
            b = None
        if b is None:
            continue
        exc = [e for e in _excursions(h, l, c, b) if e["dir"] == "down"]
        b["nshake"] = len(exc); det[t] = b
        for e in exc:
            if e["i0"] not in seen_exc:
                seen_exc.add(e["i0"])
                out.append((tk, d[t], "spring_ret", 1, len(exc), t - b["s"] + 1, round(b["ceil"] / b["floor"] - 1, 3)))
    if not det:
        return out
    dts = np.array(sorted(det))
    used_until = -1
    for i in range(1, n):
        j = np.searchsorted(dts, i) - 1                 # latest detection <= i-1
        if j < 0:
            continue
        td = dts[j]
        if td < i - 3 or td <= used_until:
            continue
        b = det[td]
        if not (c[i] > b["ceil"] + b["tol"]):
            continue
        sp = int(b["nshake"] > 0); age = td - b["s"] + 1; hp = round(b["ceil"] / b["floor"] - 1, 3)
        out.append((tk, d[i], "exit", sp, b["nshake"], age, hp))
        used_until = i
        ce, tol, a = b["ceil"], b["tol"], b["atr"]; away = False
        for k in range(i + 1, min(i + WIN, n - 1) + 1):
            if c[k] < ce - tol:
                out.append((tk, d[k], "back_in", sp, b["nshake"], age, hp)); break
            if not away:
                away = h[k] >= ce + 1.5 * a; continue
            if l[k] <= ce * 1.03 and c[k] > ce:
                out.append((tk, d[k], "retest", sp, b["nshake"], age, hp)); break
    return out


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "high", "low", "close", "atr_14"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    jobs = [(tk, g.d.to_numpy(), g.high.to_numpy(float), g.low.to_numpy(float), g.close.to_numpy(float), g.atr_14.to_numpy(float))
            for tk, g in B.groupby("ticker", sort=False)]
    del B
    jobs.sort(key=lambda x: -len(x[1]))
    print("chains", len(jobs), f"[{time.time()-t0:.0f}s]", flush=True)
    rows = []
    with Pool(6) as P:
        for k, r in enumerate(P.imap_unordered(run, jobs, chunksize=4)):
            rows += r
            if k % 1000 == 0:
                print(k, len(jobs), len(rows), f"[{time.time()-t0:.0f}s]", flush=True)
    E = pd.DataFrame(rows, columns=["ticker", "d", "kind", "spring", "nshake", "age", "height"])
    E.to_parquet(f"{H}/data/events.parquet", index=False)
    print("events", E.groupby(["kind", "spring"]).size().to_dict(), f"[{time.time()-t0:.0f}s]", flush=True)
