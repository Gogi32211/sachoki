"""TR_SPRING_V1 — features only (NO outcomes). Runs the app's backend/tr_range.compute (the 🏛 TR row, causal per bar) on every
chain of the lake 1D frame (row i == bars_1d row i == lake atom row i) and writes data/events.parquet: one row per TR event bar
with the TR state known at that bar. usage: backend/.venv/bin/python research_out/tr_spring_v1/features.py"""
import os, sys, time, hashlib
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from multiprocessing import Pool
from analytics import paths

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
B = pd.read_parquet(paths.BARS, columns=["ticker", "d", "high", "low", "close"])
TK = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(TK[1:] != TK[:-1]) + 1]; ends = np.r_[starts[1:], len(TK)]
H_, L_, C_ = (B[k].to_numpy(np.float64) for k in ("high", "low", "close"))
src = open(os.path.join(ROOT, "backend", "tr_range.py"), "rb").read(); TRH = hashlib.sha256(src).hexdigest()[:16]
log("rows", len(B), "chains", len(starts), "tr_range.py sha", TRH)


def work(rng):
    from tr_range import compute, _atr
    out = []
    for s, e in zip(starts[rng[0]:rng[1]], ends[rng[0]:rng[1]]):
        h, l, c = H_[s:e], L_[s:e], C_[s:e]
        r = compute(h, l, c)
        if not any(r):
            continue
        a = _atr(h, l, c)
        for i, x in enumerate(r):
            if not x or not x.get("tr_ev"):
                continue
            fl = x.get("tr_floor") or x.get("tr_lo"); ce = x.get("tr_ceil") or x.get("tr_hi")
            lo4 = np.nanmin(l[max(0, i - 3):i + 1]); hi4 = np.nanmax(h[max(0, i - 3):i + 1])
            out.append((s + i, "|".join(x["tr_ev"]), x.get("tr_dir"), x.get("tr_kind"), x.get("tr_pos"), x.get("tr_age"),
                        x.get("tr_id"), bool(x.get("tr_floor")), bool(x.get("tr_ceil")),
                        (fl - lo4) / a[i] if fl and a[i] > 0 else np.nan, (hi4 - ce) / a[i] if ce and a[i] > 0 else np.nan))
    return out


if __name__ == "__main__":
    n = len(starts); K = 48; cuts = np.linspace(0, n, K + 1).astype(int)
    with Pool(6) as p:
        res = p.map(work, list(zip(cuts[:-1], cuts[1:])))
    E = pd.DataFrame([x for r in res for x in r], columns=["row", "ev", "dir", "kind", "pos", "age", "tr_id", "touch_floor", "touch_ceil", "depth_atr", "over_atr"])
    E["ticker"] = TK[E.row.to_numpy()]; E["d"] = B.d.to_numpy()[E.row.to_numpy()]
    E = E.sort_values("row").reset_index(drop=True)
    sp = E.ev.str.contains("SPRING")
    E["spring_n"] = 0
    E.loc[sp, "spring_n"] = E[sp].groupby(["ticker", "tr_id"]).cumcount() + 1     # 1 = first spring of that range
    E.to_parquet(f"{H}/data/events.parquet", index=False)
    open(f"{H}/data/tr_range_sha.txt", "w").write(TRH + "\n")
    log("events", len(E), "SPRING", int(sp.sum()), "by dir", E[sp].groupby("dir").size().to_dict(), "kind", E[sp].groupby("kind").size().to_dict(),
        "ATTACK↑", int(E.ev.str.contains("ATTACK↑").sum()), "SOS", int(E.ev.str.contains("SOS").sum()))
