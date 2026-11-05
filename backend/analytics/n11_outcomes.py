"""N1.1 + N1.2 — the outcome engine and its maturity ledger.

One measuring unit for the whole center = Protocol v2.1 Book21 (research_out/protocol_v2/book2.py), run on the LAKE bars, so
historical A2 is identical to every sealed study (acceptance test: |Δ| ≤ 0.001 vs Book21 on the stitched frame).

Per eligible bar t (Book21 `ok`: close ≥ 8, close·avg_vol20 ≥ $3M, no bad print in t..t+61, no Russell recon day, full 60-bar path
or an ended series):
  entry  e = open[t+1]·(1+0.0015)
  R_h    = close[t+h]/e − 1 − 0.0015                     h ∈ {1, 5, 10, 20}  (needs t+h inside the series)
  book60 = trail_v2 (hard −15 %, trail clip(12·ATR%, 15 %, 60 %) from the prior peak, 60-bar time exit)  = Book21 R2
  A_*    = R_* − mean(R_* over every eligible bar of the same date × price band × ATR% quintile)   (book60 → = Book21 A2)
  MFE60 / MAE60 = max high / min low over t+1 .. t+60 vs e
  matured_*  = the session whose close settles the outcome: d[t+h] for R_h, d[exit bar] for book60 (stop or time)
Only analytics.maturity.outcomes(as_of) may be used by learning nodes: it blanks every value whose matured date > as_of."""
import os, sys, time
import numpy as np, pandas as pd
from . import paths
sys.path.insert(0, os.path.join(paths.RESEARCH, "protocol_v2"))
import logging; logging.disable(logging.WARNING)
from book2 import Book21, trail_v2                                                 # noqa: E402

HZ = (1, 5, 10, 20)
S = 0.0015


def _fwd_extreme(x, ends_of, w, fn):
    """max / min of x over t+1 .. t+w inside each series (NaN when fewer than w bars remain)."""
    s = pd.Series(x)
    rev = s[::-1]
    grp = pd.Series(ends_of)[::-1]
    r = rev.groupby(grp.to_numpy()).transform(lambda v: getattr(v.rolling(w, min_periods=w), fn)().shift(1))
    return r[::-1].to_numpy()


FROZEN = os.path.join(paths.LAKE, "frozen_atr_cuts.json")
REF_LAST = "2026-10-28"                       # the stitched frame's last session = the Book21 every sealed study used


def frozen_cuts(log=print):
    """ATR% quintile cuts frozen once from Book21 on the stitched frame (they come from a seeded control sample whose draws shift
    when rows are appended — freezing them keeps every historical A identical to the sealed studies)."""
    import json
    if os.path.exists(FROZEN):
        return np.array(json.load(open(FROZEN))["cuts"])
    ref = Book21(first="2004-01-02", last=REF_LAST)
    json.dump({"cuts": [float(x) for x in ref.qs], "from": f"Book21(first=2004-01-02, last={REF_LAST}) on {paths.STITCHED}"}, open(FROZEN, "w"))
    log("N1.1 froze ATR cuts", [round(float(x), 5) for x in ref.qs])
    return np.array(ref.qs)


def build(log=print, last=None):
    t0 = time.time(); paths.ensure()
    cuts = frozen_cuts(log)
    bars = paths.BARS if os.path.exists(paths.BARS) else paths.STITCHED
    D_last = last or pd.read_parquet(bars, columns=["d"]).d.astype(str).max()
    bk = Book21(first="2004-01-02", last=D_last, hist=bars)
    n = bk.n; el = np.flatnonzero(bk.ok)
    log("N1.1 frame", n, "eligible", len(el), f"[{time.time()-t0:.0f}s]")
    q = np.searchsorted(cuts, bk.atrp[el])
    out = {"ticker": bk.tk, "sym": bk.B.sym.to_numpy(), "d": bk.D}
    # book60 = Book21 R2 / A2 + its exit bar
    r, xb = trail_v2(bk.o, bk.h, bk.l, bk.c, bk.atrp, el.astype(np.int64), bk.ends_of, S)
    book = np.full(n, np.nan); book[el] = r * 100
    assert np.allclose(book[el], bk.R2[el], equal_nan=True)
    cmb = pd.DataFrame({"d": bk.D[el], "b": bk.band[el], "q": q, "r": book[el]}).groupby(["d", "b", "q"]).r.transform("mean").to_numpy()
    Ab = np.full(n, np.nan, np.float32); Ab[el] = book[el] - cmb
    out["R_book60"] = book.astype(np.float32); out["A_book60"] = Ab
    mb = np.full(n, "", object); mb[el] = bk.D[np.clip(xb, 0, n - 1)]
    out["matured_book60"] = mb
    for h in HZ:
        ex = el + h; ok = ex < bk.ends_of[el]
        rr = np.full(len(el), np.nan); rr[ok] = (bk.c[ex[ok]] / (bk.o[el[ok] + 1] * (1 + S)) - 1 - S) * 100
        cm = pd.DataFrame({"d": bk.D[el], "b": bk.band[el], "q": q, "r": rr}).groupby(["d", "b", "q"]).r.transform("mean").to_numpy()
        R = np.full(n, np.nan, np.float32); A = np.full(n, np.nan, np.float32); R[el] = rr; A[el] = rr - cm
        M = np.full(n, "", object); M[el[ok]] = bk.D[ex[ok]]
        out[f"R_h{h}"] = R; out[f"A_h{h}"] = A; out[f"matured_h{h}"] = M
    e = np.r_[bk.o[1:], np.nan] * (1 + S)
    hi = _fwd_extreme(bk.h, bk.ends_of, 60, "max"); lo = _fwd_extreme(bk.l, bk.ends_of, 60, "min")
    mfe = np.full(n, np.nan, np.float32); mae = np.full(n, np.nan, np.float32)
    mfe[el] = (hi[el] / e[el] - 1) * 100; mae[el] = (lo[el] / e[el] - 1) * 100
    out["MFE60"] = mfe; out["MAE60"] = mae
    out["eligible"] = bk.ok
    out["band"] = bk.band.astype(np.int8); out["atr_q"] = np.full(n, -1, np.int8); out["atr_q"][el] = q
    O = pd.DataFrame(out)
    tmp = paths.OUTCOMES + ".tmp"; O.to_parquet(tmp, index=False); os.replace(tmp, paths.OUTCOMES)
    info = {"rows": int(n), "eligible": int(len(el)), "last": D_last, "atr_q_cuts": [round(float(x), 5) for x in cuts],
            "secs": round(time.time() - t0, 1)}
    log("N1.1", info)
    return info


if __name__ == "__main__":
    build(); sys.exit(0)
