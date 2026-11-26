"""HOLD_SEQ_V1 — 🔵 HOLD (Pine 261111_GAP_ACC v2, XIBLI_V1 port) in SEQUENCE with our 20-year Edge fires. NO outcomes read.
Inputs (all causal, no returns):
  ../xibli_v1/data/events.parquet  kind hold = HOLD bars (age > scWin)
  ../xibli_v1/data/bases.parquet   ticker, d0 (trigger bar), end_age → live base rows r0+1 .. r0+end_age (cut at the next base's r0)
  ../edge_hist_v1/fires.parquet, ../edge_hist_v2/fires.parquet  (setup, ticker, d) — 20-year Edge fires, deduped per (setup, ticker, d)
Stitched 1D frame row positions define "bars"; a lag never crosses a ticker chain.
Outputs (data/):
  h1.parquet  one row per (setup, ticker, d) Edge fire that sits on a LIVE base bar with base age >= 7 and NO HOLD on the same bar:
              arm = a HOLD of the SAME base on bars f-20 .. f-1; lag = f - that HOLD (nan if none); agebin 0 (7-15) 1 (16-30) 2 (31+)
  h2.parquet  one row per HOLD bar with NO Edge fire on the same bar: arm = any Edge fire (v1 ∪ v2) on bars h-20 .. h-1 of the same
              ticker chain; lag = h - the last such fire; n_setups = distinct setups on those bars; agebin 0 (6-15) 1 (16-30) 2 (31+)"""
import os, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
LAG = 20

if __name__ == "__main__":
    t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
    B = pd.read_parquet(STITCHED, columns=["ticker", "d"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str); n = len(B); tk = B.ticker.to_numpy()
    key = pd.MultiIndex.from_frame(B[["ticker", "d"]])
    rows = lambda t, d: key.get_indexer(pd.MultiIndex.from_arrays([np.asarray(t), pd.Series(d).astype(str).to_numpy()]))
    tcode = pd.factorize(tk)[0]
    log("frame", n, "dup (ticker,d)", int(B.duplicated(["ticker", "d"]).sum()))

    # live bases
    BS = pd.read_parquet(f"{H}/../xibli_v1/data/bases.parquet")
    BS["r0"] = rows(BS.ticker, BS.d0); log("bases", len(BS), "unmatched", int((BS.r0 < 0).sum()))
    BS = BS[BS.r0 >= 0].sort_values("r0").reset_index(drop=True)
    base_r0 = np.full(n, -1, np.int64)
    r0 = BS.r0.to_numpy(); ea = BS.end_age.to_numpy()
    for a, e in zip(r0, ea):
        hi = min(a + int(e), n - 1)
        seg = np.arange(a + 1, hi + 1); seg = seg[tcode[seg] == tcode[a]]
        base_r0[seg] = a
    base_r0[r0] = -1                                    # a new trigger bar ends the old base (age 0, not live)
    age = np.where(base_r0 >= 0, np.arange(n) - base_r0, -1)
    log("live base bars", int((base_r0 >= 0).sum()))

    # HOLD rows
    E = pd.read_parquet(f"{H}/../xibli_v1/data/events.parquet", columns=["ticker", "d", "kind", "age"]); E = E[E.kind == "hold"]
    hr = rows(E.ticker, E.d); log("hold", len(E), "unmatched", int((hr < 0).sum()))
    hr = np.unique(hr[hr >= 0]); is_hold = np.zeros(n, bool); is_hold[hr] = True

    # Edge fires
    F = pd.concat([pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"), pd.read_parquet(f"{RO}/edge_hist_v2/fires.parquet")])
    nf = len(F); F = F.drop_duplicates(["setup", "ticker", "d"]); log("fires", nf, "after dedup", len(F))
    F["f"] = rows(F.ticker, F.d); log("fires unmatched", int((F.f < 0).sum()), f"({(F.f < 0).mean()*100:.2f} %)")
    F = F[F.f >= 0]
    is_edge = np.zeros(n, bool); is_edge[F.f.to_numpy()] = True

    def last_before(mark):                               # last marked row <= i-1 in the same chain (−1 if none)
        idx = np.where(mark, np.arange(n), -1); lm = np.maximum.accumulate(idx)
        prev = np.r_[-1, lm[:-1]]
        return np.where((prev >= 0) & (tcode[np.maximum(prev, 0)] == tcode), prev, -1)

    # H1: HOLD → Edge
    lh = last_before(is_hold)
    f = F.f.to_numpy()
    ok = (base_r0[f] >= 0) & (age[f] >= 7) & ~is_hold[f]
    lagh = np.where(lh[f] >= 0, f - lh[f], 10**6)
    arm = (lagh <= LAG) & (lh[f] > base_r0[f])           # the HOLD is inside the same live base
    H1 = pd.DataFrame({"setup": F.setup.to_numpy(), "ticker": F.ticker.to_numpy(), "d": F.d.astype(str).to_numpy(),
                       "arm": arm, "lag": np.where(arm, lagh, np.nan), "age": age[f],
                       "agebin": np.digitize(age[f], [16, 31])})[ok]
    H1.to_parquet(f"{H}/data/h1.parquet", index=False)
    log("H1 rows", len(H1), "arm", int(H1.arm.sum()), "unique ticker-days", H1.drop_duplicates(["ticker", "d"]).shape[0],
        "arm ticker-days", H1[H1.arm].drop_duplicates(["ticker", "d"]).shape[0])

    # H2: Edge → HOLD
    le = last_before(is_edge)
    h = hr[~is_edge[hr]]
    lage = np.where(le[h] >= 0, h - le[h], 10**6); arm2 = lage <= LAG
    # distinct setups on bars h-20..h-1 (only for arm rows)
    Fs = F[["f", "setup"]]; byrow = Fs.groupby("f").setup.apply(lambda s: set(s)).to_dict()
    nset = np.zeros(len(h), np.int16)
    for j in np.flatnonzero(arm2):
        s = set()
        for q in range(h[j] - LAG, h[j]):
            if q >= 0 and tcode[q] == tcode[h[j]] and q in byrow:
                s |= byrow[q]
        nset[j] = len(s)
    H2 = pd.DataFrame({"ticker": tk[h], "d": B.d.to_numpy()[h], "arm": arm2, "lag": np.where(arm2, lage, np.nan),
                       "n_setups": nset, "age": age[h], "agebin": np.digitize(age[h], [16, 31])})
    H2.to_parquet(f"{H}/data/h2.parquet", index=False)
    log("H2 rows", len(H2), "arm", int(H2.arm.sum()), "same-bar edge HOLDs dropped", int(is_edge[hr].sum()),
        "HOLD age<0 (not live?)", int((H2.age < 0).sum()))
    log("done")
