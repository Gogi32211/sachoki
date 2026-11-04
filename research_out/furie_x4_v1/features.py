"""FURIE_X4_V1 — point-in-time FURIE 12 · 32 · 64 · 128 state of every bar of the stitched 20-year 1D frame (SPEC.md).
NO outcomes are read. Per bar t the four formulas are fitted to the closes t−n+1 .. t only (backend/furie.py, same bases,
same family rule, same BIC choice, same rounding); kept: end slope sign of each fitted curve and the last bar's σ.
Parity: asserted equal to furie.describe on sample tickers before the run."""
import os, sys, time
import numpy as np, pandas as pd
from multiprocessing import Pool
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import furie
from furie import _sets, _fit, _bic, _allowed, PARAMS, SCALES, describe, _inter4
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"


def fast(c, N):
    """(slope %/bar rounded 2, z rounded 1) per bar, NaN where the window is not full — identical to describe()."""
    n = len(c); sl = np.full(n, np.nan); z = np.full(n, np.nan)
    if n < N:
        return sl, z
    _FULL, _, _ = _sets(N)
    W = np.lib.stride_tricks.sliding_window_view(c, N)
    ok = np.isfinite(W).all(1) & (W > 0).all(1)
    if not ok.any():
        return sl, z
    Y = 100 * np.log(W[ok]); idx = np.flatnonzero(ok) + N - 1
    sel = _allowed(N); full = _fit(Y, {f: _FULL[f] for f in sel})
    best = np.vstack([_bic(full[f][0], N, PARAMS[f]) for f in sel]).argmin(0)
    S = np.zeros(len(Y)); Z = np.zeros(len(Y))
    for fi, f in enumerate(sel):
        m = best == fi
        if not m.any():
            continue
        rss, cf, gi = full[f]
        for g in np.unique(gi[m]):
            mm = m & (gi == g); X = _FULL[f][g][1]
            last = cf[mm] @ X[-1]; prev = cf[mm] @ X[-2]
            S[mm] = last - prev
            rms = np.sqrt(rss[mm] / N); res = Y[mm, -1] - last
            Z[mm] = np.where(rms > 0, res / np.where(rms > 0, rms, 1), 0.0)
    sl[idx] = np.round(S, 2); z[idx] = np.round(Z, 1)
    return sl, z


def run(args):
    tk, d, c = args
    out = {"ticker": tk, "d": d}
    for N, pre in SCALES.items():
        s, z = fast(c, N); out[f"s{N}"] = s.astype(np.float32); out[f"z{N}"] = z.astype(np.float32)
    df = pd.DataFrame(out)
    df = df[np.isfinite(df[[f"s{N}" for N in SCALES] + [f"z{N}" for N in SCALES]]).all(1)]
    return df


def parity(B):
    rng = np.random.default_rng(7); tks = rng.choice(B.ticker.unique(), 4, replace=False)
    for tk in tks:
        g = B[B.ticker == tk]; c = g.close.to_numpy(float)[-700:]
        ref = {N: describe(c, N) for N in SCALES}
        for N in SCALES:
            s, z = fast(c, N)
            for i, r in enumerate(ref[N]):
                if r is None:
                    assert not np.isfinite(s[i]); continue
                assert abs(r["fu_sl"] - s[i]) < 1e-9 and abs(r["fu_z"] - z[i]) < 1e-9, (tk, N, i, r["fu_sl"], s[i], r["fu_z"], z[i])
    print("parity ok", list(tks), flush=True)


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    print("frame", len(B), B.ticker.nunique(), f"[{time.time()-t0:.0f}s]", flush=True)
    parity(B)
    jobs = [(tk, g.d.to_numpy(), g.close.to_numpy(float)) for tk, g in B.groupby("ticker", sort=False)]
    del B
    parts = []
    with Pool(4) as P:
        for k, df in enumerate(P.imap_unordered(run, jobs, chunksize=8)):
            parts.append(df)
            if k % 1000 == 0:
                print(k, len(jobs), f"[{time.time()-t0:.0f}s]", flush=True)
    F = pd.concat(parts, ignore_index=True)
    ar = lambda x: np.where(np.abs(x) < 0.05, "→", np.where(x > 0, "↑", "↓"))
    F["dir"] = pd.Series(ar(F.s12.to_numpy())) + ar(F.s32.to_numpy()) + ar(F.s64.to_numpy()) + ar(F.s128.to_numpy())
    zs = F[[f"z{N}" for N in SCALES]].to_numpy()
    F["hi"] = (zs >= 2).sum(1).astype(np.int8); F["lo"] = (zs <= -2).sum(1).astype(np.int8)
    F["dir"] = F.dir.astype("category")
    F.to_parquet(f"{H}/data/furie4.parquet", index=False)
    print("rows", len(F), "dir top", F.dir.value_counts().head(6).to_dict(), "hi>=3", int((F.hi >= 3).sum()), "lo>=3", int((F.lo >= 3).sum()),
          "uudd", int((F.dir == "↑↑↓↓").sum()), f"[{time.time()-t0:.0f}s]", flush=True)
