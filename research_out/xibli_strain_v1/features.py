"""XIBLI_STRAIN_V1 — strain energy U of the price path (physics: U = ∫ M² / 2EI). NO outcomes read (bars <= t only).
For window N ∈ {20, 60, 120} ending at t: y = log close; neutral axis = OLS line of y on 0..N-1; e_i = residual / σ, σ = std of the
daily log returns inside the window (stiffness); U_N = mean(e²) / 2. ret_N = close_t / close_{t-N} − 1.
Sampled on every 5th trading date of the global calendar (same dates for every chain) → data/strain.parquet:
ticker, d, ret20, U20, ret60, U60, ret120, U120, atrp."""
import os, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
NS = (20, 60, 120)


def strain(y, N):
    n = len(y); i = np.arange(n, dtype=float)
    S1 = np.r_[0.0, np.cumsum(y)]; S2 = np.r_[0.0, np.cumsum(y * y)]; SI = np.r_[0.0, np.cumsum(i * y)]
    U = np.full(n, np.nan)
    if n < N + 1:
        return U
    t = np.arange(N - 1, n); s = t - N + 1
    sy = S1[t + 1] - S1[s]; syy = S2[t + 1] - S2[s]; sky = (SI[t + 1] - SI[s]) - s * sy
    mx, vx = (N - 1) / 2.0, (N * N - 1) / 12.0
    cov = sky / N - mx * sy / N; vy = syy / N - (sy / N) ** 2
    rv = np.maximum(vy - cov * cov / vx, 0.0)
    sig = pd.Series(np.r_[np.nan, np.diff(y)]).rolling(N - 1, min_periods=N - 1).std(ddof=0).to_numpy()[t]
    U[t] = np.where(sig > 0, rv / (sig * sig) / 2.0, np.nan)
    return U


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "close", "atr_14"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    cal = np.sort(B.d.unique()); keep = set(cal[::5])
    out = []
    for k, (tk, g) in enumerate(B.groupby("ticker", sort=False)):
        c = g.close.to_numpy(float)
        if len(c) < 130 or not (c > 0).all():
            c = np.where(c > 0, c, np.nan)
            if np.isnan(c).any() or len(c) < 130:
                continue
        y = np.log(c); d = g.d.to_numpy(); m = np.fromiter((x in keep for x in d), bool, len(d))
        cols = {"ticker": tk, "d": d[m], "atrp": (g.atr_14.to_numpy(float) / c * 100)[m]}
        for N in NS:
            r = np.full(len(c), np.nan); r[N:] = c[N:] / c[:-N] - 1
            cols[f"ret{N}"] = r[m]; cols[f"U{N}"] = strain(y, N)[m]
        out.append(pd.DataFrame(cols))
        if k % 4000 == 0:
            print(k, f"[{time.time()-t0:.0f}s]", flush=True)
    S = pd.concat(out, ignore_index=True)
    S = S[np.isfinite(S.U60) & np.isfinite(S.ret60)]
    for c_ in S.columns:
        if S[c_].dtype == float:
            S[c_] = S[c_].astype("float32")
    S.to_parquet(f"{H}/data/strain.parquet", index=False)
    from scipy.stats import spearmanr
    sm = S.sample(min(len(S), 500000), random_state=1)
    print("rows", len(S), "dates", S.d.nunique(), "U60 median", round(float(S.U60.median()), 3),
          "rho(U60,ret60)", round(float(spearmanr(sm.U60, sm.ret60).correlation), 3),
          "rho(U60,|ret60|)", round(float(spearmanr(sm.U60, sm.ret60.abs()).correlation), 3),
          "rho(U60,atrp)", round(float(spearmanr(sm.U60, sm.atrp, nan_policy='omit').correlation), 3), f"[{time.time()-t0:.0f}s]", flush=True)
