"""VOLUME_CLOCK_CONE_V1 features — causal, NO outcomes. Frame = Book21's stitched frame (same rows, sorted ticker, d).
Per bar t (same chain ticker):
  r_t = ln(c_t / c_{t-1});  q_t = clip(V_t / mean(V_{t-50..t-1}), 0.05, 20)  (≥ 40 valid volumes)
  y_t = r_t / sqrt(q_t)   (return per square-root of market time — Clark's clock, dτ = q)
  anchor a = t − 60;  σ_cal(a) = RMS r over [a−99, a],  σ_τ(a) = RMS y over [a−99, a]  (≥ 60 valid, |r| < 0.4)
  Δx = ln(c_t / c_a);  τ60 = Σ_{(a, t]} q;  z_cal = Δx / (σ_cal √60);  z_tau = Δx / (σ_τ √τ60)
  rho = z_tau / z_cal = (σ_cal / σ_τ) · √(60 / τ60)  — QUIET (high rho: the move used little market time) vs LOUD (low rho)
  seam guard: no |r| ≥ 0.4 inside (a, t]
Events (transition + 20-bar cooldown per ticker):
  ev_up: z_cal_t ≥ +1.5 and z_cal_{t-1} < +1.5;  ev_dn: z_cal_t ≤ −1.5 and z_cal_{t-1} > −1.5
Writes data/features.parquet (events only + their features) — ticker, sym, d, side, z_cal, z_tau, rho, relvol60 (= τ60 / 60).
"""
import os, time
import numpy as np, pandas as pd

H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"


def wsum(S, i, w, pos):
    """sum over the w bars ending at i (same ticker) from a global cumsum S (S[0] = 0, S[k] = sum of first k)."""
    out = np.full(len(i), np.nan)
    ok = pos >= w - 1
    out[ok] = S[i[ok] + 1] - S[i[ok] + 1 - w]
    return out


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "sym", "d", "close", "volume"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    n = len(B)
    tk = B.ticker.to_numpy(); c = B.close.to_numpy(float); V = B.volume.to_numpy(float)
    first = np.r_[True, tk[1:] != tk[:-1]]
    start = np.maximum.accumulate(np.where(first, np.arange(n), 0))
    pos = np.arange(n) - start
    idx = np.arange(n)
    lc = np.log(np.maximum(c, 1e-9))
    r = np.r_[np.nan, np.diff(lc)]; r[first] = np.nan
    vv = np.isfinite(V) & (V > 0)
    cs = lambda x: np.r_[0.0, np.cumsum(x)]
    SV, SVc = cs(np.where(vv, V, 0.0)), cs(vv.astype(float))
    # previous 50 bars (t-50 .. t-1) = window of 50 ending at t-1
    prev = idx - 1
    vsum = np.full(n, np.nan); vcnt = np.full(n, np.nan)
    okp = pos >= 50
    vsum[okp] = SV[prev[okp] + 1] - SV[prev[okp] + 1 - 50]; vcnt[okp] = SVc[prev[okp] + 1] - SVc[prev[okp] + 1 - 50]
    vbar = np.where(vcnt >= 40, vsum / np.maximum(vcnt, 1), np.nan)
    q = np.clip(np.where(vv, V, np.nan) / vbar, 0.05, 20)
    rv = np.isfinite(r) & (np.abs(r) < 0.4)
    y = np.where(rv & np.isfinite(q), r / np.sqrt(q), np.nan)
    yv = np.isfinite(y)
    Sr2, Src = cs(np.where(rv, r * r, 0.0)), cs(rv.astype(float))
    Sy2, Syc = cs(np.where(yv, y * y, 0.0)), cs(yv.astype(float))
    ms_r = wsum(Sr2, idx, 100, pos) / wsum(Src, idx, 100, pos); ms_r[wsum(Src, idx, 100, pos) < 60] = np.nan
    ms_y = wsum(Sy2, idx, 100, pos) / wsum(Syc, idx, 100, pos); ms_y[wsum(Syc, idx, 100, pos) < 60] = np.nan
    qv = np.isfinite(q)
    Sq, Sqc = cs(np.where(qv, q, 0.0)), cs(qv.astype(float))
    seam = np.isfinite(r) & (np.abs(r) >= 0.4)
    Ss = cs(seam.astype(float))
    tau60 = wsum(Sq, idx, 60, pos); qcnt = wsum(Sqc, idx, 60, pos); nseam = wsum(Ss, idx, 60, pos)
    a = idx - 60
    okA = pos >= 60
    s_cal = np.full(n, np.nan); s_tau = np.full(n, np.nan); dx = np.full(n, np.nan)
    s_cal[okA] = np.sqrt(ms_r[a[okA]]); s_tau[okA] = np.sqrt(ms_y[a[okA]]); dx[okA] = lc[okA] - lc[a[okA]]
    good = okA & (qcnt == 60) & (nseam == 0) & np.isfinite(s_cal) & np.isfinite(s_tau) & (s_cal > 0) & (s_tau > 0)
    z_cal = np.where(good, dx / (s_cal * np.sqrt(60)), np.nan)
    z_tau = np.where(good, dx / (s_tau * np.sqrt(np.maximum(tau60, 1e-9))), np.nan)
    rho = np.where(good, (s_cal / s_tau) * np.sqrt(60 / np.maximum(tau60, 1e-9)), np.nan)
    zprev = np.r_[np.nan, z_cal[:-1]]; zprev[first] = np.nan
    up = np.isfinite(z_cal) & np.isfinite(zprev) & (z_cal >= 1.5) & (zprev < 1.5)
    dn = np.isfinite(z_cal) & np.isfinite(zprev) & (z_cal <= -1.5) & (zprev > -1.5)
    keep = []
    for side, cand in ((1, np.flatnonzero(up)), (-1, np.flatnonzero(dn))):
        last = {}
        for i in cand:                                   # 20-bar cooldown per ticker (causal: depends only on earlier events)
            s0 = start[i]
            if s0 in last and i - last[s0] <= 20:
                continue
            last[s0] = i; keep.append((i, side))
    keep.sort()
    ii = np.array([k for k, _ in keep], np.int64); sd = np.array([s for _, s in keep], np.int8)
    F = pd.DataFrame({"row": ii, "ticker": tk[ii], "sym": B.sym.to_numpy()[ii], "d": B.d.astype(str).to_numpy()[ii], "side": sd,
                      "z_cal": z_cal[ii], "z_tau": z_tau[ii], "rho": rho[ii], "relvol60": tau60[ii] / 60})
    F.to_parquet(os.path.join(H, "data", "features.parquet"), index=False)
    print(f"rows {n:,}; up events {int((sd == 1).sum()):,}, down events {int((sd == -1).sum()):,}; "
          f"rho median {np.nanmedian(F.rho):.3f}, corr(rho, 1/sqrt(relvol60)) {np.corrcoef(F.rho, 1 / np.sqrt(F.relvol60))[0, 1]:.3f} ({time.time() - t0:.0f}s)")
