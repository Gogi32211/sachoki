"""RESID_MOM_V1 — residual momentum (Blitz, Huij & Martens 2011 style) on the stitched 1D frame. NO outcomes read (bars <= t only).
Per chain: daily log returns r; benchmarks = SPY and the sector ETF (data/sector_map.json → XLK/XLV/XLF/XLI/XLB/XLY/XLP/XLE/XLU,
SPY when unknown — the same mapping as the lake's C:rs; ETF closes from massive grouped_daily_1d). For a formation window of L daily
returns ending at t−21 (skip the last month): no-intercept OLS r = b·m + c·s + e over those L returns (one regressor when the sector ETF
is SPY); RM = mean(e) / (sd(e) / √L)  (a t-stat of the idiosyncratic drift); raw = close[t−21] / close[t−21−L] − 1.
Windows: 12-1 L = 230 · 6-1 L = 105 · 3-1 L = 42. Sampled on every 5th date of the global calendar → data/rm.parquet."""
import os, sys, json, glob, gzip, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
WINS = {"12": 230, "6": 105, "3": 42}; SKIP = 21
ETF = ["SPY", "XLK", "XLV", "XLF", "XLI", "XLB", "XLY", "XLP", "XLE", "XLU"]
S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB",
       "Consumer Discretionary": "XLY", "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU"}


def roll(x, L):
    return pd.Series(x).rolling(L, min_periods=L).sum().to_numpy()


if __name__ == "__main__":
    t0 = time.time()
    px = {e: {} for e in ETF}
    for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
        dd = os.path.basename(p)[:10]
        for r in json.load(gzip.open(p)):
            if r["T"] in px:
                px[r["T"]][dd] = r["c"]
    PX = pd.DataFrame(px).sort_index(); LR = np.log(PX).diff()
    print("ETF days", len(PX), PX.index.min(), PX.index.max(), f"[{time.time()-t0:.0f}s]", flush=True)
    smap = json.load(open(os.path.join(ROOT, "data", "sector_map.json")))
    B = pd.read_parquet(STITCHED, columns=["ticker", "sym", "d", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    cal = np.sort(B.d.unique()); keep = set(cal[::5])
    out = []
    for k, (tk, g) in enumerate(B.groupby("ticker", sort=False)):
        if len(g) < 280:
            continue
        c = g.close.to_numpy(float); d = g.d.to_numpy()
        etf = S2E.get(smap.get(str(g.sym.iloc[-1]).split("~")[0], ""), "SPY")
        r = np.r_[np.nan, np.diff(np.log(np.where(c > 0, c, np.nan)))]
        m = LR["SPY"].reindex(d).to_numpy(float); s = LR[etf].reindex(d).to_numpy(float)
        one = etf == "SPY"
        sel = np.fromiter((x in keep for x in d), bool, len(d))
        cols = {"ticker": tk, "d": d[sel], "etf": etf}
        for nm, L in WINS.items():
            Sr, Sm, Ss = roll(r, L), roll(m, L), roll(s, L)
            Srr, Smm, Sss = roll(r * r, L), roll(m * m, L), roll(s * s, L)
            Smr, Ssr, Sms = roll(m * r, L), roll(s * r, L), roll(m * s, L)
            if one:
                b = Smr / Smm; cc = np.zeros_like(b)
            else:
                det = Smm * Sss - Sms * Sms
                b = (Smr * Sss - Ssr * Sms) / det; cc = (Ssr * Smm - Smr * Sms) / det
            Se = Sr - b * Sm - cc * Ss
            See = Srr - 2 * b * Smr - 2 * cc * Ssr + b * b * Smm + cc * cc * Sss + 2 * b * cc * Sms
            mu = Se / L; var = np.maximum(See / L - mu * mu, 0)
            rm = np.where(var > 0, mu / np.sqrt(var / L), np.nan)
            rm_t = np.full(len(c), np.nan); rm_t[SKIP:] = rm[:-SKIP]                      # window ends at t − 21
            raw = np.full(len(c), np.nan); raw[SKIP + L:] = c[L:-SKIP] / c[:-SKIP - L] - 1
            cols[f"RM{nm}"] = rm_t[sel].astype("float32"); cols[f"raw{nm}"] = raw[sel].astype("float32")
        out.append(pd.DataFrame(cols))
        if k % 4000 == 0:
            print(k, f"[{time.time()-t0:.0f}s]", flush=True)
    R = pd.concat(out, ignore_index=True)
    R = R[np.isfinite(R.RM12) & np.isfinite(R.raw12)]
    R.to_parquet(f"{H}/data/rm.parquet", index=False)
    from scipy.stats import spearmanr
    sm = R.sample(min(len(R), 500000), random_state=1)
    print("rows", len(R), "dates", R.d.nunique(), "etf share non-SPY", round(float((R.etf != "SPY").mean()), 3),
          "rho(RM12, raw12)", round(float(spearmanr(sm.RM12, sm.raw12).correlation), 3),
          "rho(RM6, raw6)", round(float(spearmanr(sm.RM6, sm.raw6, nan_policy='omit').correlation), 3),
          "rho(RM12, RM3)", round(float(spearmanr(sm.RM12, sm.RM3, nan_policy='omit').correlation), 3), f"[{time.time()-t0:.0f}s]", flush=True)
