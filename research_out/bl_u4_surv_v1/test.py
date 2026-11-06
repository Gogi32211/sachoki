"""BL_U4_SURV_V1 — sealed holdout read. usage: backend/.venv/bin/python research_out/bl_u4_surv_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
from book2 import trail_v2, S_                                                 # noqa: E402
SURV = "/Volumes/QUANT_RESEARCH/source_data/surv_1d/studio_analytics_surv.duckdb"
LAKE_BARS = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
CUT5 = 0.04695691949027465
B = duckdb.connect(SURV, read_only=True).execute("""select ticker, cast(date as varchar) d, open, high, low, close, atr_14, avg_vol_20d,
      coalesce(sig_blue,0)::int blue, coalesce(u_sig,'') u from bars where universe='surv'
      qualify row_number() over (partition by ticker, date order by ticker) = 1 order by ticker, date""").fetchdf()
B["d"] = B.d.str[:10]
lake = duckdb.sql(f"select distinct sym ticker, d from '{LAKE_BARS}' where d >= '2022-01-01'").df()
B["in_lake"] = pd.MultiIndex.from_frame(B[["ticker", "d"]]).isin(pd.MultiIndex.from_frame(lake[["ticker", "d"]]))
tk = B.ticker.to_numpy(); n = len(B); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts).astype(np.int64); pos = np.arange(n) - np.repeat(starts, ends - starts)
o, h, l, c = (B[x].to_numpy(float) for x in ("open", "high", "low", "close")); atrp = B.atr_14.to_numpy(float) / c
g = B.groupby("ticker", sort=False)
blue = B.blue.to_numpy() == 1; u4 = (B.u.to_numpy() == "U4")
def any_lag(x, a, b):                                                          # x fired on any of t-b .. t-a (same series)
    out = np.zeros(n, bool)
    for k in range(a, b + 1):
        s = np.r_[np.zeros(k, bool), x[:-k]] if k else x.copy(); s &= (pos >= k); out |= s
    return out
code = any_lag(blue, 8, 10) & any_lag(u4, 4, 6)
q5 = atrp > CUT5
elig = (c >= 8) & (c * B.avg_vol_20d.to_numpy(float) >= 3e6) & (atrp > 0) & (pos >= 200) & (np.arange(n) + 1 < ends_of) & ~B.in_lake.to_numpy()
idx = np.flatnonzero(elig)
r60, _ = trail_v2(o, h, l, c, atrp, idx.astype(np.int64), ends_of, S_)
B60 = np.full(n, np.nan); B60[idx] = r60 * 100
j10 = np.minimum(idx + 10, ends_of[idx] - 1); H10 = np.full(n, np.nan); H10[idx] = (c[j10] / o[idx + 1] - 1 - 2 * S_) * 100
D = B.d.to_numpy()
def delta(y, arm, base, nb=5000):
    a, b = arm & np.isfinite(y), base & np.isfinite(y)
    days = np.unique(np.r_[D[a], D[b]]); ia, ib = np.searchsorted(days, D[a]), np.searchsorted(days, D[b])
    sa, wa = np.bincount(ia, y[a], len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, y[b], len(days)), np.bincount(ib, None, len(days)).astype(float)
    dl = sa.sum() / wa.sum() - sb.sum() / wb.sum(); rng = np.random.default_rng(20261124); bs = np.empty(nb)
    for i in range(nb):
        ix = rng.integers(0, len(days), len(days)); bs[i] = sa[ix].sum() / max(wa[ix].sum(), 1e-9) - sb[ix].sum() / max(wb[ix].sum(), 1e-9)
    yrs = {yy: round(float(np.nanmean(y[a & (B.d.str[:4].to_numpy() == yy)]) - np.nanmean(y[b & (B.d.str[:4].to_numpy() == yy)])), 2)
           for yy in sorted(set(B.d.str[:4][a]))}
    return {"delta": round(float(dl), 3), "p_day": round(float((1 + (bs <= 0).sum()) / (1 + nb)), 4), "n": int(a.sum()), "days": int(len(np.unique(D[a]))),
            "tickers": int(len(np.unique(tk[a]))), "arm_mean": round(float(np.nanmean(y[a])), 3), "base_mean": round(float(np.nanmean(y[b])), 3),
            "arm_median": round(float(np.nanmedian(y[a])), 3), "base_median": round(float(np.nanmedian(y[b])), 3), "years": yrs}
E = np.zeros(n, bool); E[idx] = True
arm, base = E & code & q5, E & q5 & ~code
res = {"seal": SEAL, "rows": n, "tickers": int(B.ticker.nunique()), "rows_in_lake_dropped": int(B.in_lake.sum()), "eligible": int(E.sum()),
       "H1_h10": delta(H10, arm, base), "H2_B60": delta(B60, arm, base),
       "desc_no_atr_h10": delta(H10, E & code, E & ~code), "desc_no_atr_B60": delta(B60, E & code, E & ~code)}
h1, h2 = res["H1_h10"]["delta"], res["H2_B60"]["delta"]
res["verdict"] = "HOLDS" if (h1 >= 0.3 and h2 > 0) else ("FAILS" if h1 <= 0 else "INCONCLUSIVE")
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1); print(json.dumps(res, indent=1))
