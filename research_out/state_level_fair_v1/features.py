"""Daily LEVEL features for the external common cohort (SPEC.md). Writes level.parquet (ticker, ts, lvl_lo, dist_lo, lvl_hi, dist_hi) + check."""
import duckdb, numpy as np, pandas as pd, json
B = "/Users/sachoki/Documents/ChatGPT/Goga/hourly_daily_common_link"
H = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"; P = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
coh = pd.concat([pd.read_parquet(f"{B}/{p}.parquet", columns=["ticker", "ts", "low", "high", "lo_d_low", "hi_d_high"]).assign(per=p)
                 for p in ["fit", "test1", "test2"]], ignore_index=True)
T = sorted(coh.ticker.unique()); q = ",".join("'" + t.replace("'", "''") + "'" for t in T)
c = duckdb.connect(); c.execute(f"ATTACH '{H}' AS h (READ_ONLY)"); c.execute(f"ATTACH '{P}' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] k, high hi, low lo"
X = c.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe <> 'index' AND date <= '2021-12-31' AND ticker IN ({q})
     QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1
   UNION ALL SELECT {SEL} FROM p.bars WHERE universe <> 'index' AND date >= '2022-01-01' AND ticker IN ({q})
     QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1) ORDER BY ticker, k""").fetchdf()
tk = X.ticker.to_numpy(); n = len(X); print("bars", n, "tickers", len(T), flush=True)
def same(s): return np.r_[tk[s:] == tk[:-s], np.zeros(s, bool)] if s > 0 else np.r_[np.zeros(-s, bool), tk[-s:] == tk[:s]]
def sh(a, s):
    o = np.full(n, np.nan)
    if s > 0: o[:n - s] = a[s:]
    else: o[-s:] = a[:n + s]
    o[~same(s)] = np.nan; return o
out = {"ticker": tk, "ts": pd.to_datetime(X.k).to_numpy()}; chk = {}
for side, v, hi in [("lo", X.lo.to_numpy(float), False), ("hi", X.hi.to_numpy(float), True)]:
    agg = np.fmax if hi else np.fmin
    full = np.ones(n, bool); w = v.copy(); left3 = np.full(n, np.nan); leftok = np.ones(n, bool)
    for s in (-3, -2, -1, 1, 2, 3):
        full &= same(s); w = agg(w, sh(v, s))
    for s in (-3, -2, -1):
        leftok &= same(s); left3 = agg(left3, sh(v, s))
    isP = full & (v == w)
    conf = np.maximum.accumulate(np.where(isP, np.arange(n), -1)); c3 = np.r_[[-1] * 3, conf[:-3]]
    ok = c3 >= 0; ok[ok] = tk[c3[ok]] == tk[np.flatnonzero(ok)]
    ref = np.where(ok, v[np.maximum(c3, 0)], np.nan)
    beyond = (v > left3) if hi else (v < left3)
    ext = (v > ref) if hi else (v < ref); inner = (v < ref) if hi else (v > ref)
    lvl = np.full(n, 255, np.uint8)
    lvl[leftok & ~beyond & (v != left3)] = 0; lvl[leftok & (v == left3)] = 4
    b = leftok & beyond
    lvl[b & ext] = 1; lvl[b & (v == ref)] = 2; lvl[b & inner] = 3; lvl[b & np.isnan(ref)] = 5
    out[f"lvl_{side}"] = lvl; out[f"dist_{side}"] = (v / ref - 1).astype(np.float32)
    # validation-only label (future bars): 1 extreme, 2 inner, 3 equal, 4 first, 0 none (= build_state encoding)
    idx = np.flatnonzero(isP); pv = np.r_[np.nan, v[idx][:-1]]; pv[np.r_[True, tk[idx][1:] != tk[idx][:-1]]] = np.nan
    e = (v[idx] > pv) if hi else (v[idx] < pv)
    lab = np.zeros(n, np.uint8); lab[idx] = np.where(~np.isfinite(pv) | (pv <= 0), 4, np.where(v[idx] == pv, 3, np.where(e, 1, 2)))
    chk[f"lab_{side}"] = lab; chk[f"raw_{side}"] = v
L = pd.DataFrame({**out, **chk})
M = coh.merge(L, on=["ticker", "ts"], how="left", validate="one_to_one")
res = {"rows": len(M), "unmatched": int(M.lvl_lo.isna().sum()),
       "low_label_agree": float((M.low == M.lab_lo).mean()), "high_label_agree": float((M.high == M.lab_hi).mean()),
       "d_low_equal": float(np.isclose(M.lo_d_low, M.raw_lo, rtol=0, atol=1e-6).mean()), "d_high_equal": float(np.isclose(M.hi_d_high, M.raw_hi, rtol=0, atol=1e-6).mean())}
for side, col in [("lo", "low"), ("hi", "high")]:
    res[f"{col}_label_x_lvl"] = pd.crosstab(M[col], M[f"lvl_{side}"]).to_dict()
print(json.dumps(res, indent=1, default=str))
json.dump(res, open("features_check.json", "w"), indent=1, default=str)
assert res["unmatched"] == 0 and res["low_label_agree"] >= .995 and res["high_label_agree"] >= .995, "STOP: label check failed"
M[["ticker", "ts", "lvl_lo", "dist_lo", "lvl_hi", "dist_hi"]].to_parquet("level.parquet", index=False); print("written level.parquet")
