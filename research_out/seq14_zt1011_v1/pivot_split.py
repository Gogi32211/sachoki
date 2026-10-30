"""Descriptive follow-up (user 2026-10-30 "LL mosdevs tu HL?"): type of the first 3-3 pivot within 5 bars after SEQ14 onsets vs control.
Same features/onsets as run.py, on liquid full windows (Stage A universe); no outcome, no ledger entry."""
import os, json, numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); W14 = 14
con = duckdb.connect(); con.execute("SET memory_limit='7GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, close cl, avg_vol_20d av, rsi_14 rsi, swing_type_3 sw"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-09-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) ORDER BY ticker, d""").fetchdf()
N = len(X); TID = pd.factorize(X.ticker)[0]; DD = X.d.to_numpy()
code = X.code.map({"Z11": 1, "Z10": 2, "T10": 3, "T11": 4}).fillna(0).astype(np.int8).to_numpy(); side = np.where(code == 0, 0, np.where(code <= 2, 1, 2))
sw3 = X.sw.map({"LL": 1, "HL": 2, "HH": 3, "LH": 4}).fillna(0).astype(np.int8).to_numpy(); rsi = X.rsi.to_numpy(float)
liq = (X.cl.to_numpy(float) >= 8) & (X.cl.to_numpy(float) * X.av.to_numpy(float) >= 3e6); del X
def same(k): m = np.zeros(N, bool); m[k:] = TID[k:] == TID[:-k]; return m
isQ = code > 0; n4 = isQ.astype(np.int16).copy(); cnt = {c: (code == c).astype(np.int16) for c in (1, 2, 3, 4)}; full = np.ones(N, bool)
for k in range(1, W14):
    s = same(k); full &= s; n4[k:] += np.where(s[k:], isQ[:-k], 0)
    for c in cnt: cnt[c][k:] += np.where(s[k:], code[:-k] == c, 0).astype(np.int16)
rep = np.max(np.stack(list(cnt.values())), axis=0)
pos = np.where(isQ, np.arange(N), -1); prevQ = np.r_[-1, np.maximum.accumulate(pos)[:-1]]
okp = isQ & (prevQ >= 0); okp[okp] &= TID[prevQ[okp]] == TID[okp]; flip = np.zeros(N, bool); flip[okp] = side[prevQ[okp]] != side[okp]
swc = np.zeros(N, np.int16)
for k in range(0, W14 - 1):
    j_ok = np.zeros(N, bool)
    if k == 0: j_ok = flip & (np.arange(N) - 13 <= prevQ)
    else: j_ok[k:] = flip[:N - k] & ((np.arange(k, N) - 13) <= prevQ[:N - k]) & same(k)[k:]
    swc += j_ok
U = liq & full & (DD >= "2004-01-02")
def onset(cond):
    prev = np.r_[False, cond[:-1]] & same(1); idx = np.flatnonzero(cond & ~prev); keep = np.zeros(N, bool); lt, li = -1, -10**9
    for i in idx:
        if TID[i] == lt and i - li < W14: continue
        keep[i] = True; lt, li = TID[i], i
    return keep
# first pivot within the next 5 rows (same ticker): type 1-4, 0 = none; also any LL / HL / HH / LH within 5
first = np.zeros(N, np.int8); anyt = {t: np.zeros(N, bool) for t in (1, 2, 3, 4)}
for k in range(5, 0, -1):
    s = np.zeros(N, bool); s[:-k] = TID[:-k] == TID[k:]; v = np.zeros(N, np.int8); v[:-k] = sw3[k:]; v = np.where(s, v, 0)
    first = np.where(v > 0, v, first)
    for t in anyt: anyt[t] |= v == t
ERA = np.select([DD < "2013-01-01", DD < "2022-01-01"], ["2004-12", "2013-21"], "2022-26")
zone = np.select([rsi < 30, rsi < 50, rsi < 70], ["<30", "30-50", "50-70"], ">=70")
GR = {"control n4<=1": U & (n4 <= 1), "H1 n4>=4": onset(n4 >= 4) & U, "H2 rep>=3": onset(rep >= 3) & U, "H3 sw>=3": onset(swc >= 3) & U}
NM = {0: "none", 1: "LL", 2: "HL", 3: "HH", 4: "LH"}
def stats(m):
    f = pd.Series(first[m]).map(NM).value_counts(normalize=True)
    return {"n": int(m.sum()), "first_pivot": {k: round(float(f.get(k, 0)), 4) for k in ("LL", "HL", "HH", "LH", "none")},
            "any_within5": {NM[t]: round(float(anyt[t][m].mean()), 4) for t in anyt},
            "LL_share_of_lows": round(float(anyt[1][m].sum() / max(anyt[1][m].sum() + anyt[2][m].sum(), 1)), 4),
            "HH_share_of_highs": round(float(anyt[3][m].sum() / max(anyt[3][m].sum() + anyt[4][m].sum(), 1)), 4)}
out = {"all_2004_26": {g: stats(m) for g, m in GR.items()},
       "by_era": {e: {g: stats(m & (ERA == e)) for g, m in GR.items()} for e in ("2004-12", "2013-21", "2022-26")},
       "by_rsi_zone": {z: {g: stats(m & (zone == z)) for g, m in GR.items()} for z in ("<30", "30-50", "50-70", ">=70")}}
json.dump(out, open(f"{H}/PIVOT_SPLIT.json", "w"), indent=1)
for g, s in out["all_2004_26"].items(): print(g, s)
for e in out["by_era"]: print(e, {g: (s["first_pivot"], s["LL_share_of_lows"], s["HH_share_of_highs"]) for g, s in out["by_era"][e].items()})
for z in out["by_rsi_zone"]: print(z, {g: (s["n"], s["first_pivot"]["LL"], s["first_pivot"]["HL"], s["first_pivot"]["HH"], s["first_pivot"]["LH"]) for g, s in out["by_rsi_zone"][z].items()})
