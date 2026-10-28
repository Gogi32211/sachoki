"""TZ7_CODES_1W_V1 — the 7-bar atlas on the 1W timeframe (descriptive only: no outcome columns, no verdict).
Same construction as research_out/tz7_codes_v1 (1D) and tz7_codes_1h_v1 (1H), on weekly bars:
  /Volumes/QUANT_RESEARCH/source_data/hist_1d/weekly/stitched_1w.duckdb (backend/hist_weekly_features.py): weekly bars aggregated
  from the stitched daily series (hist 1D ≤ 2021-12-31 + production 1D ≥ 2022-01-01), date = the Sunday before the week as in
  data/studio_1w.duckdb, every feature by the production code paths (parity with studio_1w 2023+: 99.8-100 % on every field).
Per bar the 8 atlas fields: TZ, suffix, body/wk, gap/rng, l5, volume, RSI bucket, L.
3-3 Williams pivots on the weekly series (a 1W pivot is known 3 weeks later; p+1..p+3 is hindsight); equal → LL / LH (app convention),
the tie flagged separately (low_eq / high_eq).
Liquid = close >= 8 and daily-equivalent dollar volume (mean weekly close·volume of the previous 10 weeks, ≥ 5, / 5) >= 3 M — causal.
Output: data/windows/part_*.parquet (ticker, ts, era, band, low_lab, high_lab, low_eq, high_eq, 56 uint8 codes), data/cats.json,
data/geometry_counts.json, data/meta.json — the layout of the 1H build, so export.py / export_L.py / export_eq.py read it the same way.
usage: backend/.venv/bin/python research_out/tz7_codes_1w_v1/build.py"""
import os, time, json, warnings
import numpy as np, pandas as pd, duckdb
warnings.filterwarnings("ignore")
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"; WD = f"{OUT}/windows"; os.makedirs(WD, exist_ok=True)
SRC = os.environ.get("W1_SRC", "/Volumes/QUANT_RESEARCH/source_data/hist_1d/weekly/stitched_1w.duckdb")
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
CODES = ["T1", "T1G", "T2", "T2G", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12",
         "Z1", "Z1G", "Z2", "Z2G", "Z3", "Z4", "Z5", "Z6", "Z7", "Z9", "Z10", "Z11", "Z12"]
NC = len(CODES); CI = {c: i for i, c in enumerate(CODES)}; POS = ["m3", "m2", "m1", "p0", "p1", "p2", "p3"]
FN = ["TZ", "suffix", "body/wk", "gap/rng", "l5", "volume", "RSI", "L"]
LMAIN = {"L12", "L46", "L25", "L3", "L34", "L5", "L2", "L4"}
CHUNK = 1500

c = duckdb.connect(SRC, read_only=True)
TICKERS = [r[0] for r in c.execute("SELECT DISTINCT ticker FROM bars ORDER BY 1").fetchall()]
log("tickers", len(TICKERS))
CATS = {f: [] for f in FN}; CATS["TZ"] = list(CODES); CIX = {f: {v: i for i, v in enumerate(CATS[f])} for f in FN}
GEO = {"n": np.zeros(NC, np.int64), **{k: np.zeros(NC, np.int64) for k in ("green", "ll_prev", "hh_prev", "gap_up", "gap_dn", "cl_up", "inside", "is_LL")}}
TOT = {"bars": 0, "liquid_windows": 0, "LL": 0, "HL": 0, "HH": 0, "LH": 0, "LL_equal": 0, "LH_equal": 0, "first": "9999", "last": "0000"}


def enc(f, vals):
    d = CIX[f]
    for v in pd.unique(vals):
        if v not in d:
            assert len(CATS[f]) < 255, f; d[v] = len(CATS[f]); CATS[f].append(v)
    return pd.Series(vals).map(d).to_numpy(np.uint8)


for ci0 in range(0, len(TICKERS), CHUNK):
    tl = TICKERS[ci0: ci0 + CHUNK]; q = ",".join("'" + t.replace("'", "''") + "'" for t in tl)
    X = c.execute(f"""SELECT ticker, date::TIMESTAMP ts, open, high, low, close, volume, t_sig, z_sig, l_sig, vol_bucket, rsi_14, bar_line5,
                      full_suffix, bar_body_wick, bar_gap_range FROM bars WHERE ticker IN ({q}) ORDER BY ticker, ts""").fetchdf()
    n = len(X)
    if n == 0: continue
    tk = X.ticker.to_numpy(); ts = X.ts.to_numpy(); D = X.ts.dt.strftime("%Y-%m-%d").to_numpy()
    same = lambda k: (np.r_[tk[k:] == tk[:-k], np.zeros(k, bool)] if k > 0 else np.r_[np.zeros(-k, bool), tk[-k:] == tk[:k]])
    def shift(a, k, fill):
        out = np.full(n, fill, dtype=a.dtype)
        if k > 0: out[:n - k] = a[k:]
        else: out[-k:] = a[:n + k]
        out[~same(k)] = fill; return out
    lo = X.low.to_numpy(float); hi = X.high.to_numpy(float); cl = X.close.to_numpy(float); op = X.open.to_numpy(float); vo = X.volume.to_numpy(float)
    code = X.t_sig.fillna("").where(X.t_sig.fillna("") != "", X.z_sig.fillna("")).map(CI).fillna(-1).astype(np.int16).to_numpy()
    full7 = np.ones(n, bool); wmin = lo.copy(); wmax = hi.copy()
    for k in (-3, -2, -1, 1, 2, 3):
        full7 &= same(k); wmin = np.fmin(wmin, shift(lo, k, np.nan)); wmax = np.fmax(wmax, shift(hi, k, np.nan))
    isPL = full7 & (lo == wmin); isPH = full7 & (hi == wmax)
    def classify(mask, val, high):
        # app convention: low > prev → HL else LL (equal → LL); high > prev → HH else LH (equal → LH); ties flagged
        idx = np.flatnonzero(mask); v = val[idx]; t = tk[idx]
        prev = np.r_[np.nan, v[:-1]]; prev[np.r_[True, t[1:] != t[:-1]]] = np.nan
        up = np.where(v > prev, 1, 2) if high else np.where(v > prev, 2, 1)
        lab = np.where(np.isnan(prev) | ~(prev > 0), 0, up).astype(np.int8); out = np.zeros(n, np.int8); out[idx] = lab
        eq = np.zeros(n, bool); eq[idx] = v == prev; return out, eq
    (low_lab, low_eq), (high_lab, high_eq) = classify(isPL, lo, False), classify(isPH, hi, True)
    low_eq &= low_lab == 1; high_eq &= high_lab == 2
    # liquidity (causal): previous 10 weeks' mean close·volume / 5 ≈ daily dollar volume
    dv = np.nan_to_num(cl * vo); cs = np.r_[0.0, np.cumsum(dv)]; gid = np.r_[0, np.cumsum(tk[1:] != tk[:-1])]
    first = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1][gid]; i = np.arange(n); lo_i = np.maximum(first, i - 10)
    cnt = i - lo_i; mdv = np.where(cnt >= 5, (cs[i] - cs[lo_i]) / np.maximum(cnt, 1), np.nan)
    liq = (cl >= 8) & (mdv / 5 >= 3e6)
    era = np.select([D <= "2012-12-31", D <= "2021-12-31"], [0, 1], 2).astype(np.int8)
    band = np.select([cl < 21, cl < 89], [0, 1], 2).astype(np.int8)
    rsi = X.rsi_14.to_numpy(float)
    rb = np.select([rsi < 20, rsi < 30, rsi < 40, rsi < 50, rsi < 60, rsi < 70, rsi < 80], ["<20", "20-30", "30-40", "40-50", "50-60", "60-70", "70-80"], ">=80").astype(object)
    rb[~np.isfinite(rsi)] = "·"
    blank = lambda col: X[col].fillna("").astype(str).replace("", "·").to_numpy()
    ls = X.l_sig.fillna("").astype(str).to_numpy(); Lv = np.where(np.isin(ls, list(LMAIN)), ls, np.where(ls == "", "·", "other"))
    VAL = {"suffix": blank("full_suffix"), "body/wk": blank("bar_body_wick"), "gap/rng": blank("bar_gap_range"), "l5": blank("bar_line5"),
           "volume": blank("vol_bucket"), "RSI": rb, "L": Lv}
    IX = {"TZ": np.where(code >= 0, code, 255).astype(np.uint8)}
    for f in FN[1:]: IX[f] = enc(f, VAL[f])
    ok7 = full7.copy()
    for k in (-3, -2, -1, 0, 1, 2, 3): ok7 &= (code if k == 0 else shift(code, k, np.int16(-1))) >= 0
    m = ok7 & liq; mi = np.flatnonzero(m)
    out = {"ticker": tk[mi], "ts": ts[mi], "era": era[mi], "band": band[mi], "low_lab": low_lab[mi], "high_lab": high_lab[mi],
           "low_eq": low_eq[mi], "high_eq": high_eq[mi]}
    for k, pn in zip(range(-3, 4), POS):
        for f in FN:
            a = IX[f] if k == 0 else shift(IX[f], k, np.uint8(255)); out[f"f{pn}_{f}"] = a[mi]
    pd.DataFrame(out).to_parquet(f"{WD}/part_{ci0 // CHUNK:03d}.parquet", index=False, compression="zstd")
    pv = same(-1); g = liq & (code >= 0) & pv; cg = code[g]
    ph, pl, pc = shift(hi, -1, np.nan), shift(lo, -1, np.nan), shift(cl, -1, np.nan)
    GEO["n"] += np.bincount(cg, minlength=NC)
    for nm, cond in (("green", cl > op), ("ll_prev", lo < pl), ("hh_prev", hi > ph), ("gap_up", op > ph), ("gap_dn", op < pl), ("cl_up", cl > pc),
                     ("inside", (hi <= ph) & (lo >= pl)), ("is_LL", low_lab == 1)):
        GEO[nm] += np.bincount(cg[cond[g]], minlength=NC)
    TOT["bars"] += n; TOT["liquid_windows"] += int(m.sum())
    for nm, arr, v in (("LL", low_lab, 1), ("HL", low_lab, 2), ("HH", high_lab, 1), ("LH", high_lab, 2)): TOT[nm] += int(((arr == v) & m).sum())
    TOT["LL_equal"] += int((low_eq & m).sum()); TOT["LH_equal"] += int((high_eq & m).sum())
    TOT["first"] = min(TOT["first"], D.min()); TOT["last"] = max(TOT["last"], D.max())
    log(f"chunk {ci0 // CHUNK + 1}/{(len(TICKERS) + CHUNK - 1) // CHUNK} · bars {n:,} · liquid windows {int(m.sum()):,} · LL {TOT['LL']:,} HL {TOT['HL']:,}")
    del X, VAL, IX, out

json.dump({"fields": FN, "cats": CATS, "codes": CODES, "positions": POS}, open(f"{OUT}/cats.json", "w"), ensure_ascii=False, indent=1)
json.dump({k: v.tolist() for k, v in GEO.items()}, open(f"{OUT}/geometry_counts.json", "w"))
json.dump(TOT, open(f"{OUT}/meta.json", "w"), indent=1); log("done", TOT)
