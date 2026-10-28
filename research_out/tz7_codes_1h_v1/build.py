"""TZ7_CODES_1H_V1 — the 7-bar atlas on the 1H timeframe (descriptive only: no outcome columns, no verdict).
Same construction as research_out/tz7_codes_v1 (1D), on hourly bars:
  hist  /Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_1h.duckdb  (2003-09 .. 2021-12-31; suffix / body-wick / gap-range
        are not stored there and are computed from OHLC with the production functions studio/enricher.py — parity on production
        1H bars 99.8-100 %)
  prod  data/studio_1h.duckdb (2022-01-01 ..; stored fields).  Overlap 2021-09..12: TZ / L / volume 100 %, l5 98.4 %, RSI±1 99.7 %.
Per bar 9 fields: the 8 atlas fields (TZ, suffix, body/wk, gap/rng, l5, volume, RSI bucket, L) + hour (H1..H7 = bar of the session).
3-3 Williams pivots recomputed on the stitched hourly series (a 1H pivot is known 3 bars = 3 hours later; p+1..p+3 is hindsight).
Liquid = close >= 8 and daily-equivalent dollar volume (mean close·volume of the previous 140 hourly bars × 7) >= 3 M — causal.
Output: data/windows/part_*.parquet — every liquid bar with a complete 7-bar window: ticker, ts, era, band, low_lab (1 LL, 2 HL),
high_lab (1 HH, 2 LH), 63 uint8 codes f{k}_{field} (k = m3..p3; 255 = missing); data/cats.json; data/geometry_counts.json; data/meta.json.
usage: backend/.venv/bin/python research_out/tz7_codes_1h_v1/build.py"""
import os, sys, time, json, warnings
import numpy as np, pandas as pd, duckdb
warnings.filterwarnings("ignore")
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"; WD = f"{OUT}/windows"; os.makedirs(WD, exist_ok=True)
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from studio.enricher import _compute_suffixes, _compute_atr14, _compute_body_wick, _compute_gap_range
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
CODES = ["T1", "T1G", "T2", "T2G", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12",
         "Z1", "Z1G", "Z2", "Z2G", "Z3", "Z4", "Z5", "Z6", "Z7", "Z9", "Z10", "Z11", "Z12"]
NC = len(CODES); CI = {c: i for i, c in enumerate(CODES)}; POS = ["m3", "m2", "m1", "p0", "p1", "p2", "p3"]
FN = ["TZ", "suffix", "body/wk", "gap/rng", "l5", "volume", "RSI", "L", "hour"]
LMAIN = {"L12", "L46", "L25", "L3", "L34", "L5", "L2", "L4"}
HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_1h.duckdb"; PROD = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_1h.duckdb"
CHUNK = 100

c = duckdb.connect(); c.execute("SET memory_limit='4GB'")
c.execute(f"ATTACH '{HIST}' AS h (READ_ONLY)"); c.execute(f"ATTACH '{PROD}' AS p (READ_ONLY)")
TICKERS = sorted(set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM h.bars WHERE date < '2022-01-01'").fetchall())
                 | set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM p.bars WHERE date >= '2022-01-01'").fetchall()))
if os.environ.get("TEST"):
    TICKERS = [t for t in TICKERS if t in ("AAPL", "PLTR", "KO", "SOFI", "RKLB", "ISSC", "GE", "LEH", "AIG")]; OUT = WD = os.environ["TEST"]; os.makedirs(WD, exist_ok=True)
log("tickers", len(TICKERS))
BASE = "ticker, date ts, open, high, low, close, volume, t_sig, z_sig, l_sig, vol_bucket, rsi_14, bar_line5"
# category dictionaries: fixed for TZ / hour, grown on the fly for the rest (re-ordered by frequency in the export step)
CATS = {f: [] for f in FN}; CATS["TZ"] = list(CODES); CATS["hour"] = [f"H{i}" for i in range(1, 10)]
CIX = {f: {v: i for i, v in enumerate(CATS[f])} for f in FN}
GEO = {"n": np.zeros(NC, np.int64), **{k: np.zeros(NC, np.int64) for k in ("green", "ll_prev", "hh_prev", "gap_up", "gap_dn", "cl_up", "inside", "is_LL")}}
TOT = {"bars": 0, "liquid_windows": 0, "LL": 0, "HL": 0, "HH": 0, "LH": 0, "first": "9999", "last": "0000", "tickers_with_bars": 0}


def enc(f, vals):
    d = CIX[f]; out = np.empty(len(vals), np.uint8)
    for v in pd.unique(vals):
        if v not in d:
            assert len(CATS[f]) < 255, f; d[v] = len(CATS[f]); CATS[f].append(v)
    return pd.Series(vals).map(d).to_numpy(np.uint8)


def hist_shape(df):
    """suffix / body-wick / gap-range for the hist segment, per ticker, with the production functions."""
    parts = []
    for _, g in df.groupby("ticker", sort=False):
        g = g.copy(); g = _compute_suffixes(g); g = _compute_atr14(g); g = _compute_body_wick(g); g = _compute_gap_range(g)
        parts.append(g[["full_suffix", "bar_body_wick", "bar_gap_range"]])
    return pd.concat(parts) if parts else pd.DataFrame(columns=["full_suffix", "bar_body_wick", "bar_gap_range"])


for ci0 in range(0, len(TICKERS), CHUNK):
    tl = TICKERS[ci0: ci0 + CHUNK]; q = ",".join("'" + t.replace("'", "''") + "'" for t in tl)
    A = c.execute(f"SELECT {BASE} FROM h.bars WHERE ticker IN ({q}) AND date < '2022-01-01' "
                  f"QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY close) = 1 ORDER BY ticker, ts").fetchdf()
    if len(A): A[["full_suffix", "bar_body_wick", "bar_gap_range"]] = hist_shape(A).to_numpy()
    B = c.execute(f"SELECT {BASE}, full_suffix, bar_body_wick, bar_gap_range FROM p.bars WHERE ticker IN ({q}) AND date >= '2022-01-01' "
                  f"QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY close) = 1 ORDER BY ticker, ts").fetchdf()
    X = pd.concat([A, B], ignore_index=True).sort_values(["ticker", "ts"], kind="stable").reset_index(drop=True); del A, B
    n = len(X)
    if n == 0: continue
    tk = X.ticker.to_numpy(); ts = X.ts.to_numpy(); day = X.ts.dt.strftime("%Y-%m-%d").to_numpy()
    same = lambda k: (np.r_[tk[k:] == tk[:-k], np.zeros(k, bool)] if k > 0 else np.r_[np.zeros(-k, bool), tk[-k:] == tk[:k]])
    def shift(a, k, fill):
        out = np.full(n, fill, dtype=a.dtype)
        if k > 0: out[:n - k] = a[k:]
        else: out[-k:] = a[:n + k]
        out[~same(k)] = fill; return out
    lo = X.low.to_numpy(float); hi = X.high.to_numpy(float); cl = X.close.to_numpy(float); op = X.open.to_numpy(float); vo = X.volume.to_numpy(float)
    code = X.t_sig.fillna("").where(X.t_sig.fillna("") != "", X.z_sig.fillna("")).map(CI).fillna(-1).astype(np.int16).to_numpy()
    # 3-3 pivots
    full7 = np.ones(n, bool); wmin = lo.copy(); wmax = hi.copy()
    for k in (-3, -2, -1, 1, 2, 3):
        full7 &= same(k); wmin = np.fmin(wmin, shift(lo, k, np.nan)); wmax = np.fmax(wmax, shift(hi, k, np.nan))
    isPL = full7 & (lo == wmin); isPH = full7 & (hi == wmax)
    def classify(mask, val, high):
        # same convention as the 1D build / swing_classifier: low > prev → HL else LL (equal → LL); high > prev → HH else LH (equal → LH)
        # 2026-10-28 fix: highs used the low rule (v > prev → code 2 = "LH"), i.e. HH and LH were swapped in the first 1H run
        idx = np.flatnonzero(mask); v = val[idx]; t = tk[idx]
        prev = np.r_[np.nan, v[:-1]]; prev[np.r_[True, t[1:] != t[:-1]]] = np.nan
        up = np.where(v > prev, 1, 2) if high else np.where(v > prev, 2, 1)
        lab = np.where(np.isnan(prev) | ~(prev > 0), 0, up).astype(np.int8); out = np.zeros(n, np.int8); out[idx] = lab
        eq = np.zeros(n, bool); eq[idx] = v == prev; return out, eq
    (low_lab, low_eq), (high_lab, high_eq) = classify(isPL, lo, False), classify(isPH, hi, True)   # 1 = LL / HH, 2 = HL / LH
    # liquidity (causal): previous 140 hourly bars' mean close·volume × 7 ≈ daily dollar volume
    dv = np.nan_to_num(cl * vo); cs = np.r_[0.0, np.cumsum(dv)]; gid = np.r_[0, np.cumsum(tk[1:] != tk[:-1])]
    first = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1][gid]; i = np.arange(n); lo_i = np.maximum(first, i - 140)
    cnt = i - lo_i; mdv = np.where(cnt >= 70, (cs[i] - cs[lo_i]) / np.maximum(cnt, 1), np.nan)
    liq = (cl >= 8) & (mdv * 7 >= 3e6)
    D = day; era = np.select([D <= "2012-12-31", D <= "2021-12-31"], [0, 1], 2).astype(np.int8)
    band = np.select([cl < 21, cl < 89], [0, 1], 2).astype(np.int8)
    # fields
    rsi = X.rsi_14.to_numpy(float)
    rb = np.select([rsi < 20, rsi < 30, rsi < 40, rsi < 50, rsi < 60, rsi < 70, rsi < 80], ["<20", "20-30", "30-40", "40-50", "50-60", "60-70", "70-80"], ">=80").astype(object)
    rb[~np.isfinite(rsi)] = "·"
    blank = lambda col: X[col].fillna("").astype(str).replace("", "·").to_numpy()
    ls = X.l_sig.fillna("").astype(str).to_numpy(); Lv = np.where(np.isin(ls, list(LMAIN)), ls, np.where(ls == "", "·", "other"))
    hr = (pd.Series(tk + "|" + D).groupby(tk + "|" + D).cumcount() + 1).clip(upper=9).to_numpy()
    VAL = {"TZ": None, "suffix": blank("full_suffix"), "body/wk": blank("bar_body_wick"), "gap/rng": blank("bar_gap_range"), "l5": blank("bar_line5"),
           "volume": blank("vol_bucket"), "RSI": rb, "L": Lv, "hour": np.array([f"H{x}" for x in hr], dtype=object)}
    IX = {"TZ": np.where(code >= 0, code, 255).astype(np.uint8)}
    for f in FN[1:]: IX[f] = enc(f, VAL[f])
    ok7 = full7.copy()
    for k in (-3, -2, -1, 0, 1, 2, 3): ok7 &= (code if k == 0 else shift(code, k, np.int16(-1))) >= 0
    m = ok7 & liq; mi = np.flatnonzero(m)
    out = {"ticker": tk[mi], "ts": ts[mi], "era": era[mi], "band": band[mi], "low_lab": low_lab[mi], "high_lab": high_lab[mi],
           "low_eq": low_eq[mi], "high_eq": high_eq[mi]}                 # exact tie with the previous pivot (counted as LL / LH)
    for k, pn in zip(range(-3, 4), POS):
        for f in FN:
            a = IX[f] if k == 0 else shift(IX[f], k, np.uint8(255)); out[f"f{pn}_{f}"] = a[mi]
    pd.DataFrame(out).to_parquet(f"{WD}/part_{ci0 // CHUNK:03d}.parquet", index=False, compression="zstd")
    # code geometry (liquid bars with a code and a previous bar of the same ticker)
    pv = same(-1); g = liq & (code >= 0) & pv; cg = code[g]
    ph, pl, pc = shift(hi, -1, np.nan), shift(lo, -1, np.nan), shift(cl, -1, np.nan)
    GEO["n"] += np.bincount(cg, minlength=NC)
    for nm, cond in (("green", cl > op), ("ll_prev", lo < pl), ("hh_prev", hi > ph), ("gap_up", op > ph), ("gap_dn", op < pl), ("cl_up", cl > pc),
                     ("inside", (hi <= ph) & (lo >= pl)), ("is_LL", low_lab == 1)):
        GEO[nm] += np.bincount(cg[cond[g]], minlength=NC)
    TOT["bars"] += n; TOT["liquid_windows"] += int(m.sum()); TOT["tickers_with_bars"] += len(set(tk))
    for nm, arr, v in (("LL", low_lab, 1), ("HL", low_lab, 2), ("HH", high_lab, 1), ("LH", high_lab, 2)): TOT[nm] += int(((arr == v) & m).sum())
    TOT["LL_equal"] = TOT.get("LL_equal", 0) + int((low_eq & (low_lab == 1) & m).sum()); TOT["LH_equal"] = TOT.get("LH_equal", 0) + int((high_eq & (high_lab == 2) & m).sum())
    TOT["first"] = min(TOT["first"], D.min()); TOT["last"] = max(TOT["last"], D.max())
    log(f"chunk {ci0 // CHUNK + 1}/{(len(TICKERS) + CHUNK - 1) // CHUNK} · bars {n:,} · liquid windows {int(m.sum()):,} · total {TOT['liquid_windows']:,}"
        f" · LL {TOT['LL']:,} HL {TOT['HL']:,}")
    del X, VAL, IX, out

json.dump({"fields": FN, "cats": CATS, "codes": CODES, "positions": POS}, open(f"{OUT}/cats.json", "w"), ensure_ascii=False, indent=1)
json.dump({k: v.tolist() for k, v in GEO.items()}, open(f"{OUT}/geometry_counts.json", "w"))
json.dump(TOT, open(f"{OUT}/meta.json", "w"), indent=1); log("done", TOT)
