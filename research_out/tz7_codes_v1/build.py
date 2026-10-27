"""TZ7_CODES_V1 — every 7-bar TZ-code sequence (p-3..p+3) over 2003-2026, with 3-3 Williams pivots recomputed on the stitched series.
Descriptive only: no outcome columns, no verdict. p+1..p+3 are hindsight (a 3-3 pivot is known 3 bars later).
hist DB (2003-09..2021-12-31) + production DB (2022-01-01..), dedup (ticker, date).
usage: backend/.venv/bin/python research_out/tz7_codes_v1/build.py"""
import os, time, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"; os.makedirs(OUT, exist_ok=True)
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
CODES = ["T1", "T1G", "T2", "T2G", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12",
         "Z1", "Z1G", "Z2", "Z2G", "Z3", "Z4", "Z5", "Z6", "Z7", "Z9", "Z10", "Z11", "Z12"]
NC = len(CODES); CI = {c: i for i, c in enumerate(CODES)}; POS = ["m3", "m2", "m1", "p0", "p1", "p2", "p3"]

c = duckdb.connect()
c.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
c.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl, avg_vol_20d av, rsi_14 rsi, swing_type_3 sw_db"
X = c.execute(f"""
  SELECT * FROM (SELECT {SEL}, 'H' src FROM h.bars WHERE universe <> 'index' AND date <= '2021-12-31'
                 QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1
                 UNION ALL
                 SELECT {SEL}, 'P' src FROM p.bars WHERE universe <> 'index' AND date >= '2022-01-01'
                 QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1)
  ORDER BY ticker, d""").fetchdf()
n = len(X); tk = X.ticker.to_numpy(); D = X.d.to_numpy()
log(f"bars {n:,} · tickers {X.ticker.nunique():,} · {D.min()}..{D.max()} · src", X.src.value_counts().to_dict())
code = X.code.map(CI).fillna(-1).astype(np.int16).to_numpy(); log("bars without a code", int((code < 0).sum()))
lo = X.lo.to_numpy(float); hi = X.hi.to_numpy(float); cl = X.cl.to_numpy(float); av = X.av.to_numpy(float)
same = lambda k: (np.r_[tk[k:] == tk[:-k], np.zeros(k, bool)] if k > 0 else np.r_[np.zeros(-k, bool), tk[-k:] == tk[:k]])
def shift(a, k, fill):                       # a[i+k] within the same ticker
    out = np.full(n, fill, dtype=a.dtype)
    if k > 0: out[:n-k] = a[k:]
    else: out[-k:] = a[:n+k]
    out[~same(k)] = fill; return out

# ── 3-3 Williams pivots on the stitched series (same rules as swing_classifier.classify_swings) ──
full7 = np.ones(n, bool); wmin = lo.copy(); wmax = hi.copy()
for k in (-3, -2, -1, 1, 2, 3):
    full7 &= same(k); wmin = np.fmin(wmin, shift(lo, k, np.nan)); wmax = np.fmax(wmax, shift(hi, k, np.nan))
isPL = full7 & (lo == wmin); isPH = full7 & (hi == wmax)
def classify(mask, val, up, dn):
    idx = np.flatnonzero(mask); v = val[idx]; t = tk[idx]
    prev = np.r_[np.nan, v[:-1]]; prev[np.r_[True, t[1:] != t[:-1]]] = np.nan
    lab = np.where(np.isnan(prev) | ~(prev > 0), "", np.where(v > prev, up, dn)); out = np.full(n, "", dtype="U2"); out[idx] = lab; return out
swL = classify(isPL, lo, "HL", "LL"); swH = classify(isPH, hi, "HH", "LH")
sw_db = X.sw_db.fillna("").to_numpy()
for nm, mine in (("LL", swL), ("HH", swH)):
    for src in ("H", "P"):
        m = (X.src.to_numpy() == src) & ((mine == nm) | (sw_db == nm))
        log(f"pivot check {nm} {src}: agree with stored swing_type_3 {np.mean((mine == nm)[m] == (sw_db == nm)[m])*100:.2f} %")

# ── 7-code windows ──
W = np.zeros((7, n), np.int16); ok7 = full7.copy()
for j, k in enumerate(range(-3, 4)):
    W[j] = code if k == 0 else shift(code, k, np.int16(-1)); ok7 &= W[j] >= 0
key = np.zeros(n, np.int64)
for j in range(7): key = key * NC + np.where(ok7, W[j], 0)
key[~ok7] = -1
liq = (cl >= 8) & (cl * av >= 3e6)
band = np.select([cl < 21, cl < 89], [0, 1], 2)
era = np.select([D <= "2012-12-31", D <= "2021-12-31"], ["E1", "E2"], "E3")
tz = np.array(["T" if i < 12 else "Z" for i in range(NC)])
tz7 = np.full(n, "", dtype="U7")
for j in range(7): tz7 = np.char.add(tz7, np.where(W[j] >= 0, tz[np.maximum(W[j], 0)], "-"))
CA = np.array(CODES)
seq = lambda Wm: [" ".join(("[" + CA[Wm[j, i]] + "]") if j == 3 else CA[Wm[j, i]] for j in range(7)) for i in range(Wm.shape[1])]
log("windows ok", int(ok7.sum()), "liquid", int((ok7 & liq).sum()))

# ── 1. every pivot, one row each ──
pm = ok7 & ((swL != "") | (swH != ""))
P = pd.DataFrame({"ticker": tk[pm], "date": D[pm], "era": era[pm], "low_type": swL[pm], "high_type": swH[pm], "low": lo[pm], "high": hi[pm], "close": cl[pm],
                  "dollar_vol_20d": (cl * av)[pm], "liquid": liq[pm], "band": np.array(["$<21", "$21-89", "$89+"])[band[pm]], "rsi_14": X.rsi.to_numpy(float)[pm],
                  "tz7": tz7[pm], **{f"c_{POS[j]}": CA[W[j, pm]] for j in range(7)}})
P["seq7"] = P[[f"c_{p}" for p in POS]].apply(lambda r: " ".join(f"[{v}]" if i == 3 else v for i, v in enumerate(r)), axis=1)
P.to_parquet(f"{OUT}/pivots_7bar.parquet", index=False); P.to_csv(f"{OUT}/pivots_7bar.csv.gz", index=False, compression="gzip")
log("pivots", len(P), P.low_type.value_counts().to_dict(), P.high_type.value_counts().to_dict())

# ── 2. catalog: every distinct 7-code sequence on liquid bars, counts by pivot type at the centre ──
m = ok7 & liq
C = pd.DataFrame({"key": key[m], "LL": swL[m] == "LL", "HL": swL[m] == "HL", "HH": swH[m] == "HH", "LH": swH[m] == "LH",
                  "E1": era[m] == "E1", "E2": era[m] == "E2", "E3": era[m] == "E3"})
C["LL_E1"] = C.LL & C.E1; C["LL_E2"] = C.LL & C.E2; C["LL_E3"] = C.LL & C.E3
G = C.groupby("key").agg(n_all=("LL", "size"), n_LL=("LL", "sum"), n_HL=("HL", "sum"), n_HH=("HH", "sum"), n_LH=("LH", "sum"),
                         n_E1=("E1", "sum"), n_E2=("E2", "sum"), n_E3=("E3", "sum"), n_LL_E1=("LL_E1", "sum"), n_LL_E2=("LL_E2", "sum"), n_LL_E3=("LL_E3", "sum")).reset_index()
k = G.key.to_numpy(); digs = np.zeros((7, len(G)), np.int16)
for j in range(6, -1, -1): digs[j] = k % NC; k = k // NC
G.insert(1, "seq7", seq(digs)); G.insert(2, "tz7", ["".join(tz[digs[:, i]]) for i in range(len(G))])
for t in ("LL", "HL", "HH", "LH"): G[f"pct_{t}"] = (G[f"n_{t}"] / G.n_all * 100).round(2)
G = G.sort_values("n_all", ascending=False).drop(columns="key")
G.to_parquet(f"{OUT}/catalog_seq7.parquet", index=False); G[G.n_all >= 20].to_csv(f"{OUT}/catalog_seq7_n20.csv.gz", index=False, compression="gzip")
log(f"catalog: {len(G):,} distinct sequences (of {NC**7:,} possible) · seen once {int((G.n_all == 1).sum()):,} · n≥20 {int((G.n_all >= 20).sum()):,} covering {G.n_all[G.n_all >= 20].sum()/G.n_all.sum()*100:.1f} % of bars")
json.dump({"bars": int(n), "liquid_windows": int(m.sum()), "distinct_seq7": int(len(G)), "codes": CODES}, open(f"{OUT}/meta.json", "w"), indent=1)
