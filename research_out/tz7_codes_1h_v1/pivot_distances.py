"""Distances between pivots, for every 3-3 Williams pivot of the 1D / 1H / 1W atlas (descriptive only; user 2026-10-29: "manzilis svetebi
daamate yvela taimfreimze" — first step of the RHYTHM study). Pivots are recomputed on the SAME series with the SAME rules as each atlas build
(stitched hist + production, same dedup, full 7-bar window, low == window min / high == window max, equal → LL / LH), over ALL pivots of the
series (liquid or not, complete code window or not), so 'previous pivot' means the previous pivot of the series, as in the LL / HL label.
Per pivot bar i (bars counted along the series; 'previous' = strictly before i):
  bars_prev_low / prev_low_type     bars since the previous pivot low and its type (LL / HL / '' = first)
  bars_prev_high / prev_high_type   bars since the previous pivot high and its type (HH / LH / '')
  bars_prev_LL / _HL / _HH / _LH    bars since the most recent pivot of that type
  swing_dn_pct                      low pivots: % from the previous pivot high's high to this low   (the down-swing)
  swing_up_pct                      high pivots: % from the previous pivot low's low to this high   (the up-swing)
  bar_idx                           bar number inside the series (0 = first bar)
Output data/pivot_distances.parquet (every pivot), then the columns are joined onto the analysis pivot file (parquet + csv.gz) on ticker +
bar time; the recomputed low / high type must agree with the file's (asserted ≥ 99.9 %), row count and order are kept.
usage: python pivot_distances.py 1D | 1H | 1W"""
import os, sys, time
import numpy as np, pandas as pd, duckdb
RO = "/Users/sachoki/Desktop/sachoki-desktop/research_out"; TF = sys.argv[1]
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
HIST1D = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"; PROD1D = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
HIST1H = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_1h.duckdb"; PROD1H = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_1h.duckdb"
W1 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/weekly/stitched_1w.duckdb"
CFG = {"1D": dict(dir=f"{RO}/tz7_codes_v1/data", piv="pivots_7x8", key="date", chunk=1500),
       "1H": dict(dir=f"{RO}/tz7_codes_1h_v1/data", piv="pivots_7x9", key="ts", chunk=100),
       "1W": dict(dir=f"{RO}/tz7_codes_1w_v1/data", piv="pivots_7x8", key="week", chunk=1500)}[TF]
c = duckdb.connect(); c.execute("SET memory_limit='4GB'")
if TF == "1D":
    c.execute(f"ATTACH '{HIST1D}' AS h (READ_ONLY)"); c.execute(f"ATTACH '{PROD1D}' AS p (READ_ONLY)")
    TICKERS = sorted(set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM h.bars WHERE universe <> 'index' AND date <= '2021-12-31'").fetchall())
                     | set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM p.bars WHERE universe <> 'index' AND date >= '2022-01-01'").fetchall()))
    def load(q):    # = tz7_codes_v1/build.py (dedup ORDER BY ticker, key = date string)
        SEL = "ticker, CAST(date AS VARCHAR)[:10] k, high hi, low lo"
        return c.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe <> 'index' AND date <= '2021-12-31' AND ticker IN ({q})
                               QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1
                             UNION ALL SELECT {SEL} FROM p.bars WHERE universe <> 'index' AND date >= '2022-01-01' AND ticker IN ({q})
                               QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1) ORDER BY ticker, k""").fetchdf()
elif TF == "1H":
    c.execute(f"ATTACH '{HIST1H}' AS h (READ_ONLY)"); c.execute(f"ATTACH '{PROD1H}' AS p (READ_ONLY)")
    TICKERS = sorted(set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM h.bars WHERE date < '2022-01-01'").fetchall())
                     | set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM p.bars WHERE date >= '2022-01-01'").fetchall()))
    def load(q):    # = tz7_codes_1h_v1/build.py (dedup ORDER BY close, key = ts)
        A = c.execute(f"SELECT ticker, date k, high hi, low lo, close FROM h.bars WHERE ticker IN ({q}) AND date < '2022-01-01' "
                      f"QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY close) = 1 ORDER BY ticker, k").fetchdf()
        B = c.execute(f"SELECT ticker, date k, high hi, low lo, close FROM p.bars WHERE ticker IN ({q}) AND date >= '2022-01-01' "
                      f"QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY close) = 1 ORDER BY ticker, k").fetchdf()
        return pd.concat([A, B], ignore_index=True).sort_values(["ticker", "k"], kind="stable").reset_index(drop=True)[["ticker", "k", "hi", "lo"]]
else:
    c.execute(f"ATTACH '{W1}' AS w (READ_ONLY)")
    TICKERS = [r[0] for r in c.execute("SELECT DISTINCT ticker FROM w.bars ORDER BY 1").fetchall()]
    def load(q):    # = tz7_codes_1w_v1/build.py (key = week date)
        return c.execute(f"SELECT ticker, date::DATE k, high hi, low lo FROM w.bars WHERE ticker IN ({q}) ORDER BY ticker, k").fetchdf()
log(TF, "tickers", len(TICKERS))


def last_before(mask, tk, n):
    """index of the most recent i' < i with mask[i'] (same ticker), else -1"""
    idx = np.where(mask, np.arange(n), -1); run = np.maximum.accumulate(idx)
    prev = np.r_[-1, run[:-1]]; ok = prev >= 0
    ok[ok] = tk[prev[ok]] == tk[ok.nonzero()[0]]
    return np.where(ok, prev, -1)


OUTP = f"{CFG['dir']}/pivot_distances.parquet"; parts = []; NP = 0
for ci0 in range(0, len(TICKERS), CFG["chunk"]):
    tl = TICKERS[ci0: ci0 + CFG["chunk"]]; q = ",".join("'" + t.replace("'", "''") + "'" for t in tl)
    X = load(q); n = len(X)
    if n == 0: continue
    tk = X.ticker.to_numpy(); lo = X.lo.to_numpy(float); hi = X.hi.to_numpy(float)
    same = lambda k: (np.r_[tk[k:] == tk[:-k], np.zeros(k, bool)] if k > 0 else np.r_[np.zeros(-k, bool), tk[-k:] == tk[:k]])
    def shift(a, k, fill):
        out = np.full(n, fill, dtype=a.dtype)
        if k > 0: out[:n - k] = a[k:]
        else: out[-k:] = a[:n + k]
        out[~same(k)] = fill; return out
    full7 = np.ones(n, bool); wmin = lo.copy(); wmax = hi.copy()
    for k in (-3, -2, -1, 1, 2, 3):
        full7 &= same(k); wmin = np.fmin(wmin, shift(lo, k, np.nan)); wmax = np.fmax(wmax, shift(hi, k, np.nan))
    isPL = full7 & (lo == wmin); isPH = full7 & (hi == wmax)
    def classify(mask, val, high):     # 1 = LL / HH, 2 = HL / LH, 0 = first pivot of the series (as the builds)
        idx = np.flatnonzero(mask); v = val[idx]; t = tk[idx]
        prev = np.r_[np.nan, v[:-1]]; prev[np.r_[True, t[1:] != t[:-1]]] = np.nan
        up = np.where(v > prev, 1, 2) if high else np.where(v > prev, 2, 1)
        lab = np.where(np.isnan(prev) | ~(prev > 0), 0, up).astype(np.int8); out = np.zeros(n, np.int8); out[idx] = lab; return out
    low_lab, high_lab = classify(isPL, lo, False), classify(isPH, hi, True)
    first = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; gid = np.r_[0, np.cumsum(tk[1:] != tk[:-1])]
    bar_idx = np.arange(n) - first[gid]
    pl, ph = last_before(isPL, tk, n), last_before(isPH, tk, n)
    LT = np.array(["", "LL", "HL"]); HT = np.array(["", "HH", "LH"])
    piv = np.flatnonzero(isPL | isPH)
    d = lambda j: np.where(j[piv] >= 0, piv - j[piv], -1).astype(np.int32)
    cols = {"ticker": tk[piv], "k": X.k.to_numpy()[piv], "bar_idx": bar_idx[piv].astype(np.int32),
            "low_type": np.where(isPL[piv], LT[low_lab[piv]], None), "high_type": np.where(isPH[piv], HT[high_lab[piv]], None),
            "bars_prev_low": d(pl), "prev_low_type": np.where(pl[piv] >= 0, LT[low_lab[np.maximum(pl[piv], 0)]], ""),
            "bars_prev_high": d(ph), "prev_high_type": np.where(ph[piv] >= 0, HT[high_lab[np.maximum(ph[piv], 0)]], "")}
    for nm, m in (("LL", low_lab == 1), ("HL", low_lab == 2), ("HH", high_lab == 1), ("LH", high_lab == 2)):
        cols[f"bars_prev_{nm}"] = d(last_before(m, tk, n))
    with np.errstate(divide="ignore", invalid="ignore"):
        cols["swing_dn_pct"] = np.where(isPL[piv] & (ph[piv] >= 0), (lo[piv] / hi[np.maximum(ph[piv], 0)] - 1) * 100, np.nan).astype(np.float32)
        cols["swing_up_pct"] = np.where(isPH[piv] & (pl[piv] >= 0), (hi[piv] / lo[np.maximum(pl[piv], 0)] - 1) * 100, np.nan).astype(np.float32)
    P = pd.DataFrame(cols)
    for col in [x for x in P.columns if x.startswith("bars_")]: P[col] = P[col].where(P[col] >= 0)   # -1 → NULL (no previous)
    parts.append(P); NP += len(P)
    log(f"chunk {ci0 // CFG['chunk'] + 1}/{(len(TICKERS) + CFG['chunk'] - 1) // CFG['chunk']} · bars {n:,} · pivots {NP:,}")
    del X
P = pd.concat(parts, ignore_index=True); P.to_parquet(OUTP, index=False, compression="zstd"); log("pivot_distances", len(P), OUTP)

# ── join onto the analysis pivot file ──
d_ = CFG["dir"]; pv = CFG["piv"]; key = CFG["key"]
c.execute(f"SET temp_directory='{d_}/duck_tmp'"); c.execute("SET preserve_insertion_order=true")
cols = [r[0] for r in c.execute(f"DESCRIBE SELECT * FROM '{d_}/{pv}.parquet'").fetchall()]
if "bars_prev_low" in cols: raise SystemExit("pivot file already has distance columns")
kexpr = {"1D": ("p.date::VARCHAR", "d.k::VARCHAR"), "1H": ("p.ts::VARCHAR", "d.k::VARCHAR"), "1W": ("p.week::DATE", "d.k::DATE")}[TF]
ADD = ["bar_idx", "bars_prev_low", "prev_low_type", "bars_prev_high", "prev_high_type", "bars_prev_LL", "bars_prev_HL", "bars_prev_HH", "bars_prev_LH",
       "swing_dn_pct", "swing_up_pct"]
c.execute(f"""CREATE TABLE J AS SELECT p.*, {', '.join('d.' + a for a in ADD)}, d.low_type AS _lt, d.high_type AS _ht
  FROM (SELECT *, row_number() OVER () rn FROM '{d_}/{pv}.parquet') p LEFT JOIN '{OUTP}' d ON p.ticker = d.ticker AND {kexpr[0]} = {kexpr[1]} ORDER BY rn""")
n0 = c.execute(f"SELECT count(*) FROM '{d_}/{pv}.parquet'").fetchone()[0]
r = c.execute("""SELECT count(*), count(DISTINCT rn), sum((_lt IS NULL AND _ht IS NULL)::INT),
                 sum((coalesce(nullif(low_type, ''), '-') = coalesce(nullif(_lt, ''), '-') AND coalesce(nullif(high_type, ''), '-') = coalesce(nullif(_ht, ''), '-'))::INT) FROM J""").fetchone()
log(TF, "rows", n0, "joined", r[0], "distinct", r[1], "no match", r[2], f"type agreement {r[3] / max(1, r[0]) * 100:.3f} %")
assert r[0] == n0 == r[1] and r[3] / r[0] >= 0.999, "join / type check failed — nothing written"
print(c.execute("""SELECT low_type, count(*) n, median(bars_prev_low) med_bars_prev_low, median(bars_prev_high) med_bars_prev_high,
                   median(swing_dn_pct) med_swing_dn FROM J WHERE low_type IN ('LL', 'HL') GROUP BY 1 ORDER BY 1""").fetchdf().to_string(), flush=True)
c.execute(f"COPY (SELECT * EXCLUDE (rn, _lt, _ht) FROM J ORDER BY rn) TO '{d_}/{pv}.tmp.parquet' (FORMAT parquet, COMPRESSION zstd)")
c.execute(f"COPY (SELECT * EXCLUDE (rn, _lt, _ht) FROM J ORDER BY rn) TO '{d_}/{pv}.tmp.csv.gz' (HEADER, COMPRESSION gzip)")
os.replace(f"{d_}/{pv}.tmp.parquet", f"{d_}/{pv}.parquet"); os.replace(f"{d_}/{pv}.tmp.csv.gz", f"{d_}/{pv}.csv.gz"); log("written")
