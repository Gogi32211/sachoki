"""TZ7 1D <-> 1H link (descriptive only: hindsight pivot labels, no outcome, no verdict).
Per ticker-day from the stitched 1H series (same sources and 3-3 pivots as build.py, all bars, not only liquid):
  low_hour / high_hour  = session hour (1..7) of the bar that made the day's low / high (first one on ties)
  h_low_lab / h_high_lab = 1H 3-3 label of that bar (1 LL / 1 HH, 2 HL / 2 LH, 0 not a pivot, -1 unknown: window edge)
  n1h_LL / HL / HH / LH  = 1H pivots of each type that day
joined to the 1D frame (tz7_codes_v1: stitched hist + production 1D, 3-3 pivots, liquid = close >= 8 and 20-day $ volume >= 3 M).
'Confirmed intraday' = a 1H pivot low is known at the close of bar low_hour + 3, so a low on H1..H4 is confirmed before the daily close.
Outputs: data/day_link.parquet (one row per liquid 1D day with 1H data), link.json (tables for the atlas page section 12), day_link.out."""
import os, time, json, warnings
import numpy as np, pandas as pd, duckdb
warnings.filterwarnings("ignore")
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"; RO = os.path.dirname(H)
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_1h.duckdb"; PROD = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_1h.duckdb"
c = duckdb.connect(); c.execute("SET memory_limit='4GB'")
c.execute(f"ATTACH '{HIST}' AS h (READ_ONLY)"); c.execute(f"ATTACH '{PROD}' AS p (READ_ONLY)")

# ── 1. 1H day table ──
DT = f"{OUT}/h1_days.parquet"
if not os.path.exists(DT):
    TICKERS = sorted(set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM h.bars WHERE date < '2022-01-01'").fetchall())
                     | set(r[0] for r in c.execute("SELECT DISTINCT ticker FROM p.bars WHERE date >= '2022-01-01'").fetchall()))
    parts = []
    for ci0 in range(0, len(TICKERS), 300):
        q = ",".join("'" + t.replace("'", "''") + "'" for t in TICKERS[ci0: ci0 + 300])
        X = c.execute(f"""SELECT ticker, date ts, low, high, rsi_14, bar_line5, vol_bucket FROM (
              SELECT ticker, date, low, high, close, rsi_14, bar_line5, vol_bucket FROM h.bars WHERE ticker IN ({q}) AND date < '2022-01-01'
              QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY close) = 1
              UNION ALL SELECT ticker, date, low, high, close, rsi_14, bar_line5, vol_bucket FROM p.bars WHERE ticker IN ({q}) AND date >= '2022-01-01'
              QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY close) = 1) ORDER BY ticker, ts""").fetchdf()
        n = len(X); tk = X.ticker.to_numpy(); lo = X.low.to_numpy(float); hi = X.high.to_numpy(float)
        same = lambda k: (np.r_[tk[k:] == tk[:-k], np.zeros(k, bool)] if k > 0 else np.r_[np.zeros(-k, bool), tk[-k:] == tk[:k]])
        def shift(a, k):
            out = np.full(n, np.nan)
            if k > 0: out[:n - k] = a[k:]
            else: out[-k:] = a[:n + k]
            out[~same(k)] = np.nan; return out
        full7 = np.ones(n, bool); wmin = lo.copy(); wmax = hi.copy()
        for k in (-3, -2, -1, 1, 2, 3):
            full7 &= same(k); wmin = np.fmin(wmin, shift(lo, k)); wmax = np.fmax(wmax, shift(hi, k))
        def classify(mask, val, high):                    # 2026-10-28 fix: highs had the low rule (HH / LH swapped)
            idx = np.flatnonzero(mask); v = val[idx]; t = tk[idx]
            prev = np.r_[np.nan, v[:-1]]; prev[np.r_[True, t[1:] != t[:-1]]] = np.nan
            up = np.where(v > prev, 1, 2) if high else np.where(v > prev, 2, 1)
            lab = np.where(np.isnan(prev) | ~(prev > 0), 0, up).astype(np.int8); out = np.zeros(n, np.int8); out[idx] = lab
            out[~full7] = -1; eq = np.zeros(n, bool); eq[idx] = v == prev; return out, eq
        (X["ll"], X["ll_eq"]), (X["hh"], X["hh_eq"]) = classify(full7 & (lo == wmin), lo, False), classify(full7 & (hi == wmax), hi, True)
        X["date"] = X.ts.dt.strftime("%Y-%m-%d"); X["hour"] = X.groupby(["ticker", "date"]).cumcount() + 1
        g = X.groupby(["ticker", "date"], sort=False)
        il = g.low.idxmin(); ih = g.high.idxmax()
        D = pd.DataFrame({"ticker": X.ticker[il].to_numpy(), "date": X.date[il].to_numpy(), "nbars": g.size().to_numpy(),
                          "h_low": X.low[il].to_numpy(), "low_hour": X.hour[il].to_numpy(), "low_ts": X.ts[il].to_numpy(), "h_low_lab": X.ll[il].to_numpy(),
                          "h_low_eq": X.ll_eq[il].to_numpy(), "low_rsi": X.rsi_14[il].to_numpy(), "low_l5": X.bar_line5[il].fillna("").to_numpy(),
                          "low_vol": X.vol_bucket[il].fillna("").to_numpy(),
                          "h_high": X.high[ih].to_numpy(), "high_hour": X.hour[ih].to_numpy(), "high_ts": X.ts[ih].to_numpy(), "h_high_lab": X.hh[ih].to_numpy(),
                          "h_high_eq": X.hh_eq[ih].to_numpy()})
        for nm, colname, v in (("n1h_LL", "ll", 1), ("n1h_HL", "ll", 2), ("n1h_HH", "hh", 1), ("n1h_LH", "hh", 2)):
            D[nm] = (X[colname] == v).groupby([X.ticker, X.date], sort=False).sum().to_numpy()
        parts.append(D); log(f"1H days chunk {ci0 // 300 + 1}/{(len(TICKERS) + 299) // 300} · days {sum(len(x) for x in parts):,}")
    pd.concat(parts, ignore_index=True).to_parquet(DT, index=False)
HD = pd.read_parquet(DT); log("1H days", len(HD))

# ── 2. 1D frame: 3-3 labels recomputed from the stitched 1D OHLC (tz7_codes_v1/build.py head: full 7-bar window only, no TZ-code
#      requirement — the 7-code window filter of pivots_7bar is NOT used, so no 1D pivot is lost to a missing code); right edge
#      (no 3 following bars) = label unknown → excluded; liquid = close >= 8 and 20-day $ volume >= 3 M (causal)
exec(open(f"{RO}/tz7_codes_v1/build.py").read().split("# ── 3-3 Williams pivots")[0].replace('H = os.path.dirname', 'H1D = os.path.dirname').replace('OUT = f"{H}/data"; os.makedirs(OUT, exist_ok=True)', ''))
full7 = np.ones(n, bool); wmin = lo.copy(); wmax = hi.copy()
for k in (-3, -2, -1, 1, 2, 3):
    full7 &= same(k); wmin = np.fmin(wmin, shift(lo, k, np.nan)); wmax = np.fmax(wmax, shift(hi, k, np.nan))
def classify1d(mask, val, up, dn):
    idx = np.flatnonzero(mask); v = val[idx]; t = tk[idx]
    prev = np.r_[np.nan, v[:-1]]; prev[np.r_[True, t[1:] != t[:-1]]] = np.nan
    lab = np.where(np.isnan(prev) | ~(prev > 0), "", np.where(v > prev, up, dn)); out = np.full(n, "", dtype="U2"); out[idx] = lab
    eq = np.zeros(n, bool); eq[idx] = v == prev; return out, eq
(swL, eqL), (swH, eqH) = classify1d(full7 & (lo == wmin), lo, "HL", "LL"), classify1d(full7 & (hi == wmax), hi, "HH", "LH")
keep = full7 & (cl >= 8) & (cl * av >= 3e6)
DD = pd.DataFrame({"ticker": tk[keep], "date": D[keep], "d_low": lo[keep], "d_high": hi[keep], "low_type": swL[keep], "high_type": swH[keep],
                   "d_low_eq": eqL[keep], "d_high_eq": eqH[keep]})
del X
log("1D liquid days (label observed)", len(DD), DD.low_type.value_counts().to_dict(), "equal LL", int((DD.d_low_eq & (DD.low_type == "LL")).sum()))

# ── 3. join + data contract ──
J = DD.merge(HD, on=["ticker", "date"], how="inner").copy()
J["era"] = np.select([J.date <= "2012-12-31", J.date <= "2021-12-31"], ["E1", "E2"], "E3")
rel_lo = (J.h_low / J.d_low - 1).abs(); rel_hi = (J.h_high / J.d_high - 1).abs()
J["low_match"] = rel_lo <= 1e-6; J["high_match"] = rel_hi <= 1e-6            # equal up to float rounding — the tables use only these days
J["confirmed_by_close"] = (J.low_hour + 3) <= J.nbars                        # the 3rd following 1H bar exists in the same session
R = {"days_1d_liquid": int(len(DD)), "days_joined": int(len(J)), "join_share_%": round(len(J) / len(DD) * 100, 1),
     "low_match_%": round(float(J.low_match.mean() * 100), 2), "high_match_%": round(float(J.high_match.mean() * 100), 2),
     "low_match_%_by_era": (J.groupby("era").low_match.mean() * 100).round(2).to_dict(),
     "low_within_%": {"exact": round(float((rel_lo == 0).mean() * 100), 2), "1e-6": round(float((rel_lo <= 1e-6).mean() * 100), 2),
                      "1e-4": round(float((rel_lo <= 1e-4).mean() * 100), 2), "2e-3": round(float((rel_lo <= 2e-3).mean() * 100), 2)},
     "days_nbars": J.nbars.clip(upper=8).value_counts().sort_index().astype(int).to_dict(),
     "low_hour_le4_not_confirmed": int(((J.low_hour <= 4) & ~J.confirmed_by_close & J.h_low_lab.isin([1, 2])).sum()),
     "1d_equal_share_%": {"LL": round(float(DD.d_low_eq[DD.low_type == "LL"].mean() * 100), 2), "LH": round(float(DD.d_high_eq[DD.high_type == "LH"].mean() * 100), 2)}}
log("contract", R)
J["d_low_t"] = np.select([J.low_type == "LL", J.low_type == "HL"], ["LL", "HL"], "none"); J["d_high_t"] = np.select([J.high_type == "HH", J.high_type == "LH"], ["HH", "LH"], "none")
J.to_parquet(f"{OUT}/day_link.parquet", index=False)
M = J[J.low_match]; MH = J[J.high_match]                     # tables on days where the 1H session low / high IS the daily low / high

def tab(df, by, col, vals):
    t = pd.crosstab(df[by], df[col]).reindex(columns=vals, fill_value=0); return t
L = {"contract": R, "eras": ["all", "E1", "E2", "E3"]}
# (a) hour of the day's low by 1D low type; hour of the day's high by 1D high type
for side, df, tcol, hcol, types in (("low", M, "d_low_t", "low_hour", ["LL", "HL", "none"]), ("high", MH, "d_high_t", "high_hour", ["HH", "LH", "none"])):
    L[f"hour_{side}"] = {}
    for e in L["eras"]:
        d = df if e == "all" else df[df.era == e]; t = pd.crosstab(d[tcol], d[hcol].clip(upper=7)).reindex(index=types, columns=range(1, 8), fill_value=0)
        L[f"hour_{side}"][e] = {ty: t.loc[ty].astype(int).tolist() for ty in types}
# (b) 1H label of the bar that made the day's low / high, by 1D type
LAB = {-1: "edge", 0: "none", 1: "LL", 2: "HL"}; LABH = {-1: "edge", 0: "none", 1: "HH", 2: "LH"}
# columns: low side [1H LL strict, 1H LL equal-to-previous, 1H HL, not a pivot, edge]; high side [1H HH, 1H LH strict, 1H LH equal, not a pivot, edge]
def labcols(d, lab, eq, low):
    return ([(lab == 1) & ~eq, (lab == 1) & eq, lab == 2, lab == 0, lab == -1] if low else [lab == 1, (lab == 2) & ~eq, (lab == 2) & eq, lab == 0, lab == -1])
L["h_lab_low"] = {e: {ty: [int(((d.d_low_t == ty) & cc).sum()) for cc in labcols(d, d.h_low_lab, d.h_low_eq, True)] for ty in ("LL", "HL", "none")}
                  for e, d in (("all", M), *((x, M[M.era == x]) for x in ("E1", "E2", "E3")))}
L["h_lab_high"] = {e: {ty: [int(((d.d_high_t == ty) & cc).sum()) for cc in labcols(d, d.h_high_lab, d.h_high_eq, False)] for ty in ("HH", "LH", "none")}
                   for e, d in (("all", MH), *((x, MH[MH.era == x]) for x in ("E1", "E2", "E3")))}
# (c) P(1D low type | low hour × the low bar is a confirmed 1H pivot low): confirmed before the daily close only when low_hour <= 4
M = M.assign(h_piv=M.h_low_lab.isin([1, 2]), h_lab=M.h_low_lab.map(LAB))
L["p_by_hour_piv"] = {}
for e in L["eras"]:
    d = M if e == "all" else M[M.era == e]
    g = d.groupby(["low_hour", "h_lab", "confirmed_by_close"]).d_low_t.value_counts().unstack(fill_value=0).reindex(columns=["LL", "HL", "none"], fill_value=0)
    L["p_by_hour_piv"][e] = [[int(h), lab, int(cf), *map(int, row)] for (h, lab, cf), row in zip(g.index, g.to_numpy()) if h <= 7]
# (d) 1H pivots per day by 1D type (distribution of n1h_LL + n1h_HL, capped at 4)
L["n1h_low"] = {ty: np.bincount((M.n1h_LL + M.n1h_HL)[M.d_low_t == ty].clip(upper=4), minlength=5).tolist() for ty in ("LL", "HL", "none")}
# (e) reverse: every 1H LL / HL bar → the 1D type of its day (on matched days, the low bar only vs any 1H pivot low of the day)
L["reverse"] = {ty: {"day_low_bar": M[M.h_low_lab == v].d_low_t.value_counts().reindex(["LL", "HL", "none"], fill_value=0).astype(int).tolist(),
                     "days_with_one": M[(M.n1h_LL if ty == "LL" else M.n1h_HL) > 0].d_low_t.value_counts().reindex(["LL", "HL", "none"], fill_value=0).astype(int).tolist()}
                for ty, v in (("LL", 1), ("HL", 2))}
log("tables done")

# ── 4. 1H 7-bar profile at the bar that made the daily low: 1D LL vs 1D HL vs intraday-only 1H pivot low (1D none) ──
CJ = json.load(open(f"{OUT}/cats.json")); FN = CJ["fields"]; POS = CJ["positions"]; A1 = json.load(open(f"{H}/atlas_1h.json"))
K = M[M.h_piv][["ticker", "low_ts", "d_low_t"]].rename(columns={"low_ts": "ts"})
c.register("K", K)
c.execute(f"CREATE VIEW WJ AS SELECT w.*, k.d_low_t FROM read_parquet('{OUT}/windows/*.parquet') w JOIN K k ON w.ticker = k.ticker AND w.ts = k.ts")
L["profile"] = {"groups": ["LL", "HL", "none"], "n": {g_: int(n_) for g_, n_ in c.execute("SELECT d_low_t, count(*) FROM WJ GROUP BY 1").fetchall()}, "fields": {}}
for f in FN:
    cats = A1["full_layers"][f]["cats"]; raw = CJ["cats"][f]; rem = {i: cats.index(v) for i, v in enumerate(raw) if v in cats}
    comp = {g_: [[0] * len(cats) for _ in POS] for g_ in ("LL", "HL", "none")}
    for j, p in enumerate(POS):
        for g_, v, n_ in c.execute(f'SELECT d_low_t, "f{p}_{f}", count(*) FROM WJ WHERE "f{p}_{f}" < 255 GROUP BY 1, 2').fetchall():
            if v in rem: comp[g_][j][rem[v]] = int(n_)
    L["profile"]["fields"][f] = {"cats": cats, "comp": comp}
log("profile", L["profile"]["n"])
json.dump(L, open(f"{H}/link.json", "w"), separators=(",", ":"), ensure_ascii=False)

# ── 5. printed summary ──
pd.set_option("display.width", 220)
def pct(v): v = np.asarray(v, float); return (v / v.sum() * 100).round(1)
print("\nhour of the daily LOW (share %, matched days):")
for ty, v in L["hour_low"]["all"].items(): print(f"  {ty:5}", pct(v), "n", sum(v))
print("hour of the daily HIGH:")
for ty, v in L["hour_high"]["all"].items(): print(f"  {ty:5}", pct(v), "n", sum(v))
print("\n1H label of the daily-low bar  [1H LL, 1H HL, not pivot, edge] %:")
for ty, v in L["h_lab_low"]["all"].items(): print(f"  1D {ty:5}", pct(v), "n", sum(v))
print("\nP(1D LL / HL) by low hour × 1H label of the low bar (all eras; confirmed before close only for hour <= 4):")
P = pd.DataFrame(L["p_by_hour_piv"]["all"], columns=["hour", "h_lab", "conf", "LL", "HL", "none"]); P["n"] = P[["LL", "HL", "none"]].sum(1)
P["P_LL_%"] = (P.LL / P.n * 100).round(2); P["P_HL_%"] = (P.HL / P.n * 100).round(2); print(P[P.h_lab != "edge"].to_string(index=False))
base = M.d_low_t.value_counts(normalize=True) * 100; print("base P(1D LL) % on matched days", round(base.get("LL", 0), 2), "HL", round(base.get("HL", 0), 2))
for e in ("E1", "E2", "E3"):
    P = pd.DataFrame(L["p_by_hour_piv"][e], columns=["hour", "h_lab", "conf", "LL", "HL", "none"]).groupby(["hour", "h_lab"])[["LL", "HL", "none"]].sum().reset_index()
    P["n"] = P[["LL", "HL", "none"]].sum(1); q = P[P.h_lab == "LL"].set_index("hour"); print(f"  {e} P(1D LL | 1H LL at hour h) %:", (q.LL / q.n * 100).round(1).to_dict())
print("\n1H pivot lows per day (0,1,2,3,4+) %:", {ty: pct(v).tolist() for ty, v in L["n1h_low"].items()})
print("reverse (1D type of the day) [LL, HL, none] %:", {ty: {k: pct(v).tolist() for k, v in d.items()} for ty, d in L["reverse"].items()})
json.dump({"contract": R, "profile_n": L["profile"]["n"]}, open(f"{H}/day_link_RESULT.json", "w"), indent=1)
log("done")
