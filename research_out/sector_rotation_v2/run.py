"""SECTOR_ROTATION_V2 backtest (spec.json) — V1 code with leaders = the 5 BIGGEST names by dollar volume. usage: backend/.venv/bin/python research_out/sector_rotation_v1/run.py → RESULT.json + printed tables
Step 0: ETF closes (SPY + XL*) from Massive grouped_daily_1d → data/etf_closes.parquet (cached).
Step 1: date × series matrices of open / close / dollar volume from the lake; sector per series.
Step 2: monthly portfolios (main variant + grid + SECTOR_IDX + EW_ALL), daily equity, metrics."""
import os, sys, json, glob, gzip, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{ROOT}/backend")
SP = json.load(open(f"{H}/spec.json"))
t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
ETFS = ["SPY", "XLK", "XLF", "XLE", "XLV", "XLI", "XLY", "XLP", "XLU", "XLB", "XLRE", "XLC"]
SECT_ETF = {"Technology": "XLK", "Financials": "XLF", "Energy": "XLE", "Healthcare": "XLV", "Industrials": "XLI", "Consumer Discretionary": "XLY",
            "Consumer Staples": "XLP", "Utilities": "XLU", "Materials": "XLB", "Real Estate": "XLRE", "Communication Services": "XLC"}
# ── step 0: ETF closes ──
EF = f"{H}/data/etf_closes.parquet"
if not os.path.exists(EF):
    rows = []
    for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
        d = os.path.basename(p)[:10]
        for r in json.load(gzip.open(p)):
            if r.get("T") in ETFS:
                rows.append((d, r["T"], r["c"]))
    pd.DataFrame(rows, columns=["d", "T", "c"]).pivot_table(index="d", columns="T", values="c").to_parquet(EF)
ETF = pd.read_parquet(EF); log("ETF closes", ETF.shape, ETF.index.min(), ETF.index.max())
# ── step 1: lake matrices ──
from analytics import paths
from analytics.engine import Store
st = Store.get(); tid = np.asarray(st.tid).astype(np.int64); day = np.asarray(st.day).astype(np.int64)
dstr = np.asarray([str(x)[:10] for x in st.days]); ND = len(dstr)
B = pd.read_parquet(paths.BARS, columns=["sym", "open", "close", "avg_vol_20d"])
sym = B.sym.astype(str).str.split("~").str[0].to_numpy(); o = B.open.to_numpy(np.float32); c = B.close.to_numpy(np.float32); dv = (B.close * B.avg_vol_20d).to_numpy(np.float32); del B
NS = int(tid.max()) + 1
O = np.full((ND, NS), np.nan, np.float32); C = np.full((ND, NS), np.nan, np.float32); DV = np.full((ND, NS), np.nan, np.float32)
O[day, tid] = o; C[day, tid] = c; DV[day, tid] = dv; del o, c, dv
ser_sym = pd.Series(sym).groupby(tid).last().reindex(range(NS)).fillna("").to_numpy()
smap = {}
for f in ("sector_map_delisted.json", "sector_map_ext.json", "sector_map.json"):        # later files win
    m = json.load(open(f"{ROOT}/data/{f}")); smap.update({k: v for k, v in m.items() if isinstance(v, str) and v})
SECT = sorted(set(SECT_ETF))
sec = np.array([SECT.index(smap[s]) if smap.get(s) in SECT else -1 for s in ser_sym]); log("matrices", O.shape, "series with sector", int((sec >= 0).sum()))
first = int(np.searchsorted(dstr, "2003-06-01"))
ok_days = np.arange(ND) >= first
# month-end decision days (last trading day of each month) from 2004-01 on, with a next day available
mon = pd.Series(dstr).str[:7].to_numpy()
me = np.flatnonzero((mon[:-1] != mon[1:]) & (dstr[:-1] >= "2003-12-01")); me = me[me + 1 < ND]
log("month-ends", len(me), dstr[me[0]], dstr[me[-1]])
# ── contract: sector coverage of the liquid set per year ──
def liquid(t):
    v = DV[t].copy(); v[~(C[t] >= 5)] = np.nan
    k = np.flatnonzero(np.isfinite(v))
    return k[np.argsort(-v[k])[:1000]]
cov = {}
for t in me:
    L = liquid(t); cov.setdefault(dstr[t][:4], []).append(float((sec[L] >= 0).mean()))
COV = {y: round(float(np.mean(v)) * 100, 1) for y, v in cov.items()}; log("sector coverage % by year", COV)


def mom(t, L, n):
    a = C[t, L]; b = C[t - n, L] if t - n >= 0 else np.full(len(L), np.nan)
    return a / b - 1


def hold_path(t, tn, J):
    """equal-weight buy-and-hold from open[t+1] to open[tn+1]; returns daily values (index t+1 .. tn+1) of the basket (start 1.0)."""
    if len(J) == 0:
        return np.ones(tn - t + 1, np.float64), np.zeros(0)
    e = O[t + 1, J].astype(np.float64)
    Ck = C[t + 1:tn + 1, J].astype(np.float64)
    Ck = pd.DataFrame(Ck).ffill().to_numpy()                             # delisted / halted → last close carried
    ex = O[tn + 1, J].astype(np.float64); last = Ck[-1]
    ex = np.where(np.isfinite(ex), ex, last)
    good = np.isfinite(e) & (e > 0)
    if not good.any():
        return np.ones(tn - t + 1, np.float64), np.zeros(0)
    e = e[good]; Ck = Ck[:, good]; ex = ex[good]
    V = np.vstack([Ck / e, ex / e]); V = pd.DataFrame(V).ffill().fillna(1.0).to_numpy()
    w_end = V[-1] / V[-1].sum()
    return V.mean(1), w_end


def run(K, Ls, mode):
    """mode: 'stocks' (top-5 leaders per chosen sector) · 'sector_idx' (all liquid names of the chosen sectors) · 'ew_all'."""
    eq = []; dates = []; base = 1.0; prev = {}; picks = []
    for i in range(len(me) - 1):
        t, tn = me[i], me[i + 1]
        L = liquid(t)
        if mode == "ew_all":
            J = L[np.isfinite(C[t, L])]; chosen = []
        elif mode == "big10_all":
            J = L[np.isfinite(C[t, L])][:10]; chosen = []                      # L is sorted by dollar volume, largest first
        elif mode == "big5_each":
            J = []; chosen = []
            for s in range(len(SECT)):
                Ls_ = L[(sec[L] == s) & np.isfinite(C[t, L])]; J += list(Ls_[:5])
            J = np.array(J, dtype=np.int64)
        else:
            s63 = mom(t, L, Ls); sl = sec[L]
            ss = {s: np.nanmean(s63[(sl == s)]) for s in range(len(SECT)) if np.isfinite(s63[sl == s]).sum() >= 5}
            chosen = sorted(ss, key=lambda s: -ss[s])[:K]
            J = []
            for s in chosen:
                Ls_ = L[sec[L] == s]
                if mode == "stocks":
                    v = DV[t, Ls_]; k = np.isfinite(v) & np.isfinite(C[t, Ls_])       # V2: biggest by dollar volume
                    J += list(Ls_[k][np.argsort(-v[k])[:5]])
                else:
                    J += list(Ls_[np.isfinite(C[t, Ls_])])
            J = np.array(J, dtype=np.int64)
        path, w_end = hold_path(t, tn, J)
        new = {int(j): 1 / len(J) for j in J} if len(J) else {}
        turn = sum(abs(new.get(k, 0) - prev.get(k, 0)) for k in set(new) | set(prev))
        cost = 0.001 * turn
        base = base * (1 - cost)
        # closes t+1 .. tn belong to this month's basket; the exit at open tn+1 becomes the next month's base (no duplicate dates)
        eq += list(base * path[:-1]); dates += list(dstr[t + 1:tn + 1]); base = base * path[-1]
        prev = {int(j): float(w) for j, w in zip(J[np.isfinite(O[t + 1, J]) & (O[t + 1, J] > 0)], w_end)} if len(w_end) else {}
        picks.append((dstr[t], [SECT[s] for s in chosen], [ser_sym[j] for j in J] if mode == "stocks" else len(J)))
    return pd.Series(eq, index=dates), picks


def metrics(s):
    out = {}
    for w, (lo, hi) in list(SP["windows"].items()) + [("ALL", ("2004-01-02", "2026-11-30"))]:
        x = s[(s.index >= lo) & (s.index <= hi)]
        if len(x) < 50: continue
        r = x.pct_change().dropna(); yrs = len(r) / 252
        out[w] = {"cagr": round(float((x.iloc[-1] / x.iloc[0]) ** (1 / yrs) - 1) * 100, 2), "vol": round(float(r.std() * np.sqrt(252) * 100), 1),
                  "sharpe": round(float(r.mean() / r.std() * np.sqrt(252)), 2) if r.std() > 0 else None,
                  "maxdd": round(float((x / x.cummax() - 1).min() * 100), 1)}
    yr = s.groupby(s.index.str[:4]).last() / s.groupby(s.index.str[:4]).first() - 1
    out["years"] = (yr * 100).round(1).to_dict()
    for nm, (lo, hi) in {"2008": ("2008-01-02", "2008-12-31"), "covid": ("2020-02-19", "2020-03-23"), "2022": ("2022-01-03", "2022-12-30")}.items():
        x = s[(s.index >= lo) & (s.index <= hi)]
        if len(x) > 2: out[f"crisis_{nm}"] = round(float(x.iloc[-1] / x.iloc[0] - 1) * 100, 1)
    return out


RES = {"name": SP["name"], "coverage_pct_by_year": COV, "runs": {}, "grid": {}}
# SPY benchmark (price, and + 1.8 %/yr)
spy = ETF["SPY"].dropna(); spy = spy[spy.index >= "2004-01-02"]
spy_div = spy * np.exp(np.arange(len(spy)) * np.log(1.018) / 252)
RES["runs"]["SPY_price"] = metrics(spy); RES["runs"]["SPY_div1.8"] = metrics(spy_div)
log("SPY", RES["runs"]["SPY_div1.8"]["ALL"])
EQ = {}
for nm, (K, Ls, mode) in {"MAIN_K2_L63_top5": (2, 63, "stocks"), "SECTOR_IDX_K2_L63": (2, 63, "sector_idx"), "EW_ALL": (0, 63, "ew_all"),
                          "BIG10_ALL": (0, 63, "big10_all"), "BIG5_EACH": (0, 63, "big5_each")}.items():
    eq, picks = run(K, Ls, mode); EQ[nm] = eq; RES["runs"][nm] = metrics(eq)
    if nm.startswith("MAIN"):
        RES["main_picks_last24"] = picks[-24:]
        sc = pd.Series([p[1][0] for p in picks if p[1]]).value_counts(); RES["main_top_sector_counts"] = sc.to_dict()
    log(nm, RES["runs"][nm]["ALL"])
for K in (1, 2, 3):
    for Ls in (63, 126):
        nm = f"K{K}_L{Ls}"
        if (K, Ls) == (2, 63): RES["grid"][nm] = {w: RES["runs"]["MAIN_K2_L63_top5"][w] for w in ("MINE", "VERIFY", "HOLDOUT", "ALL")}; continue
        eq, _ = run(K, Ls, "stocks"); m = metrics(eq); RES["grid"][nm] = {w: m[w] for w in ("MINE", "VERIFY", "HOLDOUT", "ALL")}
        log(nm, m["ALL"])
CORR_SKIP = True   # V2: the ETF check is identical to V1 (see sector_rotation_v1/RESULT.json)
# ETF check: constructed sector index (equal-weight liquid names, daily) vs XL* daily returns
corr = {}
for s, etf in ([] if CORR_SKIP else SECT_ETF.items()):
    if etf not in ETF.columns: continue
    si = SECT.index(s)
    # daily equal-weight return of the sector's names that are in that month's liquid set (approx: liquid at the month start)
    vals = []
    for i in range(len(me) - 1):
        t, tn = me[i], me[i + 1]; L = liquid(t); J = L[sec[L] == si]
        if len(J) < 5: continue
        R = C[t + 1:tn + 1, J] / C[t:tn, J] - 1; r = np.nanmean(R, axis=1)
        vals += list(zip(dstr[t + 1:tn + 1], r))
    ser = pd.Series(dict(vals)); er = ETF[etf].pct_change(); jj = ser.index.intersection(er.dropna().index)
    if len(jj) > 100: corr[s] = round(float(np.corrcoef(ser[jj].astype(float), er[jj].astype(float))[0, 1]), 3)
RES["sector_index_vs_etf_corr"] = corr; log("ETF corr", corr)
m, sp = RES["runs"]["MAIN_K2_L63_top5"], RES["runs"]["SPY_div1.8"]
beat = {w: (m[w]["cagr"] > sp[w]["cagr"]) and (m[w]["sharpe"] > sp[w]["sharpe"]) for w in ("MINE", "VERIFY")}
RES["verdict"] = "BETTER" if all(beat.values()) else ("MIXED" if any(beat.values()) else "WORSE"); RES["beat"] = beat
pd.DataFrame(EQ).to_parquet(f"{H}/data/equity.parquet")
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("VERDICT", RES["verdict"], beat)
