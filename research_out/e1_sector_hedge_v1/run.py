"""E1_SECTOR_HEDGE_V1 — the sealed run (SPEC.md, 0d6921b). Trades rebuilt exactly as E1_ACCOUNT_V1 (lines below copied from e1_account_v1/run.py)."""
import os, sys, json, time
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2, block_bound, day_bound, S_                              # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"; EARN = f"{RO}/earn_stage0_v1/data"
MINE, VER, HOLD, FULL = ("2013-01-02", "2018-12-31"), ("2019-01-02", "2023-12-29"), ("2024-01-02", "2026-10-28"), ("2013-01-02", "2026-10-28")
ALPHA = 0.05 / 3; SW = 0.0001
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book2(first="2013-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; o, h, l, c = bk.o, bk.h, bk.l, bk.c
same_prev = np.r_[False, tk[1:] == tk[:-1]]
log("frame", n, "eligible", int(bk.ok.sum()))

# ---- SPY total return
sp = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet").set_index("d")
dv = pd.read_parquet(f"{RO}/e1_account_v1/data/spy_div.parquet").groupby("ex_dividend_date").cash_amount.sum()
div = dv.reindex(sp.index).fillna(0.0).to_numpy(); print("div ex-dates not on a SPY session:", int((~dv.index.isin(sp.index)).sum()), flush=True)
fac = np.r_[1.0, (sp.close.to_numpy()[1:] + div[1:]) / sp.close.to_numpy()[:-1]]
trc = pd.Series(np.cumprod(fac) / sp.close.iloc[0] * sp.close.iloc[0], index=sp.index)           # TR close index
tri = trc / sp.close; tro = sp.open * tri                                                       # TR open on the same scale
TRC, TRO = trc.to_dict(), tro.to_dict()

# ---- E1 events (e123.py path)
spy_c = sp.close
Dprev = np.r_[np.array([""], dtype=object), D[:-1]]
spy_r = spy_c.reindex(D).to_numpy() / spy_c.reindex(Dprev).to_numpy() - 1
cp = np.r_[np.nan, c[:-1]]; atr_prev = np.r_[np.nan, bk.atrp[:-1]]
AR = np.where(same_prev, (c / cp - 1 - spy_r) / atr_prev, np.nan)
E = pd.read_parquet(f"{EARN}/earn_timing.parquet")
SYMC, SYMU = pd.factorize(bk.B.sym.to_numpy()); DAYS = np.unique(D); DC = np.searchsorted(DAYS, D)
KEYS = SYMC.astype(np.int64) * 10000 + DC; ORD = np.argsort(KEYS, kind="stable"); SK = KEYS[ORD]; SYMIX = pd.Index(SYMU)


def row_of(sym, d):
    sym = np.asarray(sym, object); d = np.asarray(d, object); ok = pd.notna(d) & pd.notna(sym)
    out = np.full(len(sym), np.nan); sc = SYMIX.get_indexer(sym[ok]); dd = d[ok].astype(str)
    dc = np.searchsorted(DAYS, dd, side="left"); dc_ok = (dc < len(DAYS)) & (DAYS[np.minimum(dc, len(DAYS) - 1)] == dd)
    q = sc.astype(np.int64) * 10000 + dc; pos = np.minimum(np.searchsorted(SK, q), len(SK) - 1)
    hit = (sc >= 0) & dc_ok & (SK[pos] == q); r = np.full(len(q), np.nan); r[hit] = ORD[pos[hit]]; out[ok] = r
    return out


E = E[E.timing_class == "HIGH"].copy(); E["R"] = E.reaction_session
E["r"] = row_of(E.ticker_asof_event.to_numpy(), E.R.to_numpy())
X = E[E.r.notna()].copy(); X["r"] = X.r.astype(np.int64)
X = X[np.isfinite(AR[X.r]) & bk.ok[X.r]].drop_duplicates("r"); X["ar"] = AR[X.r]
mineH = X[bk.in_window(X.r.to_numpy(), *MINE)]
AR_CUT = float(np.quantile(mineH.ar, 0.90)); log("AR cut", AR_CUT); assert abs(AR_CUT - 2.9523) < 1e-3
E1 = X[X.ar >= AR_CUT].sort_values("r").reset_index(drop=True)
E1["amc"] = E1.timing_rule.fillna("").str.contains("AMC")
log("E1 events", len(E1))


@njit(cache=False)
def trail_kind(o, h, l, c, atrp, idx, ends_of, S):
    out = np.full(len(idx), np.nan); xb = np.full(len(idx), -1); kd = np.full(len(idx), -1)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S)
        if not (e > 0): continue
        tr = atrp[b] * 12.0
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend); r = np.nan; q = b + 1; kk = 2
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S; kk = 0; break
            if l[q] <= hd: r = -0.15 - S; kk = 1; break
            ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S; kk = 0; break
            if l[q] <= ts: r = ts / e - 1 - S; kk = 1; break
            pk = max(pk, h[q])
        if r != r: r = c[end - 1] / e - 1 - S; q = end - 1; kk = 2
        out[k] = r; xb[k] = q; kd[k] = kk
    return out, xb, kd


el = np.flatnonzero(bk.ok).astype(np.int64)
RT, XB, KD = trail_kind(o, h, l, c, bk.atrp, el, bk.ends_of, S_)
R_all = np.full(n, np.nan); XB_all = np.full(n, -1); KD_all = np.full(n, -1)
R_all[el] = RT * 100; XB_all[el] = XB; KD_all[el] = KD
chk = np.nanmax(np.abs(R_all[el] - bk.R2[el])); log("trail_kind vs Book2 R2 max abs diff", chk); assert chk < 1e-9



# ---- ETF total-return indices (Massive 1D + dividends)
EP = pd.read_parquet(f"{H}/data/etf_1d.parquet"); EDV = pd.read_parquet(f"{H}/data/etf_div.parquet")
TRO_E, TRC_E, FIRST = {}, {}, {}
for etf, g in EP.groupby("etf"):
    g = g.drop_duplicates("d").sort_values("d").set_index("d")
    dv_ = EDV[EDV.etf == etf].groupby("ex_dividend_date").cash_amount.sum().reindex(g.index).fillna(0.0).to_numpy()
    f = np.r_[1.0, (g.c.to_numpy()[1:] + dv_[1:]) / g.c.to_numpy()[:-1]]; trc_ = np.cumprod(f)
    TRC_E[etf] = dict(zip(g.index, trc_)); TRO_E[etf] = dict(zip(g.index, g.o.to_numpy() * trc_ / g.c.to_numpy())); FIRST[etf] = g.index[0]


def sic_label(s):
    try: s = int(s)
    except (TypeError, ValueError): return "SPY"
    R = [((100, 999), "XLP"), ((1000, 1099), "XLB"), ((1400, 1499), "XLB"), ((1200, 1399), "XLE"), ((1500, 1799), "XLI"), ((2000, 2199), "XLP"),
         ((2200, 2399), "XLY"), ((2400, 2499), "XLB"), ((2600, 2699), "XLB"), ((2500, 2599), "XLY"), ((2700, 2799), "COMM"), ((2800, 2829), "XLB"),
         ((2850, 2899), "XLB"), ((2830, 2839), "XLV"), ((2840, 2849), "XLP"), ((2900, 2999), "XLE"), ((3000, 3099), "XLB"), ((3200, 3399), "XLB"),
         ((3100, 3199), "XLY"), ((3400, 3569), "XLI"), ((3570, 3579), "XLK"), ((3580, 3629), "XLI"), ((3630, 3659), "XLY"), ((3660, 3679), "XLK"),
         ((3680, 3699), "XLI"), ((3710, 3719), "XLY"), ((3720, 3799), "XLI"), ((3800, 3819), "XLI"), ((3820, 3829), "XLK"), ((3830, 3859), "XLV"),
         ((3860, 3999), "XLY"), ((4000, 4799), "XLI"), ((4800, 4899), "COMM"), ((4920, 4925), "XLE"), ((4950, 4961), "XLI"), ((4900, 4999), "XLU"),
         ((5120, 5129), "XLV"), ((5140, 5149), "XLP"), ((5170, 5179), "XLE"), ((5000, 5199), "XLI"), ((5400, 5499), "XLP"), ((5910, 5919), "XLP"),
         ((5200, 5999), "XLY"), ((6798, 6798), "REIT"), ((6500, 6599), "REIT"), ((6000, 6499), "XLF"), ((6700, 6799), "XLF"), ((7000, 7299), "XLY"),
         ((7310, 7319), "COMM"), ((7370, 7379), "XLK"), ((7300, 7399), "XLI"), ((7500, 7599), "XLY"), ((7800, 7899), "COMM"), ((7900, 7999), "XLY"),
         ((8000, 8099), "XLV"), ((8200, 8299), "XLY"), ((8000, 8999), "XLI")]
    for (a, b), lab in R:
        if a <= s <= b: return lab
    return "SPY"


SIC = pd.read_parquet(f"{H}/data/cik_sic.parquet").set_index("cik").sic.to_dict()
E1["cik10"] = E1.cik.astype(str).str.zfill(10); E1["label"] = [sic_label(SIC.get(x)) for x in E1.cik10]


def etf_for(label, ed):
    if label == "COMM": e = "XLC" if ed >= "2018-06-19" else "XLK"
    elif label == "REIT": e = "XLRE" if ed >= "2015-10-08" else "XLF"
    else: e = label
    return e if (e in TRO_E and ed >= FIRST[e]) else "SPY"


ix = E1.r.to_numpy(np.int64); xb = XB_all[ix]; kd = KD_all[ix]
T = pd.DataFrame({"r": ix, "tk": tk[ix], "q0": ix + 1, "xb": xb, "kd": kd, "ed": D[ix + 1], "xd": D[xb], "ret": R_all[ix],
                  "amc": E1.amc.to_numpy(), "band": bk.band[ix], "label": E1.label.to_numpy()})
T["etf"] = [etf_for(a, b) for a, b in zip(T.label, T.ed)]


def leg(etf, ed, xd, k):
    a = TRO_E[etf].get(ed); b = (TRO_E[etf] if k == 0 else TRC_E[etf]).get(xd)
    return np.nan if (a is None or b is None) else (b / a - 1) * 100


T["h_sec"] = T.ret - np.array([leg(e, a, b, k) for e, a, b, k in zip(T.etf, T.ed, T.xd, T.kd)])
T["h_iwm"] = T.ret - np.array([leg("IWM", a, b, k) for a, b, k in zip(T.ed, T.xd, T.kd)])
T["h_spy"] = T.ret - np.array([leg("SPY", a, b, k) for a, b, k in zip(T.ed, T.xd, T.kd)])
T["W"] = np.select([(T.ed >= a) & (T.ed <= b) for a, b in (MINE, VER, HOLD)], ["MINE", "VERIFY", "HOLDOUT"], "")
res = {"spec": "SPEC.md (0d6921b)", "n_E1": int(len(T)), "windows_n": T.W.value_counts().to_dict(),
       "missing_legs": {k: int(T[k].isna().sum()) for k in ("h_sec", "h_iwm", "h_spy")},
       "label_share": T.label.value_counts(normalize=True).round(4).to_dict(), "etf_share": T.etf.value_counts(normalize=True).round(4).to_dict(),
       "share_hedged_with_SPY": round(float((T.etf == "SPY").mean()), 4)}
log("labels", res["label_share"]); log("missing legs", res["missing_legs"])

mine = float(T.h_sec[T.W == "MINE"].mean()); stop = mine <= 0
res["first_test"] = {"MINE_sector_hedged_mean": round(mine, 3), "STOP": bool(stop)}; log("first test", res["first_test"])
MV = T[T.W.isin(["MINE", "VERIFY"])]


def test_mean(col):
    m = MV[np.isfinite(MV[col])]; x = m[col].to_numpy(); d = m.ed.to_numpy(); yy = m.groupby(m.ed.str[:4])[col].mean()
    r = {"n": int(len(x)), "mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3), "block_bound": round(block_bound(x, d, ALPHA), 3),
         "day_bound": round(day_bound(x, d, ALPHA), 3), "MINE": round(float(T[col][T.W == "MINE"].mean()), 3), "VERIFY": round(float(T[col][T.W == "VERIFY"].mean()), 3),
         "HOLDOUT": round(float(T[col][T.W == "HOLDOUT"].mean()), 3), "years_pos": f"{int((yy > 0).sum())}/{len(yy)}", "yearly": {k: round(float(v), 2) for k, v in yy.items()},
         "days": int(m.ed.nunique()), "tickers": int(m.tk.nunique())}
    r["verdict"] = "PASS" if ((not stop) and r["block_bound"] > 0 and r["MINE"] > 0 and r["VERIFY"] > 0 and int((yy > 0).sum()) >= 8 and r["days"] >= 200 and r["tickers"] >= 100) else "FAIL"
    return r


res["H1"] = test_mean("h_sec"); res["H2"] = test_mean("h_iwm"); res["ref_SPY_hedge"] = test_mean("h_spy"); res["ref_SPY_hedge"].pop("verdict")
for k in ("H1", "H2", "ref_SPY_hedge"): log(k, {a: b for a, b in res[k].items() if a != "yearly"})
res["desc"] = {"by_label": {lab: {"n": int((MV.label == lab).sum()), "h_sec": round(float(MV.h_sec[MV.label == lab].mean()), 3), "h_spy": round(float(MV.h_spy[MV.label == lab].mean()), 3)}
                            for lab in sorted(MV.label.unique())},
               "by_session": {k: round(float(MV.h_sec[m].mean()), 3) for k, m in (("AMC", MV.amc), ("BMO", ~MV.amc))},
               "by_band": {bl: {"n": int((MV.band == b).sum()), "h_sec": round(float(MV.h_sec[MV.band == b].mean()), 3)} for b, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}}

# ---- H3: long E1 / short sector ETF, K = 10
CAL = np.array(sorted(TRC_E["SPY"].keys())); BORROW = 0.005 / 252; SWE = 0.0001


def simulate(lo, hi, key, K=10):
    days = CAL[(CAL >= lo) & (CAL <= hi)]
    Tw = T.assign(k=key); Tw = Tw[(Tw.ed >= lo) & (Tw.ed <= hi)].sort_values(["ed", "k"]); by_day = {dd: g for dd, g in Tw.groupby("ed", sort=False)}
    cash = 100.0; openp = {}; eq = []; prev_eq = 100.0
    for t in days:
        if t in by_day:
            for row in by_day[t].itertuples(index=False):
                if row.tk in openp or len(openp) >= K: continue
                if TRO_E[row.etf].get(t) is None: continue
                size = prev_eq / K; e = o[row.q0] * (1 + S_); eo = TRO_E[row.etf][t]
                cash += -size + size * (1 - SWE)
                openp[row.tk] = {"size": size, "sh": size / e, "su": size / eo, "etf": row.etf, "j": row.q0, "xb": row.xb, "xd": row.xd, "kd": row.kd, "ret": row.ret}
        for k_ in [k_ for k_, p in openp.items() if p["xd"] == t]:
            p = openp.pop(k_); px = (TRO_E if p["kd"] == 0 else TRC_E)[p["etf"]].get(t, TRC_E[p["etf"]].get(t))
            cash += p["size"] * (1 + p["ret"] / 100) - p["su"] * px * (1 + SWE)
        val = 0.0
        for p in openp.values():
            j = p["j"]
            while j + 1 <= p["xb"] and D[j + 1] <= t: j += 1
            p["j"] = j; ec = TRC_E[p["etf"]].get(t)
            if ec is not None: p["ec"] = ec
            ecv = p.get("ec", TRO_E[p["etf"]].get(t, 0.0)); cash -= BORROW * p["su"] * ecv
            val += p["sh"] * c[j] - p["su"] * ecv
        prev_eq = cash + val; eq.append(prev_eq)
    s = pd.Series(eq, index=days); r = s.pct_change().dropna()
    return {"cagr": float(((max(s.iloc[-1], 1e-9) / 100.0) ** (252 / len(s)) - 1) * 100), "max_dd": float((s / s.cummax() - 1).min() * 100),
            "sharpe": float(r.mean() / r.std() * np.sqrt(252))}


acc = {}
for w, W in (("MINE", MINE), ("VERIFY", VER), ("HOLDOUT", HOLD), ("FULL", FULL)):
    seeds = range(1, 201) if w in ("MINE", "VERIFY") else range(1, 51)
    df = pd.DataFrame([simulate(*W, np.random.default_rng(sd).random(len(T))) for sd in seeds])
    acc[w] = {"median": {k: round(float(df[k].median()), 2) for k in ("cagr", "sharpe", "max_dd")}, "cagr_p10_p90": [round(float(np.percentile(df.cagr, p)), 2) for p in (10, 90)],
              "share_cagr_pos": round(float((df.cagr > 0).mean()), 3), "n_runs": int(len(df))}
    log("H3", w, acc[w])
res["H3_account"] = acc
ok3 = (not stop) and all(acc[w]["median"]["cagr"] > 0 and acc[w]["median"]["sharpe"] >= 0.5 and acc[w]["share_cagr_pos"] >= 0.75 for w in ("MINE", "VERIFY"))
res["verdict_summary"] = {"first_test": "STOP" if stop else "pass", "H1_sector_hedged": res["H1"]["verdict"], "H2_iwm_hedged": res["H2"]["verdict"],
                          "H3_hedged_account": "PASS" if ok3 else "FAIL"}
log("verdicts", res["verdict_summary"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
