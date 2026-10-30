"""E1_ACCOUNT_V1 — the sealed run (SPEC.md, 7e33e82). One run; HOLDOUT descriptive.
E1 events rebuilt exactly as EARN_E123_V1 (e123.py): Book2 frame 2013-01-02..2026-10-28, HIGH timing, AR ≥ MINE p90."""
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
dv = pd.read_parquet(f"{H}/data/spy_div.parquet").groupby("ex_dividend_date").cash_amount.sum()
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


def trades(ix):
    """trade table for signal rows ix: entry row q0 = ix+1."""
    ix = np.asarray(ix, np.int64); xb = XB_all[ix]; kd = KD_all[ix]
    ed = D[ix + 1]; xd = D[xb]
    s_in = np.array([TRO[d] for d in ed]); s_out = np.array([TRO[d] if k == 0 else TRC[d] for d, k in zip(xd, kd)])
    return pd.DataFrame({"r": ix, "tk": tk[ix], "q0": ix + 1, "xb": xb, "ed": ed, "xd": xd, "ret": R_all[ix], "spy": (s_out / s_in - 1) * 100})


T = trades(E1.r.to_numpy()); T["amc"] = E1.amc.to_numpy(); T["band"] = bk.band[T.r]; T["hedged"] = T.ret - T.spy
T["W"] = np.select([(T.ed >= a) & (T.ed <= b) for a, b in (MINE, VER, HOLD)], ["MINE", "VERIFY", "HOLDOUT"], "")
log("trades", T.W.value_counts().to_dict())
res = {"spec": "SPEC.md (7e33e82)", "AR_cut": round(AR_CUT, 4), "n_E1": int(len(T)), "windows_n": T.W.value_counts().to_dict()}

# ---- first test + T1
mine = float(T.hedged[T.W == "MINE"].mean()); stop = mine <= 0
res["first_test"] = {"MINE_hedged_mean": round(mine, 3), "STOP": bool(stop)}; log("first test", res["first_test"])
mv = T[T.W.isin(["MINE", "VERIFY"])]; x = mv.hedged.to_numpy(); d = mv.ed.to_numpy()
yy = mv.groupby(mv.ed.str[:4]).hedged.mean()
t1 = {"n": int(len(x)), "mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3), "block_bound": round(block_bound(x, d, ALPHA), 3),
      "day_bound": round(day_bound(x, d, ALPHA), 3), "MINE": round(mine, 3), "VERIFY": round(float(T.hedged[T.W == "VERIFY"].mean()), 3),
      "HOLDOUT": round(float(T.hedged[T.W == "HOLDOUT"].mean()), 3), "years_pos": f"{int((yy > 0).sum())}/{len(yy)}",
      "yearly": {k: round(float(v), 2) for k, v in yy.items()}, "days": int(mv.ed.nunique()), "tickers": int(mv.tk.nunique()),
      "raw_ret_mean": round(float(mv.ret.mean()), 3), "spy_same_window_mean": round(float(mv.spy.mean()), 3)}
t1["verdict"] = "PASS" if ((not stop) and t1["block_bound"] > 0 and t1["MINE"] > 0 and t1["VERIFY"] > 0 and int((yy > 0).sum()) >= 8
                           and t1["days"] >= 200 and t1["tickers"] >= 100) else "FAIL"
res["T1"] = t1; log("T1", {k: v for k, v in t1.items() if k != "yearly"})
res["T1_desc"] = {"by_session": {k: {"n": int(m.sum()), "hedged": round(float(mv.hedged[m].mean()), 3)} for k, m in (("AMC", mv.amc), ("BMO", ~mv.amc))},
                  "by_band": {bl: {"n": int((mv.band == b).sum()), "hedged": round(float(mv.hedged[mv.band == b].mean()), 3)}
                              for b, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}}

# ---- account simulation
CAL = np.array(sp.index)


def simulate(Tw, lo, hi, K, key, idle_spy=True):
    days = CAL[(CAL >= lo) & (CAL <= hi)]
    Tw = Tw.assign(k=key); Tw = Tw[(Tw.ed >= lo) & (Tw.ed <= hi)].sort_values(["ed", "k"])
    by_day = {dd: g for dd, g in Tw.groupby("ed", sort=False)}
    tro = (lambda dd: TRO[dd]) if idle_spy else (lambda dd: 1.0); trc = (lambda dd: TRC[dd]) if idle_spy else (lambda dd: 1.0)
    sw = SW if idle_spy else 0.0
    u = 100.0 / tro(days[0]); openp = {}; eq = []; prev_eq = 100.0; skipped = 0; taken = 0; nopen = []
    for t in days:
        if t in by_day:
            for row in by_day[t].itertuples(index=False):
                if row.tk in openp or len(openp) >= K: skipped += 1; continue
                size = prev_eq / K; avail = u * tro(t) * (1 - sw)
                if avail < 0.5 * size: skipped += 1; continue
                size = min(size, avail); u -= size / ((1 - sw) * tro(t))
                e = o[row.q0] * (1 + S_)
                openp[row.tk] = {"val": size, "sh": size / e, "j": row.q0, "xb": row.xb, "xd": row.xd, "ret": row.ret}; taken += 1
        for k_ in [k_ for k_, p in openp.items() if p["xd"] == t]:
            p = openp.pop(k_); u += p["val"] * (1 + p["ret"] / 100) * (1 - sw) / trc(t)
        mtm = 0.0
        for p in openp.values():
            j = p["j"]
            while j + 1 <= p["xb"] and D[j + 1] <= t: j += 1
            p["j"] = j; mtm += p["sh"] * c[j]
        prev_eq = u * trc(t) + mtm; eq.append(prev_eq); nopen.append(len(openp))
    s = pd.Series(eq, index=days); r = s.pct_change().dropna()
    return {"cagr": float(((s.iloc[-1] / 100.0) ** (252 / len(s)) - 1) * 100), "max_dd": float((s / s.cummax() - 1).min() * 100),
            "sharpe": float(r.mean() / r.std() * np.sqrt(252)), "taken": taken, "skipped": skipped, "avg_open": float(np.mean(nopen))}


def spy_stats(lo, hi):
    s = trc[(trc.index >= lo) & (trc.index <= hi)]; s = s / tro[s.index[0]] * 100; r = s.pct_change().dropna()
    return {"cagr": float(((s.iloc[-1] / 100.0) ** (252 / len(s)) - 1) * 100), "max_dd": float((s / s.cummax() - 1).min() * 100),
            "sharpe": float(r.mean() / r.std() * np.sqrt(252))}


def runs(Tw, lo, hi, K, seeds, idle_spy=True):
    out = [simulate(Tw, lo, hi, K, np.random.default_rng(sd).random(len(Tw)), idle_spy) for sd in seeds]
    return pd.DataFrame(out)


def summ(df):
    q = lambda col, p: round(float(np.percentile(df[col], p)), 2)
    return {"median": {col: round(float(df[col].median()), 2) for col in ("cagr", "max_dd", "sharpe", "avg_open")},
            "cagr_p10_p90": [q("cagr", 10), q("cagr", 90)], "skipped_share": round(float((df.skipped / (df.skipped + df.taken)).mean()), 3), "n_runs": int(len(df))}


# placebo draws: same signal date, band, ATR quintile; another ticker, eligible
cell = pd.DataFrame({"i": el, "d": D[el], "b": bk.band[el], "q": bk.aq(el)})
grp = cell.groupby(["d", "b", "q"]).i.apply(np.array).to_dict()
E1cell = list(zip(D[T.r], bk.band[T.r], bk.aq(T.r.to_numpy())))


def placebo_table(seed):
    rng = np.random.default_rng(seed); pick = np.empty(len(T), np.int64)
    for k_, (cc, own) in enumerate(zip(E1cell, T.r.to_numpy())):
        pool = grp[cc]; cand = pool[tk[pool] != tk[own]]
        pick[k_] = cand[rng.integers(len(cand))] if len(cand) else own
    P = trades(pick); P = P[P.xb >= 0]
    return P


res["SPY"] = {w: {k: round(v, 2) for k, v in spy_stats(*W).items()} for w, W in (("MINE", MINE), ("VERIFY", VER), ("HOLDOUT", HOLD), ("FULL", FULL))}
log("SPY", res["SPY"])
acc = {}; place = {}
for w, W in (("MINE", MINE), ("VERIFY", VER)):
    df = runs(T, *W, 10, range(1, 201)); acc[w] = {"K10": summ(df)}; spyw = res["SPY"][w]
    acc[w]["K10"]["share_orders_beat_spy_cagr"] = round(float((df.cagr > spyw["cagr"]).mean()), 3)
    log(w, "K10", acc[w]["K10"])
    pc = []
    for sd in range(1001, 1201):
        P = placebo_table(sd); pc.append(simulate(P, *W, 10, np.random.default_rng(sd).random(len(P)))["cagr"])
    pc = np.array(pc); place[w] = {"p10": round(float(np.percentile(pc, 10)), 2), "median": round(float(np.median(pc)), 2), "p90": round(float(np.percentile(pc, 90)), 2)}
    log(w, "placebo", place[w])
    for K in (5, 20):
        acc[w][f"K{K}"] = summ(runs(T, *W, K, range(1, 51)))
    acc[w]["K10_cash_idle"] = summ(runs(T, *W, 10, range(1, 51), idle_spy=False))
for w, W in (("HOLDOUT", HOLD), ("FULL", FULL)):
    acc[w] = {f"K{K}": summ(runs(T, *W, K, range(1, 51))) for K in (5, 10, 20)}
    log(w, "K10", acc[w]["K10"])
res["accounts"] = acc; res["placebo_K10"] = place

ok2 = (not stop) and all(acc[w]["K10"]["median"]["cagr"] > res["SPY"][w]["cagr"] and acc[w]["K10"]["median"]["sharpe"] > res["SPY"][w]["sharpe"]
                         and acc[w]["K10"]["share_orders_beat_spy_cagr"] >= 0.75 and acc[w]["K10"]["median"]["max_dd"] >= res["SPY"][w]["max_dd"] - 10
                         for w in ("MINE", "VERIFY"))
ok3 = (not stop) and all(acc[w]["K10"]["median"]["cagr"] > place[w]["p90"] for w in ("MINE", "VERIFY"))
res["T2"] = {"verdict": "PASS" if ok2 else "FAIL"}; res["T3"] = {"verdict": "PASS" if ok3 else "FAIL"}

# ---- every-E1 sleeve (descriptive): equal weight across open E1 positions, SPY TR when none open
def sleeve(lo, hi):
    days = CAL[(CAL >= lo) & (CAL <= hi)]; acc_r = {dd: [] for dd in days}
    for row in T[(T.ed >= lo) & (T.ed <= hi)].itertuples(index=False):
        js = np.arange(row.q0, row.xb + 1); e = o[row.q0] * (1 + S_)
        rr = np.r_[c[row.q0] / e - 1, c[js[1:]] / c[js[:-1]] - 1] if len(js) > 1 else np.array([])
        if len(js) > 1:
            rr[-1] = (1 + row.ret / 100) / np.prod(1 + rr[:-1]) - 1
        else:
            rr = np.array([row.ret / 100])
        for dd, x_ in zip(D[js], rr):
            if dd in acc_r: acc_r[dd].append(x_)
    sr = trc.pct_change()
    r = pd.Series([np.mean(v) if v else sr.get(dd, 0.0) for dd, v in acc_r.items()], index=days).fillna(0)
    s = (1 + r).cumprod()
    return {"cagr": round(float((s.iloc[-1] ** (252 / len(s)) - 1) * 100), 2), "max_dd": round(float((s / s.cummax() - 1).min() * 100), 2),
            "sharpe": round(float(r.mean() / r.std() * np.sqrt(252)), 2), "share_days_in_E1": round(float(np.mean([bool(v) for v in acc_r.values()])), 3)}


res["every_E1_sleeve"] = {w: sleeve(*W) for w, W in (("MINE", MINE), ("VERIFY", VER), ("HOLDOUT", HOLD), ("FULL", FULL))}
log("sleeve", res["every_E1_sleeve"])
res["verdict_summary"] = {"first_test": "STOP" if stop else "pass", "T1_hedged_trade": t1["verdict"], "T2_account_vs_SPY": res["T2"]["verdict"],
                          "T3_vs_placebo": res["T3"]["verdict"]}
log("verdicts", res["verdict_summary"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
