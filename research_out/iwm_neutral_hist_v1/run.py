"""IWM_NEUTRAL_HIST_V1 — every fire long, IWM short (MARKET_NEUTRAL_HIST_V1 code, hedge = IWM), calendar-time portfolio, 2004-21 halves + 2021-26 holdout (spec.json).
usage: backend/.venv/bin/python research_out/market_neutral_hist_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); P2 = f"{RO}/phase2_hist_v1"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from numba import njit
import logging; logging.disable(logging.WARNING)
import edge_replay as er
from hbook import HBook, S_

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
HALVES = {"A": ("2004-01-02", "2012-12-31"), "B": ("2013-01-01", "2021-09-30")}; OTHER = {"A": "B", "B": "A"}
ALPHA = 0.05 / 2; rng = np.random.default_rng(20261115)
BKP = json.load(open("/Users/sachoki/Desktop/sachoki-desktop/backend/brain/findings.pre_hist_cleanup_2026-10-26.json"))["findings"]
lab = {col: nm for nm, col in er.SETUPS}
SIG = {lab[e["col"]] for e in BKP if e.get("type") == "edge" and e.get("status") == "live" and e.get("direction") == "long"
       and e.get("tier") in ("core", "watch") and e.get("col") in lab and e.get("action") == "signal"}


@njit(cache=False)
def book_run(o, h, l, c, atrp, ends_of, dayid, soc, scc, idx, beta, nd, S):
    R = np.zeros(nd); RR = np.zeros(nd); N = np.zeros(nd); tr_raw = np.full(len(idx), np.nan); tr_h = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S)
        if not (e > 0): continue
        tr = atrp[b] * 12.0
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend); xq = -1; xp = 0.0
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: xq = q; xp = o[q]; break
            if l[q] <= hd: xq = q; xp = hd; break
            pk = max(pk, h[q]); ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: xq = q; xp = o[q]; break
            if l[q] <= ts: xq = q; xp = ts; break
        if xq < 0: xq = end - 1; xp = c[end - 1]
        xv = xp * (1 - S); bt = beta[k]; spc = 1.0
        for q in range(b + 1, xq + 1):
            prev = e if q == b + 1 else c[q - 1]
            cur = xv if q == xq else c[q]
            r = cur / prev - 1; d = dayid[q]; sr = soc[d] if q == b + 1 else scc[d]
            R[d] += r - bt * sr; RR[d] += r; N[d] += 1; spc *= 1 + sr
        tr_raw[k] = xv / e - 1; tr_h[k] = xv / e - 1 - bt * (spc - 1)
    return R, RR, N, tr_raw, tr_h


def spy_frame(db, lo, hi):
    s = duckdb.connect(db, read_only=True).execute("SELECT CAST(date AS VARCHAR)[:10] d, any_value(open) o, any_value(close) c FROM bars "
                                                   "WHERE ticker='IWM' GROUP BY 1 ORDER BY 1").fetchdf()
    s = s.set_index("d"); s["cc"] = s.c.pct_change(); s["oc"] = s.c / s.o - 1
    return s[(s.index >= lo) & (s.index <= hi)]


def prepare(Bk, spy):
    CAL = np.unique(Bk.D); dayid = np.searchsorted(CAL, Bk.D)
    sp = spy.reindex(CAL); soc = sp.oc.fillna(0).to_numpy(float); scc = sp.cc.fillna(0).to_numpy(float)
    return CAL, dayid, soc, scc, sp


def series_stats(x, spyr):
    v = (1 + x).cumprod(); n = len(x)
    return {"cagr": round(float((v.iloc[-1] ** (252 / n) - 1) * 100), 2), "sharpe": round(float(x.mean() / x.std() * np.sqrt(252)), 3),
            "max_dd": round(float((v / v.cummax() - 1).min() * 100), 2), "corr_hedge": round(float(x.corr(spyr)), 3)}


def block_bound(x, nb=5000, mb=20):
    a = x.to_numpy(); n = len(a); out = np.empty(nb)
    for b in range(nb):
        idx = np.empty(n, np.int64); i = 0
        while i < n:
            st = rng.integers(n); L = rng.geometric(1 / mb); k = min(L, n - i); idx[i:i + k] = (st + np.arange(k)) % n; i += k
        out[b] = a[idx].mean()
    return float(np.percentile(out, 100 * ALPHA))


def run_set(Bk, ctx, F, lo, hi, beta_col=None):
    CAL, dayid, soc, scc, sp = ctx
    F = F.drop_duplicates(["ticker", "d"])
    idx = F.i.to_numpy(np.int64); beta = F[beta_col].to_numpy(float) if beta_col else np.ones(len(F))
    R, RR, N, trr, trh = book_run(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.ends_of, dayid, soc, scc, idx, beta, len(CAL), S_)
    with np.errstate(invalid="ignore", divide="ignore"):
        hs = pd.Series(np.where(N > 0, R / N, 0.0), index=CAL); rs = pd.Series(np.where(N > 0, RR / N, 0.0), index=CAL)
    m = (CAL >= lo) & (CAL <= hi); spyr = sp.cc.fillna(0)[m]
    return hs[m], rs[m], spyr, pd.Series(N, index=CAL)[m], trr * 100, trh * 100, F


def day_bound(x, d):
    days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix).astype(float)
    bb = np.array([(lambda cc: (cc * s).sum() / (cc * w).sum())(np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days)))
                   for _ in range(2000)])
    return float(np.percentile(bb, 100 * ALPHA))


# ═════ hist ═════
Bk = HBook(seed=20261115, first="2004-01-02", last="2021-09-30")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
GF = pd.read_parquet(f"{P2}/gates_hist.parquet")
GF["i"] = pos.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); GF = GF[GF.i.notna()].copy(); GF["i"] = GF.i.astype(np.int64)
GF["half"] = np.where(GF.d <= HALVES["A"][1], "A", "B")
HM = GF.groupby(["half", "setup"]).adj.agg(["mean", "size"]); FM = GF.groupby("setup").adj.agg(["mean", "size"])
veto = GF.G1_sub200.astype(bool) | GF.G3_vol_extreme.astype(bool) | GF.G4_hurst_smooth.astype(bool) | GF.G5_pinned.astype(bool)
GV = GF[~veto].copy(); log("fires", len(GF), "after live vetoes", len(GV))
spy_h = spy_frame("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", "2003-09-01", "2021-12-31")
ctx = prepare(Bk, spy_h)
# rolling 252-day beta of each stock on SPY (close returns), known at the fire bar
same = np.r_[False, Bk.tk[1:] == Bk.tk[:-1]]; rx = np.where(same, Bk.c / np.r_[np.nan, Bk.c[:-1]] - 1, np.nan)
ry = spy_h.cc.reindex(Bk.D).to_numpy(float); ok = np.isfinite(rx) & np.isfinite(ry)
x_, y_ = np.where(ok, rx, 0.0), np.where(ok, ry, 0.0); st_of = np.repeat(Bk.starts, np.diff(np.r_[Bk.starts, Bk.n]))
lo_ = np.maximum(np.arange(Bk.n) - 251, st_of); roll = {}
for k_, v_ in (("x", x_), ("y", y_), ("xy", x_ * y_), ("yy", y_ * y_), ("n", ok.astype(float))):
    C_ = np.r_[0.0, np.cumsum(v_)]; roll[k_] = C_[np.arange(Bk.n) + 1] - C_[lo_]
with np.errstate(invalid="ignore", divide="ignore"):
    nn = roll["n"]; cov = roll["xy"] / nn - roll["x"] / nn * roll["y"] / nn; var = roll["yy"] / nn - (roll["y"] / nn) ** 2
    BETA = np.where(nn >= 252, np.clip(cov / var, 0, 3), np.nan)
del roll; GV["beta_est"] = BETA[GV.i.to_numpy()]; share_nobeta = float(np.isnan(GV.beta_est).mean())
GV["beta_est"] = GV.beta_est.fillna(1.0); log("beta ready; fires without 252 obs (beta=1)", round(share_nobeta, 3))

core = {s for s in GV.setup.unique() if ("🏆RS" in s) or ("🕐DR" in s) or s == "🧊Coil-Floor"}
OUT = {"seal": SEAL, "share_beta_fallback": round(share_nobeta, 4), "halves": {}}; T1, T2rows = [], []
for hv, (lo, hi) in HALVES.items():
    G = GV[GV.half == hv].copy(); oth = HM.loc[OTHER[hv]]; sel = set(oth.index[(oth["size"] >= 200) & (oth["mean"] >= 0.30)])
    G["rk"] = -G.setup.map(oth["mean"]).fillna(-99).astype(float); G = G.sort_values(["d", "rk"])
    res = {"n_selected": len(sel)}
    for name, sub in (("OOS_SEL", G[G.setup.isin(sel)]), ("CORE_NAMED", G[G.setup.isin(core)]), ("ALL", G[G.setup.isin(SIG)])):
        hs, rs, spyr, N, trr, trh, F = run_set(Bk, ctx, sub, lo, hi)
        rec = {"hedged": series_stats(hs, spyr), "unhedged": series_stats(rs, spyr), "positions_per_day": round(float(N.mean()), 1),
               "n_trades": int(np.isfinite(trh).sum()), "mean_trade_raw": round(float(np.nanmean(trr)), 3),
               "mean_trade_hedged": round(float(np.nanmean(trh)), 3)}
        yy = hs.groupby(hs.index.str[:4]).apply(lambda x: (1 + x).prod() - 1) * 100; rec["years_hedged"] = yy.round(1).to_dict()
        if name == "OOS_SEL":
            rec["series_mean_bound"] = block_bound(hs); T1.append((rec["hedged"]["sharpe"], rec["series_mean_bound"]))
            T2rows.append(pd.DataFrame({"x": trh, "d": F.d.to_numpy()}))
            hb, _, _, _, _, trhb, _ = run_set(Bk, ctx, sub, lo, hi, beta_col="beta_est")
            rec["beta_est"] = {**series_stats(hb, spyr), "mean_trade_hedged": round(float(np.nanmean(trhb)), 3)}
        res[name] = rec; log(hv, name, {k: v for k, v in rec.items() if k != "years_hedged"})
    OUT["halves"][hv] = res
T2 = pd.concat(T2rows); T2 = T2[np.isfinite(T2.x)]; t2m = float(T2.x.mean()); t2b = day_bound(T2.x.to_numpy(), T2.d.to_numpy())
t2y = T2.groupby(T2.d.str[:4]).x.mean(); t2n = int((t2y > 0).sum())
OUT["T2_detail"] = {"mean": round(t2m, 3), "bound": round(t2b, 3), "years_pos": f"{t2n}/{len(t2y)}", "years": t2y.round(2).to_dict()}
OUT["tests"] = {"T1_series": "PASS" if all(s >= 0.5 and b > 0 for s, b in T1) else "FAIL",
                "T2_trade": "PASS" if (t2m >= 0.5 and t2b > 0 and t2n >= 12) else "FAIL"}
log("tests", OUT["tests"], OUT["T2_detail"]["mean"], OUT["T2_detail"]["bound"], OUT["T2_detail"]["years_pos"])
del Bk

# ═════ holdout: production 2021-10..2026-07 (survivorship-biased, descriptive) ═════
from common import Book
BkP = Book(seed=20261115); PF = pd.read_parquet(f"{P2}/gates_prod.parquet")
ip = BkP.index_of(PF.ticker, PF.d); PF = PF[~np.isnan(ip)].copy(); PF["i"] = ip[~np.isnan(ip)].astype(np.int64); PF = PF[BkP.ok[PF.i.to_numpy()]]
PF = PF[~(PF.G1_sub200.astype(bool) | PF.G3_vol_extreme.astype(bool) | PF.G4_hurst_smooth.astype(bool) | PF.G5_pinned.astype(bool))]
selF = set(FM.index[(FM["size"] >= 200) & (FM["mean"] >= 0.30)])
PF["rk"] = -PF.setup.map(FM["mean"]).fillna(-99).astype(float); PF = PF.sort_values(["d", "rk"])
spy_p = spy_frame("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", "2021-06-01", "2026-10-23"); ctxp = prepare(BkP, spy_p)
OUT["holdout"] = {"n_selected_full": len(selF)}
for name, sub in (("SEL_FULL", PF[PF.setup.isin(selF)]), ("CORE_NAMED", PF[PF.setup.isin(core)]), ("ALL", PF[PF.setup.isin(SIG)])):
    hs, rs, spyr, N, trr, trh, F = run_set(BkP, ctxp, sub, "2021-10-04", "2026-07-20")
    rec = {"hedged": series_stats(hs, spyr), "unhedged": series_stats(rs, spyr), "positions_per_day": round(float(N.mean()), 1),
           "mean_trade_raw": round(float(np.nanmean(trr)), 3), "mean_trade_hedged": round(float(np.nanmean(trh)), 3),
           "years_hedged": (hs.groupby(hs.index.str[:4]).apply(lambda x: (1 + x).prod() - 1) * 100).round(1).to_dict()}
    OUT["holdout"][name] = rec; log("holdout", name, {k: v for k, v in rec.items() if k != "years_hedged"})
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("done")
