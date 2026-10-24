"""PORTFOLIO_RISK_V1 — Phase A (descriptive): reproduce portfolio_sim2's baseline, then measure correlation, sector
concentration and drawdown anatomy on the 10-slot best-edge-first baseline. Writes phase_a.json.
usage: nice -n 15 backend/.venv/bin/python research_out/portfolio_risk_v1/phase_a.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import numpy as np, pandas as pd
from sim import load, simulate_original, Sim, sector_map
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

T, P, DAYS = load(); SM = sector_map(); S = Sim(T, P, DAYS, SM)
log(f"stream {len(T):,} candidates · grid {DAYS[0].date()}..{DAYS[-1].date()} ({len(DAYS)} days) · "
    f"per-trade med {T.ret.median()*100:+.2f}% mean {T.ret.mean()*100:+.2f}% · hold med {T.hold.median():.0f}")
OUT = {"stream": dict(n=len(T), first=str(DAYS[0])[:10], last=str(DAYS[-1])[:10], n_days=len(DAYS),
                      fires_per_day_mean=float(T.groupby("d_in").size().mean()),
                      ret_med=float(T.ret.median() * 100), ret_mean=float(T.ret.mean() * 100),
                      hold_med=float(T.hold.median()), n_edges=int(T.edge.nunique()),
                      sector_unknown_share=float(np.mean([not SM.get(t) for t in T.ticker])))}

# ── 1. reproduction ────────────────────────────────────────────────────────────────────────────────
rep = {}
for s in (3, 8, 10):
    r = simulate_original(T, DAYS, s, "best", 0)
    C = r["curve"]; y = C.resample("YE").last(); yr = ((y / y.shift(1) - 1).fillna(y - 1) * 100)
    rep[s] = dict(cagr=r["cagr"], maxdd=r["maxdd"], sharpe=r["sharpe"], taken=r["taken"], capture=r["capture"],
                  max_abs_mtm_term=r["max_abs_mtm_term"], yearly={str(k.year): float(v) for k, v in yr.items()})
    log(f"ORIGINAL {s:>2d} slots: CAGR {r['cagr']:+.1f}% maxDD {r['maxdd']:.1f}% Sharpe {r['sharpe']:.2f} "
        f"taken {r['taken']} · max|MTM term| {r['max_abs_mtm_term']:.3g} · 2022 {rep[s]['yearly'].get('2022', np.nan):+.1f}%")
    if s == 10: orig10 = r
# seed invariance of rule='best'
r2 = simulate_original(T, DAYS, 10, "best", 7)
rep["best_seed_invariant"] = bool(abs(r2["cagr"] - orig10["cagr"]) < 1e-12 and r2["taken"] == orig10["taken"])
# my engine, booked mode, must equal the original
b = S.run(10, seed=None, offset=0, mtm=False, log_positions=True)
rep["engine_matches_original"] = bool(abs(b["cagr"] - orig10["cagr"]) < 1e-9 and b["taken"] == orig10["taken"]
                                      and abs(b["maxdd"] - orig10["maxdd"]) < 1e-9)
log("seed-invariant", rep["best_seed_invariant"], "· engine(booked)==original", rep["engine_matches_original"],
    f"(engine CAGR {b['cagr']:+.2f} DD {b['maxdd']:.2f} taken {b['taken']})")
OUT["reproduction"] = rep

# ── 2. primary baseline (mark-to-market) ───────────────────────────────────────────────────────────
B = S.run(10, seed=None, offset=0, mtm=True, log_positions=True)
C = B["curve"]; y = C.resample("YE").last(); yr = ((y / y.shift(1) - 1).fillna(y - 1) * 100)
OUT["baseline_mtm"] = dict(cagr=B["cagr"], maxdd=B["maxdd"], sharpe=B["sharpe"], ret2022=B["ret2022"], taken=B["taken"],
                           yearly={str(k.year): float(v) for k, v in yr.items()},
                           mean_open=float(B["npos"].mean()), mean_gross=float((B["gross"] / C).mean()))
log(f"MTM baseline: CAGR {B['cagr']:+.1f}% maxDD {B['maxdd']:.1f}% Sharpe {B['sharpe']:.2f} 2022 {B['ret2022']:+.1f}% "
    f"taken {B['taken']} · mean open {B['npos'].mean():.1f}")
L = B["log"].copy(); L["tk"] = S.c_tk[L.cand.to_numpy()]; L["sector"] = S.sector[L.tk.to_numpy()]
L["edge"] = T.edge.to_numpy()[L.cand.to_numpy()]; L["tier"] = T.tier.to_numpy()[L.cand.to_numpy()]
OUT["baseline_trades"] = dict(n=len(L), ret_mean=float(L.ret.mean() * 100), ret_med=float(L.ret.median() * 100),
                              win=float((L.ret > 0).mean() * 100), core_share=float((L.tier == "core").mean()),
                              top_edges=L.edge.value_counts().head(8).to_dict(),
                              sector_mix=L.sector.value_counts(normalize=True).round(3).to_dict())

# per grid day open book (ticker indices)
n = len(DAYS); book = [[] for _ in range(n)]
for _, p in L.iterrows():
    for i in range(int(p.i_entry), int(min(p.i_exit, n))):     # open from entry day through the day before exit
        book[i].append(int(p.tk))
cal = P.index; sess_of = np.searchsorted(cal.values, DAYS.values)   # grid day -> its own DB session index
bear = S.bear_grid
daily = C.pct_change().reindex(DAYS)

# ── 3. correlation ─────────────────────────────────────────────────────────────────────────────────
rng = np.random.default_rng(20261024)
fires_by_day = {i: S.c_tk[S.c_in == i] for i in range(n)}
rows = []
for i in range(60, n, 5):
    tks = book[i]
    if len(tks) < 2: continue
    j = int(sess_of[i])
    cs = [S.corr(a, b_, j) for k, a in enumerate(tks) for b_ in tks[k + 1:]]
    cs = [c for c in cs if c == c]
    if not cs: continue
    pool = np.unique(fires_by_day.get(i, np.array([], int)))
    pl = np.nan
    if len(pool) >= len(tks):
        pv = []
        for _ in range(20):
            d = rng.choice(pool, len(tks), replace=False)
            cc = [S.corr(a, b_, j) for k, a in enumerate(d) for b_ in d[k + 1:]]
            cc = [c for c in cc if c == c]
            if cc: pv.append(np.mean(cc))
        pl = float(np.mean(pv)) if pv else np.nan
    rows.append(dict(d=DAYS[i], n=len(tks), mc=float(np.mean(cs)), share_gt07=float(np.mean(np.array(cs) > 0.7)),
                     placebo=pl, bear=bool(bear[i])))
CR = pd.DataFrame(rows); CR["yr"] = CR.d.dt.year
def _s(g): return dict(n_obs=len(g), corr=round(float(g.mc.mean()), 3), placebo=round(float(g.placebo.mean()), 3),
                       share_pairs_gt07=round(float(g.share_gt07.mean()), 3), p90=round(float(g.mc.quantile(.9)), 3))
OUT["correlation"] = dict(all=_s(CR), by_year={str(k): _s(g) for k, g in CR.groupby("yr")},
                          by_regime={("bear" if k else "bull"): _s(g) for k, g in CR.groupby("bear")},
                          max=dict(d=str(CR.loc[CR.mc.idxmax(), "d"])[:10], corr=float(CR.mc.max())))
# realized co-movement during the hold
Lr = L.reset_index(drop=True); hold_c = []
s_in = sess_of[Lr.i_entry.to_numpy()]; s_out = sess_of[np.minimum(Lr.i_exit.to_numpy(), n - 1)]
for a in range(len(Lr)):
    for b_ in range(a + 1, len(Lr)):
        lo = max(s_in[a], s_in[b_]) + 1; hi = min(s_out[a], s_out[b_])
        if hi - lo < 20: continue
        x = S.RET[lo:hi, Lr.tk[a]]; z = S.RET[lo:hi, Lr.tk[b_]]; m = np.isfinite(x) & np.isfinite(z)
        if m.sum() >= 20 and x[m].std() > 0 and z[m].std() > 0:
            hold_c.append((np.corrcoef(x[m], z[m])[0, 1], Lr.sector[a] == Lr.sector[b_] and Lr.sector[a] != "Unknown",
                           bool(bear[Lr.i_entry[a]])))
HC = pd.DataFrame(hold_c, columns=["c", "same_sector", "bear"])
OUT["correlation"]["during_hold"] = dict(pairs=len(HC), mean=round(float(HC.c.mean()), 3), med=round(float(HC.c.median()), 3),
                                         share_gt07=round(float((HC.c > 0.7).mean()), 3),
                                         same_sector_mean=round(float(HC[HC.same_sector].c.mean()), 3),
                                         diff_sector_mean=round(float(HC[~HC.same_sector].c.mean()), 3),
                                         n_same_sector=int(HC.same_sector.sum()))
log("corr", OUT["correlation"]["all"], "hold", OUT["correlation"]["during_hold"])

# ── 4. sector concentration ────────────────────────────────────────────────────────────────────────
mx = np.zeros(n, int); mxs = np.array([""] * n, dtype=object)
for i in range(n):
    secs = [S.sector[t] for t in book[i] if S.sector[t] != "Unknown"]
    if secs:
        v = pd.Series(secs).value_counts(); mx[i] = int(v.iloc[0]); mxs[i] = v.index[0]
SC = pd.DataFrame({"mx": mx, "sec": mxs, "r": daily.to_numpy(), "bear": bear}, index=DAYS).iloc[1:]
# the book's return on day i is earned by the positions held at the close of day i-1 -> lag the flag one day
SC["flag"] = (pd.Series(mx, index=DAYS).shift(1).iloc[1:] >= 3).to_numpy()
def _r(g): return dict(days=int(len(g)), mean_daily_pct=round(float(g.r.mean() * 100), 4),
                       ann_pct=round(float(g.r.mean() * 252 * 100), 1), vol_ann_pct=round(float(g.r.std() * np.sqrt(252) * 100), 1),
                       worst_day_pct=round(float(g.r.min() * 100), 2))
sec_flag_secs = pd.Series(mxs)[pd.Series(mx) >= 3].value_counts().to_dict()
OUT["sector"] = dict(share_days_ge3=round(float(SC.flag.mean()), 3), max_same_sector=int(mx.max()),
                     flagged=_r(SC[SC.flag]), rest=_r(SC[~SC.flag]),
                     flagged_bull=_r(SC[SC.flag & ~SC.bear]), rest_bull=_r(SC[~SC.flag & ~SC.bear]),
                     flagged_bear=_r(SC[SC.flag & SC.bear]), rest_bear=_r(SC[~SC.flag & SC.bear]),
                     sectors_when_ge3=sec_flag_secs,
                     dist_max_same_sector={int(k): int(v) for k, v in pd.Series(mx).value_counts().sort_index().items()})
# flagged-run episodes: forward return of the book over each contiguous flagged run
runs = []; i = 0; fl = SC.flag.to_numpy(); cv = C.reindex(SC.index).to_numpy()
while i < len(fl):
    if fl[i]:
        k = i
        while k + 1 < len(fl) and fl[k + 1]: k += 1
        runs.append(dict(start=str(SC.index[i])[:10], end=str(SC.index[k])[:10], days=k - i + 1,
                         ret_pct=round(float((cv[k] / cv[i - 1] - 1) * 100) if i > 0 else np.nan, 2),
                         sector=str(pd.Series(SC.sec.iloc[max(i - 1, 0):k]).mode().iloc[0]) if k > i else str(SC.sec.iloc[i])))
        i = k + 1
    else: i += 1
OUT["sector"]["episodes_ge3"] = runs
log("sector", {k: OUT["sector"][k] for k in ("share_days_ge3", "flagged", "rest")})

# ── 5. drawdown anatomy ────────────────────────────────────────────────────────────────────────────
c = C.to_numpy(); dd = c / np.maximum.accumulate(c) - 1; eps = []; used = np.zeros(len(c), bool)
spy = S.spy_grid[-len(c):]; CRd = CR.set_index("d")
order = np.argsort(dd)
for t in order:
    if len(eps) >= 5 or dd[t] >= -0.03: break
    if used[t]: continue
    pk = int(np.where(c[:t + 1] >= np.maximum.accumulate(c)[t] - 1e-12)[0][-1])   # last peak <= t
    rec = np.where(c[t:] >= c[pk])[0]; rc = t + int(rec[0]) if len(rec) else len(c) - 1
    used[pk:rc + 1] = True
    w = slice(pk, t + 1); idx = C.index
    held = [x for i_ in range(pk, t + 1) for x in book[i_]]
    secs = pd.Series([S.sector[x] for x in held]).value_counts(normalize=True).head(3).round(2).to_dict()
    closed = L[(L.i_exit > pk) & (L.i_exit <= t)]
    eps.append(dict(peak=str(idx[pk])[:10], trough=str(idx[t])[:10],
                    recovered=(str(idx[rc])[:10] if len(rec) else "not recovered"),
                    depth_pct=round(float(dd[t] * 100), 1), days_peak_to_trough=int(t - pk),
                    spy_ret_pct=round(float((spy[t] / spy[pk] - 1) * 100), 1),
                    share_days_spy_below_ema200=round(float(bear[pk:t + 1].mean()), 2), regime_at_peak=("bear" if bear[pk] else "bull"),
                    mean_positions=round(float(np.mean([len(book[i_]) for i_ in range(pk, t + 1)])), 1),
                    max_same_sector=int(mx[pk:t + 1].max()), top_sectors=secs,
                    mean_pair_corr=round(float(CRd.loc[(CRd.index >= idx[pk]) & (CRd.index <= idx[t]), "mc"].mean()), 3),
                    trades_closed=int(len(closed)), closed_mean_ret_pct=round(float(closed.ret.mean() * 100), 1) if len(closed) else None,
                    closed_losers=int((closed.ret < 0).sum())))
OUT["drawdowns"] = eps
for e in eps: log("DD", e)
json.dump(OUT, open(f"{H}/phase_a.json", "w"), indent=1, default=str)
CR.to_csv(f"{H}/phase_a_corr_series.csv", index=False)
log("DONE")
