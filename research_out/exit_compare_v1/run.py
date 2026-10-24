"""EXIT_COMPARE_V1 — sealed run (spec.json, k=3). Research only: writes nothing outside this folder.
usage (repo root):  nice -n 15 backend/.venv/bin/python research_out/exit_compare_v1/run.py <seal16>
"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
assert SEAL == open(f"{H}/seal.txt").read().strip(), "seal.txt mismatch"
sys.path.insert(0, H); sys.path.insert(0, os.path.join(ROOT, "backend")); os.chdir(os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from brain.expectation import Bars, fires, setup_codes, brain_sim
from qlib_lab.combo_lab.search_v2 import russell_recon_days
from account import Account, COST

t0 = time.time()
def log(*a): print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SP = json.load(open(f"{H}/spec.json"))
W0, W1 = "2021-10-04", "2026-07-20"
MINE_END = "2023-12-31"
BOOT_SEED, NBOOT, LEVEL = 20261026, 2000, 1 - 0.05 / 3
TIE_SEEDS = [20261026 + k for k in range(10)]
OFFSETS = [0, 5, 10, 15, 20]

# ───────────────────────── fires → candidates ─────────────────────────
Bk = Bars(); log("bars", Bk.n, "max", Bk.max_date)
F, fsrc = fires(rebuild=False)                    # newest cache, never rebuilds (no write outside this folder)
log("fires", len(F), "from", os.path.relpath(fsrc, ROOT), "max d", F.d.max())
assert F.d.max() >= W1
SC = setup_codes()
tier_rank = {sid: (0 if m["tier"] == "core" else 1) for sid, m in SC.items()}
reg_order = list(SC)                                # registry order
pri = sorted(reg_order, key=lambda s: (tier_rank[s], reg_order.index(s)))   # core first, registry order in tier
code_list = [(sid, set(SC[sid]["codes"])) for sid in pri if SC[sid]["codes"]]
F = F[(F.d >= W0) & (F.d <= W1)].drop_duplicates(["ticker", "d"])
setup = []
for s in F.codes.to_numpy():
    cs = set(s.split()); hit = None
    for sid, cc in code_list:
        if cs & cc:
            hit = sid; break
    setup.append(hit)
F = F.assign(setup=setup); F = F[F.setup.notna()]
n_fire_days_live = len(F)
ix = Bk.index_of(F.ticker.to_numpy(), F.d.to_numpy())
F = F.assign(ix=ix); n_nobar = int((ix < 0).sum()); F = F[F.ix >= 0]
recon = set(str(x) for x in russell_recon_days(2021, 2027))
liq = (Bk.c >= 5) & (Bk.c * Bk.av >= 3e6) & np.isfinite(Bk.atrp)
m_liq = liq[F.ix.to_numpy()]; m_rec = ~F.d.isin(recon).to_numpy()
F = F[m_liq & m_rec].sort_values("ix").reset_index(drop=True)
log(f"live-setup fire-days in window {n_fire_days_live}, no bar {n_nobar}, after liquid+recon {len(F)}")
idx = F.ix.to_numpy(np.int64); nF = len(idx)
immature = int((idx + 5 + 60 + 1 >= Bk.ends_of[idx]).sum())

# ───────────────────────── two kernel passes ─────────────────────────
nan = np.full(nF, np.nan)
A = (Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.starts_of, Bk.ends_of, idx)
flL, qL, eL, sL, rL, hL, wL = brain_sim(*A, nan, nan, 0, True, COST)
stopB = np.where(flL == 1, eL * 0.85, np.nan)
flB, qB, eB, sB, rB, hB, wB = brain_sim(*A, nan, stopB, 0, True, COST)
assert np.array_equal(flL, flB) and np.array_equal(qL, qB) and np.allclose(eL[flL == 1], eB[flL == 1])
fm = flL == 1
assert np.allclose(sB[fm], eL[fm] * 0.85)
resolved = flL >= 0
below = fm & ~(eL > sL)                              # fill closes at/below the STRUCTURAL stop -> no trade (both)
trade = fm & (eL > sL) & np.isfinite(rL) & np.isfinite(rB)
n_noret = int((fm & (eL > sL) & ~(np.isfinite(rL) & np.isfinite(rB))).sum())
assert np.array_equal(trade, fm & (eL > sL) & np.isfinite(rB) & np.isfinite(rL))
log(f"fires {nF} resolved {resolved.sum()} filled {fm.sum()} fill-rate {fm[resolved].mean():.4f} "
    f"fill<=stop {below.sum()} no-ret {n_noret} TRADES {trade.sum()}")

T = F.loc[trade, ["ticker", "d", "setup", "codes"]].reset_index(drop=True)
k = np.flatnonzero(trade)
T["b"] = idx[k]; T["q"] = qL[k]; T["E"] = eL[k]; T["d_in"] = Bk.D[qL[k]]
T["stop_L"] = sL[k]; T["stop_B"] = sB[k]
for x, (r, hh, w) in {"L": (rL, hL, wL), "B": (rB, hB, wB)}.items():
    T[f"ret_{x}"] = r[k]; T[f"hold_{x}"] = hh[k]; T[f"why_{x}"] = w[k]
    T[f"xbar_{x}"] = qL[k] + hh[k]                   # mode 0: loop starts at q+1, i counts bars -> exit bar = q+hold
    T[f"d_out_{x}"] = Bk.D[T[f"xbar_{x}"].to_numpy()]
T["tier"] = T.setup.map(lambda s: SC[s]["tier"]); T["core"] = T.tier.eq("core")
T["band"] = np.array(["$5-21", "$21-89", "$89+"])[Bk.band[T.b.to_numpy()]]   # price band of the fire bar close
T["year"] = T.d_in.str[:4]; T["half"] = np.where(T.d_in <= MINE_END, "MINE", "VERIFY")
T["diff"] = T.ret_B - T.ret_L
T["sdist_L"] = (T.E - T.stop_L) / T.E * 100; T["sdist_B"] = 15.0
T["R_L"] = T.ret_L / T.sdist_L; T["R_B"] = T.ret_B / T.sdist_B
T.to_parquet(f"{H}/trades.parquet")
NT = len(T)
assert (T.xbar_L < Bk.ends_of[T.q]).all() and (T.xbar_B < Bk.ends_of[T.q]).all()

# ───────────────────────── X1 per-trade paired difference ─────────────────────────
def boot_mean(x, days, seed=BOOT_SEED, nb=NBOOT, level=LEVEL):
    u, inv = np.unique(days, return_inverse=True)
    S = np.bincount(inv, weights=x); N = np.bincount(inv).astype(float)
    rng = np.random.default_rng(seed)
    draws = rng.integers(0, len(u), size=(nb, len(u)))
    bm = S[draws].sum(1) / N[draws].sum(1)
    a = (1 - level) / 2
    lo, hi = np.quantile(bm, [a, 1 - a])
    return {"n": int(len(x)), "days": int(len(u)), "mean": float(x.mean()), "lo": float(lo), "hi": float(hi),
            "excludes_0": bool(lo > 0 or hi < 0)}

X1 = {"all": boot_mean(T["diff"].to_numpy(), T.d_in.to_numpy())}
X1["by_year"] = {y: boot_mean(g["diff"].to_numpy(), g.d_in.to_numpy()) for y, g in T.groupby("year")}
X1["by_half"] = {h: boot_mean(g["diff"].to_numpy(), g.d_in.to_numpy()) for h, g in T.groupby("half")}
X1["mean_L"] = boot_mean(T.ret_L.to_numpy(), T.d_in.to_numpy()); X1["mean_B"] = boot_mean(T.ret_B.to_numpy(), T.d_in.to_numpy())
X1["verdict"] = ("B better per trade" if X1["all"]["lo"] > 0 else "L better per trade" if X1["all"]["hi"] < 0
                 else "no difference per trade (CI includes 0)")
log("X1", X1["all"], X1["verdict"])

# ───────────────────────── descriptive (trade level) ─────────────────────────
def ex_desc(g, x):
    w = g[f"why_{x}"]
    return {"n": int(len(g)), "mean": float(g[f"ret_{x}"].mean()), "median": float(g[f"ret_{x}"].median()),
            "win": float((g[f"ret_{x}"] > 0).mean()), "stop": float((w == 1).mean()), "trail": float((w == 2).mean()),
            "time": float((w == 3).mean()), "censored": float((w == 4).mean()), "median_hold": float(g[f"hold_{x}"].median()),
            "mean_hold": float(g[f"hold_{x}"].mean()), "median_R": float(g[f"R_{x}"].median()),
            "p25_R": float(g[f"R_{x}"].quantile(.25)), "p75_R": float(g[f"R_{x}"].quantile(.75)),
            "aggregate_R": float(g[f"ret_{x}"].mean() / g[f"sdist_{x}"].mean()),
            "mean_R_unstable": float(g[f"R_{x}"].mean())}   # L mean R is dominated by near-zero stop distances
DESC = {"exits": {x: ex_desc(T, x) for x in "LB"},
        "stop_distance_L_pct": {"median": float(T.sdist_L.median()), "p25": float(T.sdist_L.quantile(.25)),
                                "p75": float(T.sdist_L.quantile(.75)), "share_at_15": float((T.sdist_L > 14.99).mean())},
        "same_exit_bar": float((T.xbar_L == T.xbar_B).mean()), "identical_ret": float((np.abs(T["diff"]) < 1e-9).mean())}
cnt = T.setup.value_counts()
DESC["per_setup"] = {s: {**boot_mean(g["diff"].to_numpy(), g.d_in.to_numpy()), "tier": SC[s]["tier"],
                         "mean_L": float(g.ret_L.mean()), "mean_B": float(g.ret_B.mean())}
                     for s, g in T.groupby("setup") if cnt[s] >= 200}
DESC["setup_counts"] = {s: int(v) for s, v in cnt.items()}
DESC["per_band"] = {b: {**boot_mean(g["diff"].to_numpy(), g.d_in.to_numpy()), "mean_L": float(g.ret_L.mean()),
                        "mean_B": float(g.ret_B.mean()), "stop_L": float((g.why_L == 1).mean()), "stop_B": float((g.why_B == 1).mean())}
                    for b, g in T.groupby("band")}
log("desc L", DESC["exits"]["L"]); log("desc B", DESC["exits"]["B"])

# ───────────────────────── account sims (X2 / X3 / X2 no-throttle) ─────────────────────────
D0 = T.d_in.min(); D1 = max(T.d_out_L.max(), T.d_out_B.max())
dd_all = pd.Series(Bk.D); dcount = dd_all[(dd_all >= D0) & (dd_all <= D1)].value_counts()
cal = np.array(sorted(dcount.index)); thin = {d: int(v) for d, v in dcount.items() if v < 200}
cal_of_bar = np.searchsorted(cal, Bk.D)              # session index of every bar (bars outside range clip; never read)
sm = json.load(open(os.path.join(ROOT, "data", "sector_map.json")))
secs = T.ticker.map(lambda t: sm.get(t) or "Unknown")
sec_id = pd.factorize(secs)[0]; tk_id = pd.factorize(T.ticker)[0]
ent_day = np.searchsorted(cal, T.d_in.to_numpy()); assert (cal[ent_day] == T.d_in.to_numpy()).all()
ACC = Account(cal, Bk.c, cal_of_bar, tk_id, sec_id, T.core.to_numpy(), ent_day, T.E.to_numpy(), T.q.to_numpy())
ARR = {}
for x in "LB":
    xb = T[f"xbar_{x}"].to_numpy(); ed = cal_of_bar[xb]; assert (cal[ed] == T[f"d_out_{x}"].to_numpy()).all()
    assert (ed > ent_day).all()
    ARR[x] = (ed, xb, T[f"stop_{x}"].to_numpy(), T[f"ret_{x}"].to_numpy())
log(f"calendar {len(cal)} sessions {cal[0]}..{cal[-1]}; thin sessions (<200 tickers): {len(thin)}")

rows = []
for arm, kw in (("X2", dict(mode="brain", throttle=True)), ("X3", dict(mode="eq")),
                ("X2_nothrottle", dict(mode="brain", throttle=False))):
    for sd in TIE_SEEDS:
        for off in OFFSETS:
            for x in "LB":
                r = ACC.run(*ARR[x], seed=sd, offset=off, **kw)
                rows.append({"arm": arm, "exit": x, "seed": sd, "offset": off,
                             **{k_: v for k_, v in r.items() if k_ != "skipped"},
                             **{f"skip_{k_}": v for k_, v in r["skipped"].items()}})
    g = pd.DataFrame([z for z in rows if z["arm"] == arm])
    for x in "LB":
        h = g[g.exit == x]
        log(f"{arm:14s} {x}: CAGR {h.cagr.median():+6.2f} maxDD {h.maxdd.median():6.2f} Sharpe {h.sharpe.median():.3f} "
            f"2022 {h.ret2022.median():+6.2f} gross {h.mean_gross.median():.3f} trades {h.trades.median():.0f}")
R = pd.DataFrame(rows); R.to_csv(f"{H}/runs.csv", index=False)

MET = ["cagr", "maxdd", "sharpe", "ret2022", "mean_gross", "trades", "mean_npos"]
def arm_summary(arm, rule=True):
    g = R[R.arm == arm]
    L = g[g.exit == "L"].set_index(["seed", "offset"]).sort_index()
    B = g[g.exit == "B"].set_index(["seed", "offset"]).sort_index()
    assert L.index.equals(B.index) and len(L) == 50
    out = {"runs": 50, "L": {m: {"median": float(L[m].median()), "min": float(L[m].min()), "max": float(L[m].max())} for m in MET},
           "B": {m: {"median": float(B[m].median()), "min": float(B[m].min()), "max": float(B[m].max())} for m in MET}}
    dS = B.sharpe - L.sharpe; dDD = B.maxdd - L.maxdd
    out["paired"] = {"B_sharpe_gt_L": int((dS > 0).sum()), "L_sharpe_gt_B": int((dS < 0).sum()),
                     "median_dSharpe_BminusL": float(dS.median()), "median_dMaxDD_BminusL_pp": float(dDD.median()),
                     "median_dCAGR_BminusL": float((B.cagr - L.cagr).median()),
                     "median_d2022_BminusL": float((B.ret2022 - L.ret2022).median()),
                     "B_cagr_gt_L": int((B.cagr > L.cagr).sum()), "B_maxdd_better": int((dDD > 0).sum())}
    out["last_entry_dates"] = {x: {"min": str(gg.last_entry.min()), "median": str(gg.last_entry.sort_values().iloc[len(gg) // 2]),
                                "max": str(gg.last_entry.max()), "runs_last_entry_before_2023": int((gg.last_entry < "2023-01-01").sum())}
                               for x, gg in (("L", L), ("B", B))}
    out["skips_median"] = {x: {c[5:]: float(gg[c].median()) for c in gg.columns if c.startswith("skip_")}
                           for x, gg in (("L", L), ("B", B))}
    if rule:
        b_better = (dS > 0).sum() >= 40 and dDD.median() >= -5.0
        l_better = (dS < 0).sum() >= 40 and (-dDD).median() >= -5.0
        out["verdict"] = "B BETTER" if b_better else "L BETTER" if l_better else "NO CLEAR DIFFERENCE"
    return out

X2 = arm_summary("X2"); X3 = arm_summary("X3"); X2n = arm_summary("X2_nothrottle", rule=False)
VERD = {"B BETTER": "SWITCH_CANDIDATE", "L BETTER": "KEEP_LIVE"}.get(X2["verdict"], "NO_CLEAR_DIFFERENCE")
log("X2", X2["paired"], X2["verdict"]); log("X3", X3["paired"], X3["verdict"]); log("VERDICT", VERD)

# ───────────────────────── spot checks: 3 random trades, walked by hand ─────────────────────────
def walk(b, q, E, st, cost=COST):
    """plain-python re-walk of brain_sim mode 0, gap-aware (independent of the numba kernel)."""
    o, h, l, c = Bk.o, Bk.h, Bk.l, Bk.c
    tr = min(max(Bk.atrp[q] * 12.0, 0.15), 0.60); pk = E; Ec = E * (1 + cost)
    for i, r in enumerate(range(q + 1, Bk.ends_of[b]), start=1):
        if o[r] <= st: return r, o[r], 1, (o[r] / Ec - 1 - cost) * 100
        if o[r] <= pk * (1 - tr): return r, o[r], 2, (o[r] / Ec - 1 - cost) * 100
        if l[r] <= st: return r, st, 1, (st / Ec - 1 - cost) * 100
        pk = max(pk, h[r]); ts = pk * (1 - tr)
        if l[r] <= ts: return r, ts, 2, (ts / Ec - 1 - cost) * 100
        if i >= 60: return r, c[r], 3, (c[r] / Ec - 1 - cost) * 100
    r = Bk.ends_of[b] - 1; return r, c[r], 4, (c[r] / Ec - 1 - cost) * 100

SPOT = []
rng = np.random.default_rng(BOOT_SEED)
for j in rng.choice(NT, 3, replace=False):
    t = T.iloc[j]; b, q = int(t.b), int(t.q)
    lines = [f"--- {t.ticker} fire {t.d} setup {t.setup} | P=close[D]={Bk.c[b]:.4f} low[D]={Bk.l[b]:.4f} "
             f"swing15={Bk.l[max(Bk.starts_of[b], b-14):b+1].min():.4f} stop_L={t.stop_L:.4f} | ATR%[q]={Bk.atrp[q]:.4f} "
             f"trail={min(max(Bk.atrp[q]*12,0.15),0.6):.4f}"]
    for r in range(b, max(int(t.xbar_L), int(t.xbar_B)) + 1):
        tag = ("D" if r == b else "FILL" if r == q else "") + (" <-L exit" if r == t.xbar_L else "") + (" <-B exit" if r == t.xbar_B else "")
        lines.append(f"{Bk.D[r]} o={Bk.o[r]:.4f} h={Bk.h[r]:.4f} l={Bk.l[r]:.4f} c={Bk.c[r]:.4f} {tag}")
    P = Bk.c[b]; sw = Bk.l[max(Bk.starts_of[b], b - 14):b + 1].min()          # spine.decide, by hand
    st_hand = max(min(sw * 0.995, P * 0.96), P * 0.85) if 0 < sw < P else P * 0.85
    assert abs(st_hand - t.stop_L) < 1e-9 and abs(t.stop_B - t.E * 0.85) < 1e-9
    qh = next(r for r in range(b + 1, b + 6) if Bk.l[r] <= Bk.l[b] and Bk.c[r] > Bk.o[r])   # pullback fill, by hand
    assert qh == q and t.E == Bk.c[q] and t.E > st_hand
    rec = {"ticker": t.ticker, "fire": t.d, "fill": t.d_in, "E": float(t.E)}
    for x in "LB":
        xr, px, why, rr = walk(b, q, float(t.E), float(t[f"stop_{x}"]))
        assert xr == t[f"xbar_{x}"] and why == t[f"why_{x}"] and abs(rr - t[f"ret_{x}"]) < 1e-6, (x, xr, why, rr, t)
        rec[x] = {"stop": float(t[f"stop_{x}"]), "exit_date": Bk.D[xr], "exit_px": float(px), "why": int(why),
                  "ret": float(rr), "hold": int(t[f"hold_{x}"])}
        lines.append(f"{x}: stop {t[f'stop_{x}']:.4f} -> exit {Bk.D[xr]} @ {px:.4f} why={why} hold={t[f'hold_{x}']} ret={rr:+.3f}% (kernel {t[f'ret_{x}']:+.3f}%)")
    print("\n".join(lines), flush=True)
    SPOT.append(rec)
# hand-walk agreement on a larger random sample too (silent unless a mismatch)
for j in rng.choice(NT, 500, replace=False):
    t = T.iloc[j]
    for x in "LB":
        xr, px, why, rr = walk(int(t.b), int(t.q), float(t.E), float(t[f"stop_{x}"]))
        assert xr == t[f"xbar_{x}"] and why == t[f"why_{x}"] and abs(rr - t[f"ret_{x}"]) < 1e-6
log("spot checks OK (3 printed + 500 silent re-walks agree with the kernel)")

OUT = {"seal": SEAL, "name": SP["name"], "built": time.strftime("%Y-%m-%d %H:%M:%S"),
       "data": {"bars_max_date": Bk.max_date, "fires_source": os.path.relpath(fsrc, ROOT), "fires_max_date": str(F.d.max()),
                "window": [W0, W1]},
       "sanity": {"live_setup_fire_days_in_window": n_fire_days_live, "no_bar": n_nobar, "fires_after_liquid_recon": int(nF),
                  "fires_without_65_bars_of_data_after_D": immature,
                  "resolved": int(resolved.sum()), "filled": int(fm.sum()), "fill_rate": float(fm[resolved].mean()),
                  "fill_close_at_or_below_structural_stop": int(below.sum()), "filled_without_return": n_noret,
                  "trades": int(NT), "trades_L_eq_B": True, "calendar_sessions": int(len(cal)),
                  "calendar": [str(cal[0]), str(cal[-1])], "thin_sessions_lt200_tickers": thin,
                  "spot_checks": SPOT},
       "X1": X1, "X2": X2, "X3": X3, "X2_nothrottle_descriptive": X2n, "descriptive": DESC,
       "verdict": VERD, "verdict_X2_rule": X2["verdict"], "verdict_X3_rule": X3["verdict"], "secs": round(time.time() - t0, 1)}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=float)
log("DONE ->", f"{H}/RESULT.json")
