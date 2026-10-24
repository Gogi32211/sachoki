"""BRAIN_ACCOUNT_WATERFALL_V1 — why is the Brain's simulated account ~0 when per-trade results are positive?
Diagnostic, not an edge test: no PASS/FAIL, no parameter search. Writes only inside this folder.
usage (repo root):  nice -n 10 backend/.venv/bin/python research_out/brain_account_waterfall_v1/run.py

Waterfall (each step changes ONE thing toward the live Brain; 50 paired runs = 10 tie-break seeds x 5 offsets):
  S1 all Edge-board fires, next-open entry (kernel mode 1, 15bp/side, gap-aware), Book-style exit (15 % stop from
     entry, trail clip(12*ATR%,15,60), 60 bars), 10 equal-weight slots, random tie-break
  S2 = S1 on the live setups only (setup_codes), core first
  S3 = S2 with the PULLBACK entry (mode 0) + "fill at/below structural stop = no trade"   (= EXIT_COMPARE X3 B)
  S4 = S3 with the live structural-stop exit L                                          (= EXIT_COMPARE X3 L)
  S5 = S4 with Brain sizing + envelope, no throttle                                     (= X2_nothrottle L)
  S6 = S5 with the NEW throttle {5%:.75, 10%:.50, 15%:.25} (portfolio.py today)
Controls: C1 SPY buy-and-hold; C2 random every-40th-bar entries through S3..S6; C3 raw = control mean + adj split.
"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
EC = os.path.join(ROOT, "research_out", "exit_compare_v1")
sys.path.insert(0, H); sys.path.insert(0, os.path.join(ROOT, "backend"))
sys.path.insert(1, os.path.join(ROOT, "research_out", "udn_confirm_v1"))
os.chdir(os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from brain.expectation import Bars, fires, setup_codes, brain_sim
from qlib_lab.combo_lab.search_v2 import russell_recon_days
from common import Book                               # research_out/udn_confirm_v1/common.py (ATR-matched control)
from account2 import Account, DD_OLD, DD_NEW, YEARS

t0 = time.time()
def log(*a): print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
COST = 0.0015
W0, W1 = "2021-10-04", "2026-07-20"
TIE_SEEDS = [20261026 + k for k in range(10)]
OFFSETS = [0, 5, 10, 15, 20]

# ───────────────────────── fires (same construction as EXIT_COMPARE_V1) ─────────────────────────
Bk = Bars(); log("bars", Bk.n, "max", Bk.max_date)
F, fsrc = fires(rebuild=False)
log("fires", len(F), "from", os.path.relpath(fsrc, ROOT))
SC = setup_codes()
tier_rank = {sid: (0 if m["tier"] == "core" else 1) for sid, m in SC.items()}
reg_order = list(SC)
pri = sorted(reg_order, key=lambda s: (tier_rank[s], reg_order.index(s)))
code_list = [(sid, set(SC[sid]["codes"])) for sid in pri if SC[sid]["codes"]]
F = F[(F.d >= W0) & (F.d <= W1)].drop_duplicates(["ticker", "d"])
n_fd_window = len(F)
setup = []
for s in F.codes.to_numpy():
    cs = set(s.split()); hit = None
    for sid, cc in code_list:
        if cs & cc:
            hit = sid; break
    setup.append(hit)
F = F.assign(setup=setup)
F = F.assign(ix=Bk.index_of(F.ticker.to_numpy(), F.d.to_numpy())); F = F[F.ix >= 0]
recon = set(str(x) for x in russell_recon_days(2021, 2027))
liq = (Bk.c >= 5) & (Bk.c * Bk.av >= 3e6) & np.isfinite(Bk.atrp)
F = F[liq[F.ix.to_numpy()] & ~F.d.isin(recon).to_numpy()].sort_values("ix").reset_index(drop=True)
FA = F                                                # S1: every Edge-board fire-day
FL = F[F.setup.notna()].reset_index(drop=True)        # S2..S6: live setups
log(f"fire-days in window {n_fd_window}; after bar+liquid+recon: all {len(FA)}, live setups {len(FL)}")
assert len(FL) == 272_913, len(FL)                    # EXIT_COMPARE_V1 sanity "n fires"

# ───────────────────────── ATR-matched control (udn_confirm_v1 Book) ─────────────────────────
book = Book()
assert book.n == Bk.n and np.array_equal(book.D.astype(str), Bk.D) and np.allclose(book.c, Bk.c, equal_nan=True)
def cmean(b):
    b = np.asarray(b, np.int64)
    return book.cm.reindex(pd.MultiIndex.from_arrays([Bk.D[b], Bk.band[b], book.aq(b)])).to_numpy()

A = (Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.starts_of, Bk.ends_of)
def sim(idx, stop_in, mode, cost=COST):
    return brain_sim(*A, idx, np.full(len(idx), np.nan), stop_in, mode, True, cost)


def next_open_book(Fs, core):
    """mode 1 entry open[D+1], stop = 0.85 x entry, trail on ATR%[D+1], 60 bars (exit bar = q + hold - 1)."""
    idx = Fs.ix.to_numpy(np.int64)
    ok = idx + 1 < Bk.ends_of[idx]
    st = np.where(ok, Bk.o[np.minimum(idx + 1, Bk.n - 1)] * 0.85, np.nan)
    fl, q, E, s, r, hd, why = sim(idx, st, 1)
    m = (fl == 1) & np.isfinite(r)
    k = np.flatnonzero(m)
    T = pd.DataFrame({"ticker": Fs.ticker.to_numpy()[k], "d": Fs.d.to_numpy()[k], "setup": Fs.setup.to_numpy()[k],
                      "b": idx[k], "q": q[k], "E": E[k], "stop": s[k], "ret": r[k], "hold": hd[k], "why": why[k]})
    T["xbar"] = T.q + T.hold - 1
    T["core"] = core[k]
    return T, {"fires": int(len(idx)), "filled": int((fl == 1).sum()), "trades": int(len(T)),
               "same_bar_exit": int((T.xbar == T.q).sum())}


def pullback(idx):
    """EXIT_COMPARE_V1 pipeline: mode-0 L pass + B pass on the same fills; trade = fill closes above the structural stop."""
    nan = np.full(len(idx), np.nan)
    flL, qL, eL, sL, rL, hL, wL = sim(idx, nan, 0)
    stopB = np.where(flL == 1, eL * 0.85, np.nan)
    flB, qB, eB, sB, rB, hB, wB = sim(idx, stopB, 0)
    assert np.array_equal(flL, flB) and np.array_equal(qL, qB)
    fm = flL == 1
    trade = fm & (eL > sL) & np.isfinite(rL) & np.isfinite(rB)
    k = np.flatnonzero(trade)
    D = {"k": k, "b": idx[k], "q": qL[k], "E": eL[k], "stop_L": sL[k], "stop_B": sB[k], "ret_L": rL[k], "ret_B": rB[k],
         "hold_L": hL[k], "hold_B": hB[k], "xbar_L": qL[k] + hL[k], "xbar_B": qL[k] + hB[k]}
    return D, {"fires": int(len(idx)), "resolved": int((flL >= 0).sum()), "filled": int(fm.sum()),
               "fill_le_stop": int((fm & ~(eL > sL)).sum()), "trades": int(len(k))}


# S1 / S2 — next-open, Book-style exit
coreA = np.zeros(len(FA), bool)                                   # S1: no tiers, pure random tie-break
T1, san1 = next_open_book(FA, coreA)
coreL = FL.setup.map(lambda s: SC[s]["tier"] == "core").to_numpy()
T2, san2 = next_open_book(FL, coreL)
log("S1", san1, "S2", san2)

# S3..S6 — pullback
P, sanP = pullback(FL.ix.to_numpy(np.int64))
T = FL.iloc[P["k"]][["ticker", "d", "setup"]].reset_index(drop=True)
for c_ in ("b", "q", "E", "stop_L", "stop_B", "ret_L", "ret_B", "hold_L", "hold_B", "xbar_L", "xbar_B"):
    T[c_] = P[c_]
T["core"] = T.setup.map(lambda s: SC[s]["tier"] == "core").to_numpy()
log("S3-S6 pullback", sanP)
# reproduction of the EXIT_COMPARE trade set
TE = pd.read_parquet(f"{EC}/trades.parquet")
same_trades = (len(TE) == len(T) and (TE.ticker.to_numpy() == T.ticker.to_numpy()).all() and (TE.d.to_numpy() == T.d.to_numpy()).all()
               and np.allclose(TE.ret_L, T.ret_L) and np.allclose(TE.ret_B, T.ret_B) and (TE.q.to_numpy() == T.q.to_numpy()).all())
log("trade set identical to exit_compare_v1/trades.parquet:", same_trades); assert same_trades
# cost-0 L returns for the cost-drag re-run (same fills; the structural rule does not depend on cost)
nanv = np.full(len(FL), np.nan)
fl0, q0, e0, s0, r0, h0, w0 = brain_sim(*A, FL.ix.to_numpy(np.int64), nanv, nanv, 0, True, 0.0)
assert np.array_equal(q0[P["k"]], T.q.to_numpy()) and np.all(np.isfinite(r0[P["k"]]))
assert np.array_equal(h0[P["k"]], T.hold_L.to_numpy())
T["ret_L0"] = r0[P["k"]]

# C2 — random every-40th liquid bar per ticker (phase seed = the run's tie-break seed: 10 different random sets)
okbar = liq & (Bk.D >= W0) & (Bk.D <= W1) & ~np.isin(Bk.D, list(recon))
C2 = {}
for sd in TIE_SEEDS:
    rng = np.random.default_rng(sd)
    ix = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(Bk.starts, Bk.ends)]).astype(np.int64)
    ix = np.sort(ix[okbar[ix]])
    Pc, sanc = pullback(ix)
    Tc = pd.DataFrame({"ticker": Bk.tk[Pc["b"]], "d": Bk.D[Pc["b"]], "setup": "random"})
    for c_ in ("b", "q", "E", "stop_L", "stop_B", "ret_L", "ret_B", "hold_L", "hold_B", "xbar_L", "xbar_B"):
        Tc[c_] = Pc[c_]
    Tc["core"] = False
    C2[sd] = (Tc, sanc)
log("C2 random sets", {sd: v[1]["trades"] for sd, v in C2.items()})

# control means for every candidate
for X in [T1, T2, T] + [v[0] for v in C2.values()]:
    X["cm"] = cmean(X.b.to_numpy())
    X["band"] = Bk.band[X.b.to_numpy()]

# ───────────────────────── calendar + accounts ─────────────────────────
ent_all = [T1.q, T2.q, T.q] + [v[0].q for v in C2.values()]
ex_all = [T1.xbar, T2.xbar, T.xbar_L, T.xbar_B] + [v[0][c_] for v in C2.values() for c_ in ("xbar_L", "xbar_B")]
for xb in ex_all:
    assert (xb.to_numpy() < Bk.ends_of[xb.to_numpy()]).all()
D0 = min(np.unique(Bk.D[e.to_numpy()])[0] for e in ent_all); D1 = max(np.unique(Bk.D[x.to_numpy()])[-1] for x in ex_all)
def make_cal(d0, d1):
    dd_ = pd.Series(Bk.D); return np.array(sorted(dd_[(dd_ >= d0) & (dd_ <= d1)].unique()))
cal = make_cal(D0, D1)
cal_ec = make_cal("2021-10-05", "2026-10-20")         # EXIT_COMPARE_V1 calendar
log(f"calendar {len(cal)} sessions {cal[0]}..{cal[-1]}  (EXIT_COMPARE: {len(cal_ec)} {cal_ec[0]}..{cal_ec[-1]})")
sm = json.load(open(os.path.join(ROOT, "data", "sector_map.json")))


def make_acc(X, cal_):
    cob = np.searchsorted(cal_, Bk.D)
    sec = pd.factorize(X.ticker.map(lambda t: sm.get(t) or "Unknown"))[0]
    tk = pd.factorize(X.ticker)[0]
    ent = np.searchsorted(cal_, Bk.D[X.q.to_numpy()]); assert (cal_[ent] == Bk.D[X.q.to_numpy()]).all()
    return Account(cal_, Bk.c, cob, tk, sec, X.core.to_numpy(), ent, X.E.to_numpy(), X.q.to_numpy()), cob


def arrays(X, cob, cal_, xcol, scol, rcol):
    xb = X[xcol].to_numpy(); ed = cob[xb]; assert (cal_[ed] == Bk.D[xb]).all()
    return ed, xb, X[scol].to_numpy(), X[rcol].to_numpy()


def cand_stats(X, rcol, xcol):
    r = X[rcol].to_numpy(); cm = X.cm.to_numpy(); ok = np.isfinite(cm)
    dd_ = Bk.D[X.q.to_numpy()]
    daymean = pd.Series(r).groupby(dd_).mean().mean()
    return {"n": int(len(X)), "mean_raw": float(r.mean()), "mean_raw_dayweighted": float(daymean),
            "cm_coverage": float(ok.mean()), "mean_raw_on_cm": float(r[ok].mean()), "mean_cm": float(cm[ok].mean()),
            "mean_adj": float((r[ok] - cm[ok]).mean()), "mean_hold_bars": float((X[xcol] - X.q).mean())}


ACC = {}
ACC["S1"], cob1 = make_acc(T1, cal); ACC["S2"], cob2 = make_acc(T2, cal); ACC["T"], cobT = make_acc(T, cal)
ARR = {"S1": arrays(T1, cob1, cal, "xbar", "stop", "ret"), "S2": arrays(T2, cob2, cal, "xbar", "stop", "ret"),
       "B": arrays(T, cobT, cal, "xbar_B", "stop_B", "ret_B"), "L": arrays(T, cobT, cal, "xbar_L", "stop_L", "ret_L"),
       "L0": arrays(T, cobT, cal, "xbar_L", "stop_L", "ret_L0")}
STEPS = [  # name, change, account, arrays, candidates frame, ret col, xbar col, run kwargs
    ("S1", "all Edge fires · next-open · Book exit · 10 eq slots", "S1", "S1", T1, "ret", "xbar", dict(mode="eq")),
    ("S2", "live setups only, core first", "S2", "S2", T2, "ret", "xbar", dict(mode="eq")),
    ("S3", "PULLBACK entry + no-trade-below-structural-stop", "T", "B", T, "ret_B", "xbar_B", dict(mode="eq")),
    ("S4", "live STRUCTURAL stop exit (L)", "T", "L", T, "ret_L", "xbar_L", dict(mode="eq")),
    ("S5", "Brain sizing + envelope, no throttle", "T", "L", T, "ret_L", "xbar_L", dict(mode="brain", throttle=False)),
    ("S6", "NEW throttle {5%:.75,10%:.50,15%:.25}", "T", "L", T, "ret_L", "xbar_L", dict(mode="brain", throttle=True, dd_cut=DD_NEW)),
]
EXTRA = [
    ("S6_cost0", "S6 with cost 0 (descriptive)", "T", "L0", T, "ret_L0", "xbar_L", dict(mode="brain", throttle=True, dd_cut=DD_NEW, cost=0.0)),
    ("S6_live", "S6 with live.run_universe book-shrink throttle (descriptive)", "T", "L", T, "ret_L", "xbar_L",
     dict(mode="brain", throttle=True, dd_cut=DD_NEW, throttle_style="live")),
    ("S6_old", "S6 with the OLD table (15 % = halt) = EXIT_COMPARE X2 L", "T", "L", T, "ret_L", "xbar_L",
     dict(mode="brain", throttle=True, dd_cut=DD_OLD)),
]
MET = ["cagr", "maxdd", "sharpe", "mean_gross", "trades", "mean_npos"] + [f"y{y}" for y in YEARS]


def one(acc, arr, X, rcol, xcol, sd, off, kw):
    r = acc.run(*arr, seed=sd, offset=off, **kw)
    tk = r["took"]
    rr = X[rcol].to_numpy()[tk]; cm = X.cm.to_numpy()[tk]; ok = np.isfinite(cm)
    row = {k_: r[k_] for k_ in MET} | {"seed": sd, "offset": off, "last_entry": r["last_entry"],
                                       "taken_mean_raw": float(rr.mean()) if len(rr) else np.nan,
                                       "taken_mean_cm": float(cm[ok].mean()) if ok.any() else np.nan,
                                       "taken_mean_adj": float((rr[ok] - cm[ok]).mean()) if ok.any() else np.nan,
                                       "taken_mean_raw_on_cm": float(rr[ok].mean()) if ok.any() else np.nan,
                                       "taken_mean_hold": float((X[xcol].to_numpy()[tk] - X.q.to_numpy()[tk]).mean()) if len(rr) else np.nan,
                                       "taken_win": float((rr > 0).mean()) if len(rr) else np.nan}
    row.update({f"skip_{k_}": v for k_, v in r["skipped"].items()})
    return row


ROWS = []
for name, chg, acc, arr, X, rcol, xcol, kw in STEPS + EXTRA:
    for sd in TIE_SEEDS:
        for off in OFFSETS:
            ROWS.append({"step": name, **one(ACC[acc], ARR[arr], X, rcol, xcol, sd, off, kw)})
    g = pd.DataFrame([z for z in ROWS if z["step"] == name])
    log(f"{name:9s} CAGR {g.cagr.median():+6.2f} Sharpe {g.sharpe.median():+.3f} maxDD {g.maxdd.median():6.2f} "
        f"gross {g.mean_gross.median():.3f} trades {g.trades.median():.0f} taken raw {g.taken_mean_raw.median():+.2f} adj {g.taken_mean_adj.median():+.2f}")

# C2 through S3..S6
C2STEPS = [("C2_S3", "B", "ret_B", "xbar_B", "stop_B", dict(mode="eq")), ("C2_S4", "L", "ret_L", "xbar_L", "stop_L", dict(mode="eq")),
           ("C2_S5", "L", "ret_L", "xbar_L", "stop_L", dict(mode="brain", throttle=False)),
           ("C2_S6", "L", "ret_L", "xbar_L", "stop_L", dict(mode="brain", throttle=True, dd_cut=DD_NEW))]
for sd in TIE_SEEDS:
    Tc = C2[sd][0]; acc, cob = make_acc(Tc, cal)
    for name, x, rcol, xcol, scol, kw in C2STEPS:
        arr = arrays(Tc, cob, cal, xcol, scol, rcol)
        for off in OFFSETS:
            ROWS.append({"step": name, **one(acc, arr, Tc, rcol, xcol, sd, off, kw)})
for name, *_ in C2STEPS:
    g = pd.DataFrame([z for z in ROWS if z["step"] == name])
    log(f"{name:9s} CAGR {g.cagr.median():+6.2f} Sharpe {g.sharpe.median():+.3f} maxDD {g.maxdd.median():6.2f} "
        f"gross {g.mean_gross.median():.3f} trades {g.trades.median():.0f} taken raw {g.taken_mean_raw.median():+.2f} adj {g.taken_mean_adj.median():+.2f}")
R = pd.DataFrame(ROWS); R.to_csv(f"{H}/runs.csv", index=False)

# ───────────────────────── summaries ─────────────────────────
def med(g, m): return float(g[m].median())
def summ(name, prev=None):
    g = R[R.step == name].set_index(["seed", "offset"]).sort_index(); assert len(g) == 50
    out = {m: med(g, m) for m in MET + ["taken_mean_raw", "taken_mean_cm", "taken_mean_adj", "taken_mean_raw_on_cm",
                                        "taken_mean_hold", "taken_win"]}
    out["range"] = {m: [float(g[m].min()), float(g[m].max())] for m in ("cagr", "sharpe", "maxdd")}
    out["skips_median"] = {c[5:]: float(g[c].median()) for c in g.columns if c.startswith("skip_")}
    out["runs_last_entry_before_2023"] = int((g.last_entry.fillna("0") < "2023-01-01").sum())
    if prev is not None:
        p = R[R.step == prev].set_index(["seed", "offset"]).sort_index(); assert p.index.equals(g.index)
        out["delta_vs"] = prev
        out["paired_median_delta"] = {m: float((g[m] - p[m]).median()) for m in ("cagr", "sharpe", "maxdd", "mean_gross", "trades")}
        out["sharpe_up_runs"] = int((g.sharpe > p.sharpe).sum())
    return out

CAND = {"S1": cand_stats(T1, "ret", "xbar"), "S2": cand_stats(T2, "ret", "xbar"), "S3": cand_stats(T, "ret_B", "xbar_B"),
        "S4": cand_stats(T, "ret_L", "xbar_L")}
CAND["S5"] = CAND["S6"] = CAND["S6_live"] = CAND["S6_old"] = CAND["S4"]; CAND["S6_cost0"] = cand_stats(T, "ret_L0", "xbar_L")
c2c = {nm: [cand_stats(C2[sd][0], rc, xc) for sd in TIE_SEEDS] for nm, rc, xc in (("B", "ret_B", "xbar_B"), ("L", "ret_L", "xbar_L"))}
for nm, x in (("C2_S3", "B"), ("C2_S4", "L"), ("C2_S5", "L"), ("C2_S6", "L")):
    CAND[nm] = {k_: float(np.median([d[k_] for d in c2c[x]])) for k_ in c2c[x][0]}
WF = {}
prev = None
for name, chg, *_ in STEPS:
    WF[name] = {"change": chg, **summ(name, prev), "all_candidates": CAND[name]}; prev = name
for name, chg, *_ in EXTRA:
    WF[name] = {"change": chg, **summ(name, "S6" if name != "S6_old" else "S5"), "all_candidates": CAND[name]}
CTRL2 = {}
for name, *_ in C2STEPS:
    CTRL2[name] = {**summ(name, name[3:]), "all_candidates_median_over_10_sets": CAND[name]}
    CTRL2[name]["paired_vs_real_note"] = "delta_vs = the real step, same (seed, offset); different trade sets"

# C1 — SPY buy and hold
import duckdb
from studio.paths import db_path
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
spy = a.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close c FROM bars WHERE ticker='SPY' AND universe='index' ORDER BY date""").fetchdf(); a.close()
spy = spy.drop_duplicates("d").set_index("d").c.reindex(cal).ffill()
assert spy.notna().all()
from account2 import metrics
c1 = [metrics(cal, spy.to_numpy(float), off) for off in OFFSETS]
C1 = {"offset0": c1[0], "median_over_offsets": {k_: float(np.median([d[k_] for d in c1])) for k_ in c1[0] if k_ not in ("start", "end")}}
log("C1 SPY", C1["offset0"])

# C3 — market part of S4 / S6 trades
C3 = {nm: {"all_candidates": {k_: CAND[nm][k_] for k_ in ("mean_raw_on_cm", "mean_cm", "mean_adj", "cm_coverage")},
           "taken_median_of_runs": {k_: WF[nm][k_] for k_ in ("taken_mean_raw_on_cm", "taken_mean_cm", "taken_mean_adj")}}
      for nm in ("S1", "S3", "S4", "S6")}

# ───────────────────────── reproduction checks (EXIT_COMPARE calendar) ─────────────────────────
EXR = pd.read_csv(f"{EC}/runs.csv")
REPRO = {}
accE, cobE = make_acc(T, cal_ec)
arrE = {"B": arrays(T, cobE, cal_ec, "xbar_B", "stop_B", "ret_B"), "L": arrays(T, cobE, cal_ec, "xbar_L", "stop_L", "ret_L")}
for nm, arm, x, kw in (("S3", "X3", "B", dict(mode="eq")), ("S4", "X3", "L", dict(mode="eq")),
                       ("S5", "X2_nothrottle", "L", dict(mode="brain", throttle=False)),
                       ("S6_old", "X2", "L", dict(mode="brain", throttle=True, dd_cut=DD_OLD)),
                       ("S6", None, "L", dict(mode="brain", throttle=True, dd_cut=DD_NEW))):
    rr = []
    for sd in TIE_SEEDS:
        for off in OFFSETS:
            r = accE.run(*arrE[x], seed=sd, offset=off, **kw); rr.append({"seed": sd, "offset": off, **{m: r[m] for m in ("cagr", "maxdd", "sharpe", "trades", "mean_gross")}})
    mine = pd.DataFrame(rr).set_index(["seed", "offset"]).sort_index()
    rec = {"on_cal": "exit_compare 2021-10-05..2026-10-20", **{f"median_{m}": float(mine[m].median()) for m in ("cagr", "maxdd", "sharpe", "trades", "mean_gross")}}
    if arm:
        ref = EXR[(EXR.arm == arm) & (EXR.exit == x)].set_index(["seed", "offset"]).sort_index()
        rec["vs"] = f"EXIT_COMPARE {arm} {x}"
        rec["max_abs_diff_per_run"] = {m: float((mine[m] - ref[m]).abs().max()) for m in ("cagr", "maxdd", "sharpe", "trades")}
        rec["exact"] = bool(all(v < 1e-9 for v in rec["max_abs_diff_per_run"].values()))
    else:
        rec["vs"] = "commit 35f5a59 message: CAGR -1.7, Sharpe -0.02, maxDD -33.6, trades 1,422 (live exit, new table)"
    REPRO[nm] = rec
    log("repro", nm, rec)
same_cal = bool(len(cal) == len(cal_ec) and (cal == cal_ec).all())

OUT = {"name": "BRAIN_ACCOUNT_WATERFALL_V1", "built": time.strftime("%Y-%m-%d %H:%M:%S"), "type": "diagnostic (no PASS/FAIL)",
       "data": {"bars_max_date": Bk.max_date, "fires_source": os.path.relpath(fsrc, ROOT), "window": [W0, W1],
                "calendar": [str(cal[0]), str(cal[-1]), int(len(cal))], "calendar_equals_exit_compare": same_cal},
       "sanity": {"fire_days_in_window": n_fd_window, "S1": san1, "S2": san2, "S3_S6_pullback": sanP,
                  "C2_sets": {str(sd): v[1] for sd, v in C2.items()},
                  "throttle_tables": {"old": {str(k): v for k, v in DD_OLD.items()}, "new_live_today": {str(k): v for k, v in DD_NEW.items()}}},
       "waterfall": WF, "C1_spy": C1, "C2_random": CTRL2, "C3_market_split": C3, "reproduction": REPRO,
       "secs": round(time.time() - t0, 1)}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=float)
log("DONE ->", f"{H}/RESULT.json")
