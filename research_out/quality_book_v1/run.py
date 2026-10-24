"""QUALITY_BOOK_V1 — sealed study (spec.json, seal baad4e40f962bc47).
usage (repo root):  nice -n 10 backend/.venv/bin/python research_out/quality_book_v1/run.py baad4e40f962bc47

Arms (window: fire dates AND the account calendar from 2022-02-25; offsets count from that date):
  Q   signals, SIZE AND RS at D, pullback, Book exit B, 10 equal-weight slots (S3 engine), core first + seeded tie-break
  R   C2 random stream (every-40th liquid bar, seeded phase), same filter, same pipeline
  U   signals, same pipeline, no filter (S3)
  L   live S6 live-like (pullback, structural stop L, Brain sizing + envelope, live budget-shrinking throttle), unfiltered
  SPY buy-and-hold over the same calendar, price only (bars ticker 'SPY', universe 'index')
Tests (k = 3): Q1 Sharpe(Q) > Sharpe(R) >= 40/50 paired; Q2 Sharpe(Q) > Sharpe(SPY) >= 40/50;
               Q3 Sharpe(Q) > Sharpe(L) >= 40/50 paired AND median paired dmaxDD(Q - L) >= -5 pp.

Reuse: account engine imported unchanged from research_out/brain_account_waterfall_v1/account2.py; the fire / pullback /
C2 / SIZE / RS construction is copied verbatim from research_out/universe_drag_v1/run.py (which copied it from the
waterfall; neither can be imported, both execute on import). Verified by reproduction of universe_drag runs.csv before the
window is applied. Writes only inside this folder.
"""
import os, sys, json, time, hashlib
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
WF_DIR = os.path.join(ROOT, "research_out", "brain_account_waterfall_v1")
UD_DIR = os.path.join(ROOT, "research_out", "universe_drag_v1")
EC = os.path.join(ROOT, "research_out", "exit_compare_v1")

# ───────────────────────── seal ─────────────────────────
SEAL = sys.argv[1] if len(sys.argv) > 1 else ""
_h = hashlib.sha256(open(os.path.join(H, "spec.json"), "rb").read()).hexdigest()[:16]
assert SEAL == _h == open(os.path.join(H, "seal.txt")).read().strip() == "baad4e40f962bc47", (SEAL, _h)

sys.path.insert(0, WF_DIR); sys.path.insert(0, os.path.join(ROOT, "backend"))
os.chdir(os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd, duckdb
from brain.expectation import Bars, fires, setup_codes, brain_sim
from qlib_lab.combo_lab.search_v2 import russell_recon_days
from studio.paths import db_path
from studio.db import UNIVERSE_PRIORITY_SQL as UPRI
from account2 import Account, DD_NEW, YEARS, metrics      # research_out/brain_account_waterfall_v1/account2.py

t0 = time.time()
def log(*a): print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
COST = 0.0015
W0, W1 = "2021-10-04", "2026-07-20"
WSTART = "2022-02-25"                                       # spec "window": fire dates + account calendar
TIE_SEEDS = [20261026 + k for k in range(10)]
OFFSETS = [0, 5, 10, 15, 20]
LIVE = dict(mode="brain", throttle=True, dd_cut=DD_NEW, throttle_style="live")   # waterfall S6_live
EQ = dict(mode="eq")

# ───────────────────────── fires (copied verbatim from universe_drag_v1/run.py) ─────────────────────────
Bk = Bars(); log("bars", Bk.n, "max", Bk.max_date)
F, fsrc = fires(rebuild=False)
log("fires", len(F), "from", os.path.relpath(fsrc, ROOT))
SC = setup_codes()
tier_rank = {sid: (0 if m["tier"] == "core" else 1) for sid, m in SC.items()}
reg_order = list(SC)
pri = sorted(reg_order, key=lambda s: (tier_rank[s], reg_order.index(s)))
code_list = [(sid, set(SC[sid]["codes"])) for sid in pri if SC[sid]["codes"]]
F = F[(F.d >= W0) & (F.d <= W1)].drop_duplicates(["ticker", "d"])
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
FL = F[F.setup.notna()].reset_index(drop=True)
assert len(FL) == 272_913, len(FL)

A = (Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.starts_of, Bk.ends_of)
def sim(idx, stop_in, mode, cost=COST):
    return brain_sim(*A, idx, np.full(len(idx), np.nan), stop_in, mode, True, cost)


def pullback(idx):
    """(waterfall / EXIT_COMPARE) mode-0 L pass + B pass on the same fills; trade = fill closes above the structural stop."""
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
    return D, {"fires": int(len(idx)), "filled": int(fm.sum()), "trades": int(len(k))}


PCOLS = ("b", "q", "E", "stop_L", "stop_B", "ret_L", "ret_B", "hold_L", "hold_B", "xbar_L", "xbar_B")
P, sanP = pullback(FL.ix.to_numpy(np.int64))
T = FL.iloc[P["k"]][["ticker", "d", "setup"]].reset_index(drop=True)
for c_ in PCOLS:
    T[c_] = P[c_]
T["core"] = T.setup.map(lambda s: SC[s]["tier"] == "core").to_numpy()
TE = pd.read_parquet(f"{EC}/trades.parquet")
same_trades = (len(TE) == len(T) and (TE.ticker.to_numpy() == T.ticker.to_numpy()).all() and (TE.d.to_numpy() == T.d.to_numpy()).all()
               and np.allclose(TE.ret_L, T.ret_L) and np.allclose(TE.ret_B, T.ret_B) and (TE.q.to_numpy() == T.q.to_numpy()).all()
               and (TE.b.to_numpy() == T.b.to_numpy()).all())
log("signal trade set identical to exit_compare_v1/trades.parquet:", same_trades, len(T)); assert same_trades

# C2 — random every-40th liquid bar per ticker (phase seed = tie-break seed), copied from universe_drag (pullback part only;
# the next-open part it also built never touches rng, so the stream is unchanged)
okbar = liq & (Bk.D >= W0) & (Bk.D <= W1) & ~np.isin(Bk.D, list(recon))
C2P, san_c2 = {}, {}
for sd in TIE_SEEDS:
    rng = np.random.default_rng(sd)
    ix = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(Bk.starts, Bk.ends)]).astype(np.int64)
    ix = np.sort(ix[okbar[ix]])
    Pc, sanc = pullback(ix)
    Tc = pd.DataFrame({"ticker": Bk.tk[Pc["b"]], "d": Bk.D[Pc["b"]], "setup": "random"})
    for c_ in PCOLS:
        Tc[c_] = Pc[c_]
    Tc["core"] = False
    C2P[sd] = Tc
    san_c2[str(sd)] = {"bars": int(len(ix)), "pullback": sanc}
log("C2 pullback sets", {sd: len(v) for sd, v in C2P.items()})

# ───────────────────────── filter inputs at the fire bar D (copied verbatim) ─────────────────────────
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
U = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, universe FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {UPRI})=1 ORDER BY ticker, date""").fetchdf()
spy = a.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close c FROM bars WHERE ticker='SPY' AND universe='index' ORDER BY date""").fetchdf()
a.close()
assert len(U) == Bk.n and (U.ticker.to_numpy() == Bk.tk).all() and (U.d.to_numpy().astype(str) == Bk.D).all()
spy = spy.drop_duplicates("d").set_index("d").c
SPY_START = str(spy.index.min())

dv = Bk.c * Bk.av
Lq = pd.DataFrame({"d": Bk.D[liq], "dv": dv[liq]})
pct = np.full(Bk.n, np.nan); pct[np.flatnonzero(liq)] = Lq.groupby("d").dv.rank(pct=True).to_numpy()
SIZE = np.nan_to_num(pct, nan=0.0) >= 2 / 3

spy_on = pd.Series(Bk.D).map(spy).to_numpy(float)
ratio = Bk.c / spy_on
Rr = pd.DataFrame({"tk": Bk.tk, "r": ratio})
ema = Rr.groupby("tk", sort=False).r.transform(lambda s: s.ewm(span=200, adjust=False).mean()).to_numpy()
nobs = Rr.r.notna().groupby(Rr.tk, sort=False).cumsum().to_numpy()
gap = Rr.r.isna() & (nobs > 0)
assert not gap.any(), int(gap.sum())
RS = np.isfinite(ratio) & (nobs >= 150) & (ratio > ema)
BOTH = SIZE & RS
first_rs = str(np.sort(Bk.D[np.flatnonzero(RS & okbar)])[0])
log("SPY from", SPY_START, "| first liquid bar with RS-intact possible:", first_rs)
assert first_rs == WSTART, first_rs

sm = json.load(open(os.path.join(ROOT, "data", "sector_map.json")))

# ───────────────────────── calendars ─────────────────────────
WFR = json.load(open(os.path.join(WF_DIR, "RESULT.json")))
c0, c1, cn = WFR["data"]["calendar"]
dd_ = pd.Series(Bk.D)
CAL_FULL = np.array(sorted(dd_[(dd_ >= c0) & (dd_ <= c1)].unique()))
assert len(CAL_FULL) == cn == 1269, len(CAL_FULL)
CAL_WIN = CAL_FULL[CAL_FULL >= WSTART]
assert CAL_WIN[0] == WSTART, CAL_WIN[0]

GEOM = {"L": ("xbar_L", "stop_L", "ret_L"), "B": ("xbar_B", "stop_B", "ret_B")}
MET = ["cagr", "maxdd", "sharpe", "ret2022", "mean_gross", "trades", "mean_npos"] + [f"y{y}" for y in YEARS]
ROWS = []


def year_sharpe(cal, curve, offset):
    """descriptive: annualised Sharpe of daily MTM returns inside each calendar year (same formula as metrics())."""
    C = curve[offset:]; d = cal[offset:]
    r = C[1:] / C[:-1] - 1; yr = np.array([x[:4] for x in d[1:]])
    out = {}
    for y in YEARS:
        rr = r[yr == y]
        out[f"shp{y}"] = float(rr.mean() / rr.std() * np.sqrt(252)) if len(rr) > 1 and rr.std() > 0 else np.nan
    return out


def run_set(label, X, geom, kw, cal):
    """50 paired runs on calendar `cal`; X is a frame or {seed: frame} (C2: seed = the random set)."""
    cob = np.searchsorted(cal, Bk.D)
    xc, scol, rcol = GEOM[geom]
    out = []
    for sd in TIE_SEEDS:
        Xs = X[sd] if isinstance(X, dict) else X
        assert len(Xs) > 0
        sec = pd.factorize(Xs.ticker.map(lambda t: sm.get(t) or "Unknown"))[0]
        tk = pd.factorize(Xs.ticker)[0]
        qd = Bk.D[Xs.q.to_numpy()]
        ent = np.searchsorted(cal, qd); assert (ent < len(cal)).all() and (cal[ent] == qd).all()
        acc = Account(cal, Bk.c, cob, tk, sec, Xs.core.to_numpy(), ent, Xs.E.to_numpy(), Xs.q.to_numpy())
        xb = Xs[xc].to_numpy(); ed = cob[xb]; assert (cal[ed] == Bk.D[xb]).all()
        arr = (ed, xb, Xs[scol].to_numpy(), Xs[rcol].to_numpy())
        rr_all = Xs[rcol].to_numpy()
        for off in OFFSETS:
            r = acc.run(*arr, seed=sd, offset=off, **kw)
            tkm = r["took"]
            row = {"arm": label, "seed": sd, "offset": off, "start": r["start"], **{m: r[m] for m in MET},
                   **year_sharpe(cal, r["curve"], off),
                   "n_cand": int(len(Xs)), "cand_mean_raw": float(rr_all.mean()),
                   "taken_mean_raw": float(rr_all[tkm].mean()) if tkm.any() else np.nan,
                   "taken_win": float((rr_all[tkm] > 0).mean()) if tkm.any() else np.nan}
            out.append(row)
    ROWS.extend(out)
    g = pd.DataFrame(out)
    log(f"{label:24s} CAGR {g.cagr.median():+6.2f} Sharpe {g.sharpe.median():+.3f} maxDD {g.maxdd.median():6.2f} "
        f"gross {g.mean_gross.median():.3f} trades {g.trades.median():.0f} cand {g.n_cand.median():.0f}")
    return g.set_index(["seed", "offset"]).sort_index()


SUMM = ["cagr", "sharpe", "maxdd", "ret2022", "mean_gross", "trades", "mean_npos", "n_cand", "cand_mean_raw",
        "taken_mean_raw", "taken_win"] + [f"y{y}" for y in YEARS] + [f"shp{y}" for y in YEARS]


def summ(g):
    s = {m: float(g[m].median()) for m in SUMM if m in g}
    s["range"] = {m: [float(g[m].min()), float(g[m].max())] for m in ("cagr", "sharpe", "maxdd")}
    s["sharpe_nan_runs"] = int(g.sharpe.isna().sum())
    return s


# ───────────────────────── reproduction (unwindowed, before the window) ─────────────────────────
URUNS = pd.read_csv(os.path.join(UD_DIR, "runs.csv"))
Tq = T[BOTH[T.b.to_numpy()]].reset_index(drop=True)
REPRO = {}
for nm, X, geom, kw, ref_arm in (("U_S3", T, "B", EQ, "D S3 signals unfiltered"),
                                 ("L_S6_live", T, "L", LIVE, "B live signals unfiltered"),
                                 ("Q_S3_BOTH", Tq, "B", EQ, "D S3 signals BOTH")):
    g = run_set("repro_" + nm, X, geom, kw, CAL_FULL)
    ref = URUNS[URUNS.arm == ref_arm].set_index(["seed", "offset"]).sort_index()
    assert ref.index.equals(g.index)
    diff = {m: float((g[m] - ref[m]).abs().max()) for m in ("cagr", "maxdd", "sharpe", "trades", "mean_gross")}
    REPRO[nm] = {"universe_drag_arm": ref_arm,
                 "median": {m: float(g[m].median()) for m in ("cagr", "sharpe", "maxdd", "mean_gross", "trades")},
                 "universe_drag_median": {m: float(ref[m].median()) for m in ("cagr", "sharpe", "maxdd", "mean_gross", "trades")},
                 "max_abs_diff_per_run": diff, "exact": bool(all(v < 1e-9 for v in diff.values()))}
    log("repro", nm, REPRO[nm]["exact"], diff)
    assert REPRO[nm]["exact"], nm
ROWS.clear()

# ───────────────────────── windowed arms ─────────────────────────
win = lambda X: X[X.d.to_numpy() >= WSTART].reset_index(drop=True)
TW = win(T)
ARMS = {
    "Q": (win(Tq), "B", EQ),
    "R": ({sd: win(X[BOTH[X.b.to_numpy()]]) for sd, X in C2P.items()}, "B", EQ),
    "U": (TW, "B", EQ),
    "L": (TW, "L", LIVE),
}
G = {k: run_set(k, *v, CAL_WIN) for k, v in ARMS.items()}
for k in G:
    assert G[k].index.equals(G["Q"].index)
    assert (G[k].start == G["Q"].start).all()
    assert G[k].sharpe.notna().all(), k

# SPY over the same calendar, per offset
spyc = spy.reindex(CAL_WIN).ffill(); assert spyc.notna().all()
SPY = {off: metrics(CAL_WIN, spyc.to_numpy(float), off) | year_sharpe(CAL_WIN, spyc.to_numpy(float), off) for off in OFFSETS}
spy_sh = pd.Series([SPY[off]["sharpe"] for sd, off in G["Q"].index], index=G["Q"].index)
spy_dd = pd.Series([SPY[off]["maxdd"] for sd, off in G["Q"].index], index=G["Q"].index)
log("SPY", {off: round(SPY[off]["sharpe"], 3) for off in OFFSETS}, "cagr", {off: round(SPY[off]["cagr"], 2) for off in OFFSETS})

Q, R, Uu, L = G["Q"], G["R"], G["U"], G["L"]
q1 = int((Q.sharpe > R.sharpe).sum())
q2 = int((Q.sharpe > spy_sh).sum())
q3s = int((Q.sharpe > L.sharpe).sum())
q3dd = float((Q.maxdd - L.maxdd).median())
TESTS = {
    "Q1_signals_vs_random_same_field": {"wins": q1, "of": 50, "threshold": 40, "pass": q1 >= 40,
                                        "median_paired_delta": {m: float((Q[m] - R[m]).median()) for m in ("cagr", "sharpe", "maxdd")}},
    "Q2_vs_SPY": {"wins": q2, "of": 50, "threshold": 40, "pass": q2 >= 40, "informational_not_a_gate": True,
                  "median_paired_delta": {"cagr": float((Q.cagr - pd.Series([SPY[o]["cagr"] for s, o in Q.index], index=Q.index)).median()),
                                          "sharpe": float((Q.sharpe - spy_sh).median()), "maxdd": float((Q.maxdd - spy_dd).median())}},
    "Q3_vs_live": {"sharpe_wins": q3s, "of": 50, "threshold": 40, "median_paired_delta_maxdd_pp": q3dd,
                   "maxdd_rule": q3dd >= -5.0, "pass": bool(q3s >= 40 and q3dd >= -5.0),
                   "median_paired_delta": {m: float((Q[m] - L[m]).median()) for m in ("cagr", "sharpe", "maxdd")}},
}
p1, p3 = TESTS["Q1_signals_vs_random_same_field"]["pass"], TESTS["Q3_vs_live"]["pass"]
verdict = "PAPER_BOOK" if (p1 and p3) else ("FIELD_ONLY" if p3 else "NULL")
log("TESTS", {k: (v.get("wins", v.get("sharpe_wins")), v["pass"]) for k, v in TESTS.items()}, "dmaxDD", round(q3dd, 2))
log("VERDICT", verdict)

# ───────────────────────── descriptive ─────────────────────────
DESC = {"per_arm": {k: summ(g) for k, g in G.items()},
        "SPY": {"per_offset": SPY, "median_over_offsets": {k_: float(np.median([SPY[o][k_] for o in OFFSETS]))
                                                           for k_ in SPY[0] if k_ not in ("start", "end")}},
        "Q_vs_U": {"sharpe_wins": int((Q.sharpe > Uu.sharpe).sum()),
                   "median_paired_delta": {m: float((Q[m] - Uu[m]).median()) for m in ("cagr", "sharpe", "maxdd", "mean_gross", "trades")}},
        "Q1_per_year_paired_wins": {y: {"sharpe_wins": int((Q[f"shp{y}"] > R[f"shp{y}"]).sum()),
                                        "return_wins": int((Q[f"y{y}"] > R[f"y{y}"]).sum()),
                                        "valid_pairs": int((Q[f"shp{y}"].notna() & R[f"shp{y}"].notna()).sum())}
                                    for y in YEARS if y != "2021"},
        "candidates": {"Q": int(len(ARMS["Q"][0])), "U_L": int(len(TW)),
                       "R_per_set": {str(sd): int(len(X)) for sd, X in ARMS["R"][0].items()},
                       "Q_core_share": float(ARMS["Q"][0].core.mean()), "U_core_share": float(TW.core.mean()),
                       "mean_ret_B": {"Q": float(ARMS["Q"][0].ret_B.mean()), "U": float(TW.ret_B.mean()),
                                      "R_pooled": float(pd.concat(ARMS["R"][0].values()).ret_B.mean())},
                       "mean_ret_L_U": float(TW.ret_L.mean())}}

pd.DataFrame(ROWS).to_csv(f"{H}/runs.csv", index=False)
OUT = {"name": "QUALITY_BOOK_V1", "seal": SEAL, "built": time.strftime("%Y-%m-%d %H:%M:%S"),
       "data": {"bars_max_date": Bk.max_date, "fires_source": os.path.relpath(fsrc, ROOT), "fire_window": [WSTART, W1],
                "calendar": [str(CAL_WIN[0]), str(CAL_WIN[-1]), int(len(CAL_WIN))], "spy_first_date": SPY_START,
                "first_RS_intact_liquid_bar": first_rs},
       "sanity": {"signal_pullback": sanP, "C2_sets": san_c2},
       "reproduction_unwindowed": REPRO, "tests": TESTS, "verdict": verdict, "descriptive": DESC,
       "secs": round(time.time() - t0, 1)}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=float)
log("DONE ->", f"{H}/RESULT.json")
