"""UNIVERSE_DRAG_V1 — sealed study (spec.json, seal 24aa127eb73c8686).
usage (repo root):  nice -n 10 backend/.venv/bin/python research_out/universe_drag_v1/run.py 24aa127eb73c8686

(A) descriptive: where does the -3 %/yr random-entry drag of the Brain's liquid universe come from?
    C2 random entries (every-40th liquid bar, seeded phase) under S1 mechanics (next-open, Book exit, 10 eq slots),
    split by dollar-volume quintile, price band, sector, RS-intact, universe label (descriptive only).
(B) test (k = 3): SIZE / RS / BOTH filters at the fire bar D on the LIVE pipeline (S6 with the live-like
    book-shrink throttle = waterfall "S6_live"), paired vs unfiltered, and vs C2 random entries put through the
    same filtered live pipeline.

Reuse: the account engine is imported from research_out/brain_account_waterfall_v1/account2.py (not copied);
the fire / pullback / next-open / C2 construction is copied verbatim from that study's run.py (it cannot be imported:
it executes on import and writes its own RESULT.json) and is verified by reproduction (trade set == exit_compare
trades.parquet; unfiltered S6_live, S3 and C2_S3 == waterfall runs.csv run for run).
Writes only inside this folder.
"""
import os, sys, json, time, hashlib
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
WF_DIR = os.path.join(ROOT, "research_out", "brain_account_waterfall_v1")
EC = os.path.join(ROOT, "research_out", "exit_compare_v1")

# ───────────────────────── seal ─────────────────────────
SEAL = sys.argv[1] if len(sys.argv) > 1 else ""
_h = hashlib.sha256(open(os.path.join(H, "spec.json"), "rb").read()).hexdigest()[:16]
assert SEAL == _h == open(os.path.join(H, "seal.txt")).read().strip() == "24aa127eb73c8686", (SEAL, _h)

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
TIE_SEEDS = [20261026 + k for k in range(10)]
OFFSETS = [0, 5, 10, 15, 20]
LIVE = dict(mode="brain", throttle=True, dd_cut=DD_NEW, throttle_style="live")   # waterfall S6_live
EQ = dict(mode="eq")

# ───────────────────────── fires (copied from brain_account_waterfall_v1/run.py) ─────────────────────────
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


def next_open_book(Fs, core):
    """(waterfall) mode 1 entry open[D+1], stop = 0.85 x entry, trail on ATR%[D+1], 60 bars."""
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

# C2 — random every-40th liquid bar per ticker (phase seed = tie-break seed), copied from the waterfall
okbar = liq & (Bk.D >= W0) & (Bk.D <= W1) & ~np.isin(Bk.D, list(recon))
C2P, C2N, san_c2 = {}, {}, {}
for sd in TIE_SEEDS:
    rng = np.random.default_rng(sd)
    ix = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(Bk.starts, Bk.ends)]).astype(np.int64)
    ix = np.sort(ix[okbar[ix]])
    Pc, sanc = pullback(ix)                                       # S3..S6 geometry (Part B)
    Tc = pd.DataFrame({"ticker": Bk.tk[Pc["b"]], "d": Bk.D[Pc["b"]], "setup": "random"})
    for c_ in PCOLS:
        Tc[c_] = Pc[c_]
    Tc["core"] = False
    C2P[sd] = Tc
    Fs = pd.DataFrame({"ticker": Bk.tk[ix], "d": Bk.D[ix], "setup": "random", "ix": ix})
    Tn, sann = next_open_book(Fs, np.zeros(len(ix), bool))      # S1 mechanics (Part A)
    C2N[sd] = Tn
    san_c2[str(sd)] = {"bars": int(len(ix)), "pullback": sanc, "next_open": sann}
log("C2 sets: pullback", {sd: len(v) for sd, v in C2P.items()}, "next-open", {sd: len(v) for sd, v in C2N.items()})

# ───────────────────────── filter inputs at the fire bar D ─────────────────────────
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
U = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, universe FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {UPRI})=1 ORDER BY ticker, date""").fetchdf()
spy = a.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close c FROM bars WHERE ticker='SPY' AND universe='index' ORDER BY date""").fetchdf()
a.close()
assert len(U) == Bk.n and (U.ticker.to_numpy() == Bk.tk).all() and (U.d.to_numpy().astype(str) == Bk.D).all()
UNIV = U.universe.to_numpy().astype(str)
spy = spy.drop_duplicates("d").set_index("d").c
SPY_START = str(spy.index.min())

# SIZE: dollar volume pct rank among the date's liquid rows
dv = Bk.c * Bk.av
L = pd.DataFrame({"d": Bk.D[liq], "dv": dv[liq]})
pct = np.full(Bk.n, np.nan); pct[np.flatnonzero(liq)] = L.groupby("d").dv.rank(pct=True).to_numpy()
SIZE = np.nan_to_num(pct, nan=0.0) >= 2 / 3
DVQ = np.where(np.isfinite(pct), np.clip(np.ceil(pct * 5), 1, 5), 0).astype(int)

# RS: ratio = close / SPY close; intact if ratio > EMA200(ratio) (ewm span 200, adjust=False, own history), >= 150 bars
spy_on = pd.Series(Bk.D).map(spy).to_numpy(float)
ratio = Bk.c / spy_on
R = pd.DataFrame({"tk": Bk.tk, "r": ratio})
ema = R.groupby("tk", sort=False).r.transform(lambda s: s.ewm(span=200, adjust=False).mean()).to_numpy()
nobs = R.r.notna().groupby(R.tk, sort=False).cumsum().to_numpy()
# no gaps inside a ticker's ratio history after its first valid ratio
gap = R.r.isna() & (nobs > 0)
assert not gap.any(), int(gap.sum())
RS = np.isfinite(ratio) & (nobs >= 150) & (ratio > ema)
FILTERS = {"SIZE": SIZE, "RS": RS, "BOTH": SIZE & RS}
first_rs = str(np.sort(Bk.D[np.flatnonzero(RS & okbar)])[0])
log("SPY from", SPY_START, "| first liquid bar with RS-intact possible:", first_rs)

sm = json.load(open(os.path.join(ROOT, "data", "sector_map.json")))
SECTOR = pd.Series(Bk.tk).map(lambda t: sm.get(t) or "Unknown").to_numpy()

# ───────────────────────── calendar (= waterfall common calendar) + accounts ─────────────────────────
WFR = json.load(open(os.path.join(WF_DIR, "RESULT.json")))
c0, c1, cn = WFR["data"]["calendar"]
dd_ = pd.Series(Bk.D); cal = np.array(sorted(dd_[(dd_ >= c0) & (dd_ <= c1)].unique()))
assert len(cal) == cn == 1269, len(cal)
cob = np.searchsorted(cal, Bk.D)


def make_acc(X):
    sec = pd.factorize(X.ticker.map(lambda t: sm.get(t) or "Unknown"))[0]
    tk = pd.factorize(X.ticker)[0]
    ent = np.searchsorted(cal, Bk.D[X.q.to_numpy()]); assert (cal[ent] == Bk.D[X.q.to_numpy()]).all()
    return Account(cal, Bk.c, cob, tk, sec, X.core.to_numpy(), ent, X.E.to_numpy(), X.q.to_numpy())


def arrays(X, xcol, scol, rcol):
    xb = X[xcol].to_numpy(); ed = cob[xb]; assert (cal[ed] == Bk.D[xb]).all()
    return ed, xb, X[scol].to_numpy(), X[rcol].to_numpy()


GEOM = {"L": ("xbar_L", "stop_L", "ret_L"), "B": ("xbar_B", "stop_B", "ret_B"), "N": ("xbar", "stop", "ret")}
MET = ["cagr", "maxdd", "sharpe", "ret2022", "mean_gross", "trades", "mean_npos"] + [f"y{y}" for y in YEARS]
first_rs_t = int(np.searchsorted(cal, first_rs))
ROWS = []


def run_set(label, X, geom, kw, seeds, extra=None):
    """50 paired runs; X is a frame or {seed: frame} (C2: seed = the random set)."""
    xc, scol, rcol = GEOM[geom]
    out = []
    for sd in seeds:
        Xs = X[sd] if isinstance(X, dict) else X
        if len(Xs) == 0:
            for off in OFFSETS:
                out.append({"arm": label, "seed": sd, "offset": off, "trades": 0, "n_cand": 0})
            continue
        acc = make_acc(Xs); arr = arrays(Xs, xc, scol, rcol)
        rr_all = Xs[rcol].to_numpy()
        for off in OFFSETS:
            r = acc.run(*arr, seed=sd, offset=off, **kw)
            tk = r["took"]
            row = {"arm": label, "seed": sd, "offset": off, **{m: r[m] for m in MET},
                   "n_cand": int(len(Xs)), "cand_mean_raw": float(rr_all.mean()),
                   "taken_mean_raw": float(rr_all[tk].mean()) if tk.any() else np.nan,
                   "taken_win": float((rr_all[tk] > 0).mean()) if tk.any() else np.nan}
            # descriptive only (caveat check): the same curve measured from the first RS-eligible session
            if extra == "post_rs":
                o2 = max(off, first_rs_t)
                m2 = metrics(cal, r["curve"], o2)
                row |= {"post_rs_cagr": m2["cagr"], "post_rs_sharpe": m2["sharpe"], "post_rs_maxdd": m2["maxdd"]}
            out.append(row)
    ROWS.extend(out)
    g = pd.DataFrame(out)
    log(f"{label:28s} CAGR {g.cagr.median():+6.2f} Sharpe {g.sharpe.median():+.3f} maxDD {g.maxdd.median():6.2f} "
        f"gross {g.mean_gross.median():.3f} trades {g.trades.median():.0f} cand {g.n_cand.median():.0f}")
    return g.set_index(["seed", "offset"]).sort_index()


def summ(g):
    s = {m: float(g[m].median()) for m in MET + ["n_cand", "cand_mean_raw", "taken_mean_raw", "taken_win"] if m in g}
    s["range"] = {m: [float(g[m].min()), float(g[m].max())] for m in ("cagr", "sharpe", "maxdd")}
    s["sharpe_nan_runs"] = int(g.sharpe.isna().sum())
    return s


# ───────────────────────── reproduction ─────────────────────────
WRUNS = pd.read_csv(os.path.join(WF_DIR, "runs.csv"))
REPRO = {}
for nm, X, geom, kw in (("S6_live", T, "L", LIVE), ("S3", T, "B", EQ), ("C2_S3", C2P, "B", EQ)):
    g = run_set("repro_" + nm, X if nm != "C2_S3" else C2P, geom, kw, TIE_SEEDS)
    ref = WRUNS[WRUNS.step == nm].set_index(["seed", "offset"]).sort_index()
    assert ref.index.equals(g.index)
    diff = {m: float((g[m] - ref[m]).abs().max()) for m in ("cagr", "maxdd", "sharpe", "trades", "mean_gross")}
    REPRO[nm] = {"median": {m: float(g[m].median()) for m in ("cagr", "sharpe", "maxdd", "mean_gross", "trades")},
                 "waterfall_median": {m: float(ref[m].median()) for m in ("cagr", "sharpe", "maxdd", "mean_gross", "trades")},
                 "max_abs_diff_per_run": diff, "exact": bool(all(v < 1e-9 for v in diff.values()))}
    log("repro", nm, REPRO[nm]["exact"], diff)
    assert REPRO[nm]["exact"], nm
ROWS.clear()

# ───────────────────────── PART A — descriptive diagnosis on C2 under S1 mechanics ─────────────────────────
BAND = {0: "$5-21", 1: "$21-89", 2: "$89+"}
SPLITS = [("all", lambda b: np.ones(len(b), bool), ["all"])]
SPLITS += [("dv_quintile", None, [1, 2, 3, 4, 5]), ("price_band", None, [0, 1, 2]),
           ("sector", None, sorted(set(SECTOR[np.flatnonzero(okbar)]))), ("rs_intact", None, [True, False]),
           ("universe_label", None, sorted(set(UNIV[np.flatnonzero(okbar)])))]
KEY = {"dv_quintile": DVQ, "price_band": Bk.band, "sector": SECTOR, "rs_intact": RS, "universe_label": UNIV}
PARTA = {}
for split, fn, levels in SPLITS:
    PARTA[split] = {}
    for lv in levels:
        sub = {sd: (X if split == "all" else X[KEY[split][X.b.to_numpy()] == lv]).reset_index(drop=True) for sd, X in C2N.items()}
        name = f"A {split}={BAND.get(lv, lv) if split == 'price_band' else lv}"
        g = run_set(name, sub, "N", EQ, TIE_SEEDS)
        s = summ(g)
        # candidate-level (all random trades in the bucket, pooled over the 10 sets)
        pool = pd.concat(sub.values())
        dd = pool.groupby("d").ret.mean()
        s["pooled_cand_mean_raw"] = float(pool.ret.mean())
        s["pooled_cand_mean_raw_dayweighted"] = float(dd.mean())
        s["pooled_cand_mean_raw_2022"] = float(pool.ret[pool.d.str[:4] == "2022"].mean())
        s["share_of_random_bars"] = float(np.mean([len(sub[sd]) / len(C2N[sd]) for sd in TIE_SEEDS]))
        PARTA[split][str(BAND.get(lv, lv) if split == "price_band" else lv)] = s

# ───────────────────────── PART B — filters on the live pipeline ─────────────────────────
PB = {}; PBG = {}
PBG["sig_none"] = run_set("B live signals unfiltered", T, "L", LIVE, TIE_SEEDS, extra="post_rs")
PBG["rnd_none"] = run_set("B live random unfiltered", C2P, "L", LIVE, TIE_SEEDS, extra="post_rs")
SHARE = {}
for fn, M in FILTERS.items():
    Tf = T[M[T.b.to_numpy()]].reset_index(drop=True)
    Cf = {sd: X[M[X.b.to_numpy()]].reset_index(drop=True) for sd, X in C2P.items()}
    PBG[f"sig_{fn}"] = run_set(f"B live signals {fn}", Tf, "L", LIVE, TIE_SEEDS, extra="post_rs")
    PBG[f"rnd_{fn}"] = run_set(f"B live random {fn}", Cf, "L", LIVE, TIE_SEEDS, extra="post_rs")
    PBG[f"s3_{fn}"] = run_set(f"D S3 signals {fn}", Tf, "B", EQ, TIE_SEEDS)
    SHARE[fn] = {"fires_removed": float(1 - M[FL.ix.to_numpy()].mean()),
                 "signal_trades_removed": float(1 - M[T.b.to_numpy()].mean()),
                 "random_trades_removed_median": float(np.median([1 - M[X.b.to_numpy()].mean() for X in C2P.values()])),
                 "signal_trades_kept": int(len(Tf)),
                 "signal_trades_removed_by_year": {y: float(1 - M[T.b.to_numpy()][T.d.str[:4].to_numpy() == y].mean()) for y in YEARS},
                 "signal_cand_mean_ret_L_kept": float(Tf.ret_L.mean()), "signal_cand_mean_ret_B_kept": float(Tf.ret_B.mean())}
PBG["s3_none"] = run_set("D S3 signals unfiltered", T, "B", EQ, TIE_SEEDS)
SHARE["none"] = {"signal_cand_mean_ret_L_kept": float(T.ret_L.mean()), "signal_cand_mean_ret_B_kept": float(T.ret_B.mean())}

base = PBG["sig_none"]
for fn in ["none"] + list(FILTERS):
    sg, rg = PBG[f"sig_{fn}"], PBG[f"rnd_{fn}"]
    assert sg.index.equals(base.index) and rg.index.equals(base.index)
    e = {"signals": summ(sg), "random_same_filter": summ(rg), "s3_signals": summ(PBG[f"s3_{fn}"])}
    e["signals_beat_random_sharpe_runs"] = int((sg.sharpe > rg.sharpe).sum())
    e["paired_median_delta_signals_minus_random"] = {m: float((sg[m] - rg[m]).median()) for m in ("cagr", "sharpe", "maxdd")}
    e["post_rs_descriptive"] = {"signals_median_sharpe": float(sg.post_rs_sharpe.median()), "signals_median_cagr": float(sg.post_rs_cagr.median()),
                                "random_median_sharpe": float(rg.post_rs_sharpe.median())}
    if fn != "none":
        e["rule1_sharpe_up_runs"] = int((sg.sharpe > base.sharpe).sum())
        e["rule2_median_delta_maxdd_pp"] = float((sg.maxdd - base.maxdd).median())
        e["rule3_signals_beat_filtered_random_runs"] = e["signals_beat_random_sharpe_runs"]
        e["paired_median_delta_vs_unfiltered"] = {m: float((sg[m] - base[m]).median()) for m in ("cagr", "sharpe", "maxdd", "mean_gross", "trades", "ret2022")}
        e["rule1"] = e["rule1_sharpe_up_runs"] >= 40
        e["rule2"] = e["rule2_median_delta_maxdd_pp"] >= -5.0
        e["rule3"] = e["rule3_signals_beat_filtered_random_runs"] >= 35
        e["HELPS"] = bool(e["rule1"] and e["rule2"] and e["rule3"])
        e["post_rs_descriptive"]["sharpe_up_runs_vs_unfiltered"] = int((sg.post_rs_sharpe > base.post_rs_sharpe).sum())
        s3b = PBG["s3_none"]; s3f = PBG[f"s3_{fn}"]
        e["s3_paired"] = {"sharpe_up_runs": int((s3f.sharpe > s3b.sharpe).sum()),
                          "median_delta": {m: float((s3f[m] - s3b[m]).median()) for m in ("cagr", "sharpe", "maxdd")}}
    PB[fn] = e

helps = [f for f in FILTERS if PB[f]["HELPS"]]
field = [f for f in FILTERS if PB[f]["rule1"] and PB[f]["rule2"] and not PB[f]["rule3"]]
if helps:
    best = max(helps, key=lambda f: PB[f]["paired_median_delta_vs_unfiltered"]["sharpe"])
    verdict = {"verdict": "FILTER_CANDIDATE", "helps": helps, "best_by_median_paired_dSharpe": best}
elif field:
    verdict = {"verdict": "FIELD_ONLY", "field_only": field}
else:
    verdict = {"verdict": "NULL"}
log("VERDICT", verdict)

# SPY over the same calendar
spyc = spy.reindex(cal).ffill(); assert spyc.notna().all()
c1 = [metrics(cal, spyc.to_numpy(float), off) for off in OFFSETS]
C1 = {"offset0": c1[0], "median_over_offsets": {k_: float(np.median([d[k_] for d in c1])) for k_ in c1[0] if k_ not in ("start", "end")}}

pd.DataFrame(ROWS).to_csv(f"{H}/runs.csv", index=False)
OUT = {"name": "UNIVERSE_DRAG_V1", "seal": SEAL, "built": time.strftime("%Y-%m-%d %H:%M:%S"),
       "data": {"bars_max_date": Bk.max_date, "fires_source": os.path.relpath(fsrc, ROOT), "window": [W0, W1],
                "calendar": [str(cal[0]), str(cal[-1]), int(len(cal))], "spy_first_date": SPY_START,
                "first_RS_intact_liquid_bar": first_rs},
       "sanity": {"signal_pullback": sanP, "C2_sets": san_c2},
       "reproduction": REPRO, "part_A": PARTA, "part_B": PB, "share_removed": SHARE, "verdict": verdict,
       "spy": C1, "secs": round(time.time() - t0, 1)}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=float)
log("DONE ->", f"{H}/RESULT.json")
