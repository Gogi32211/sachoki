"""ACCUM_HJW_V1 — H/J/W 2-bar accumulation signature in a tight base → breakout (spec.json).
usage: backend/.venv/bin/python research_out/hjw_ref_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, H); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from port import port
from hbook import HBook
from common import Book, ci_diff
from studio.db import UNIVERSE_PRIORITY_SQL as U

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
ALPHA = 0.05 / 2; rng = np.random.default_rng(20261119); NB, WIN, ATRM = 15, 15, 2.5
Q = "SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v, atr_14 atr, coalesce(t_sig,'') t, coalesce(z_sig,'') z, coalesce(l_sig,'') ls FROM bars"


def features(X):
    tk = X.ticker.to_numpy(); a = {k: X[k].to_numpy(float) for k in ("o", "h", "l", "c", "v", "atr")}
    n = len(X); cc = X.groupby("ticker", sort=False).cumcount().to_numpy()
    sh1 = lambda x: np.r_[np.nan, x[:-1]]
    roll = lambda x, f: getattr(pd.Series(x).rolling(WIN), f)().to_numpy()
    hh = sh1(roll(a["h"], "max")); ll = sh1(roll(a["l"], "min")); atrp = sh1(a["atr"]); okw = cc >= WIN
    base = okw & ((hh - ll) <= ATRM * atrp)
    brk = base & (a["c"] > hh)
    rep = np.zeros(n, bool)
    for k in range(1, 6):
        rep |= np.r_[np.zeros(k, bool), brk[:-k]] & np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
    brk &= ~rep
    # floor alternative: base over t-14..t (incl. t), close in the lower half
    hh0 = roll(a["h"], "max"); ll0 = roll(a["l"], "min"); fl = (cc >= WIN - 1) & ((hh0 - ll0) <= ATRM * a["atr"]) & (a["c"] <= (hh0 + ll0) / 2)
    frep = np.zeros(n, bool)
    for k in range(1, 6):
        frep |= np.r_[np.zeros(k, bool), fl[:-k]] & np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
    fl &= ~frep
    sigs = {}
    tzbull = X.t.to_numpy() != ""; tzbear = (X.t.to_numpy() == "") & (X.z.to_numpy() != ""); L1 = X.ls.str.replace("L", "", regex=False).to_numpy()
    versions = {"1": (tzbull, tzbear, L1)}
    for k in (2, 3):
        code, w = port(a["o"], a["h"], a["l"], a["c"], a["v"], tk, k)
        versions[str(k)] = (np.char.startswith(code.astype(str), "H"), np.char.startswith(code.astype(str), "J"), np.char.replace(w.astype(str), "L", ""))
    for ver, (bull, bear, wd) in versions.items():
        wd = wd.astype(str); has = lambda ch: np.char.find(wd, ch) >= 0
        good = (bull & has("3")) | (bear & (has("5") | has("2"))); bad = (bull & has("1")) | (bear & has("6"))
        g15 = sh1(roll(good.astype(float), "sum")); b15 = sh1(roll(bad.astype(float), "sum"))
        g15f = roll(good.astype(float), "sum"); b15f = roll(bad.astype(float), "sum")
        sigs[ver] = ((g15 >= 3) & (g15 >= b15), (g15f >= 3) & (g15f >= b15f))
    return brk, fl, sigs


def outcome(X, Bk, A):
    pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
    hi = pos.reindex(pd.MultiIndex.from_arrays([X.ticker, X.d])).to_numpy(); ok = np.isfinite(hi)
    return np.where(ok, A[np.where(ok, hi, 0).astype(np.int64)], np.nan), np.where(ok, Bk.band[np.where(ok, hi, 0).astype(np.int64)], -1)


def day_sums(x, d, m):
    df = pd.DataFrame({"d": d[m], "x": x[m]}).groupby("d").x.agg(["sum", "size"]); return df


def lift_boot(x, d, s2, s1, nb=5000):
    """day-clustered bootstrap of lift2 and (lift2 − lift1) on the same events."""
    days, ix = np.unique(d, return_inverse=True); nd = len(days)
    G = {nm: (np.bincount(ix, x * m, nd), np.bincount(ix, m.astype(float), nd)) for nm, m in
         (("s2", s2), ("n2", ~s2), ("s1", s1), ("n1", ~s1))}
    I = rng.integers(0, nd, (nb, nd))
    mean = lambda nm: G[nm][0][I].sum(1) / G[nm][1][I].sum(1)
    l2 = mean("s2") - mean("n2"); l1 = mean("s1") - mean("n1")
    return float(np.percentile(l2, 100 * ALPHA)), float(np.percentile(l2 - l1, 100 * ALPHA))


# ═════ hist ═════
X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute(
    f"{Q} WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date").fetchdf()
log("hist rows", len(X)); brk, fl, sigs = features(X); log("features done; breakouts", int(brk.sum()), "floor bars", int(fl.sum()))
Bk = HBook(seed=20261119, first="2004-01-02", last="2021-09-30"); el = np.flatnonzero(Bk.ok); A = np.full(Bk.n, np.nan); A[el] = Bk.adj(el)
xA, band = outcome(X, Bk, A); D = X.d.to_numpy(); Y = D.astype("U4"); del Bk, A
ev = brk & np.isfinite(xA); x, d, y = xA[ev], D[ev], Y[ev]; s2, s1, s3 = sigs["2"][0][ev], sigs["1"][0][ev], sigs["3"][0][ev]
lift = lambda s: float(x[s].mean() - x[~s].mean())
L2, L1, L3 = lift(s2), lift(s1), lift(s3); b2, b21 = lift_boot(x, d, s2, s1)
yrs = {yy: round(float(x[(y == yy) & s2].mean() - x[(y == yy) & ~s2].mean()), 2) for yy in sorted(set(y)) if ((y == yy) & s2).sum() >= 20}
ny = sum(v > 0 for v in yrs.values())
R = {"seal": SEAL, "breakouts": int(ev.sum()), "base_rate": {"mean": round(float(x.mean()), 3),
     "years": {yy: round(float(x[y == yy].mean()), 2) for yy in sorted(set(y))}},
     "share_sig": {"1": round(float(s1.mean()), 3), "2": round(float(s2.mean()), 3), "3": round(float(s3.mean()), 3)},
     "mean_by_sig": {v: {"sig": round(float(x[s].mean()), 3), "no_sig": round(float(x[~s].mean()), 3)} for v, s in (("1", s1), ("2", s2), ("3", s3))},
     "T1": {"lift2": round(L2, 3), "bound": round(b2, 3), "years": yrs, "years_pos": f"{ny}/{len(yrs)}"},
     "T2": {"lift2_minus_lift1": round(L2 - L1, 3), "bound": round(b21, 3), "lift1": round(L1, 3)},
     "lift3": round(L3, 3),
     "bands": {lab: {"lift2": round(float(x[(band[ev] == b) & s2].mean() - x[(band[ev] == b) & ~s2].mean()), 3), "n": int((band[ev] == b).sum())}
               for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}}
R["tests"] = {"T1_signature_lift": "PASS" if (L2 >= 0.5 and b2 > 0 and ny >= 12) else "FAIL",
              "T2_beats_one_bar": "PASS" if (L2 - L1 >= 0.3 and b21 > 0) else "FAIL"}
fe = fl & np.isfinite(xA); fx = xA[fe]; f2 = sigs["2"][1][fe]; f1 = sigs["1"][1][fe]
R["floor_alternative"] = {"events": int(fe.sum()), "mean_all": round(float(fx.mean()), 3), "sig2": round(float(fx[f2].mean()), 3),
                          "no_sig2": round(float(fx[~f2].mean()), 3), "sig1": round(float(fx[f1].mean()), 3), "share_sig2": round(float(f2.mean()), 3)}
log("HIST", json.dumps({k: R[k] for k in ("breakouts", "share_sig", "mean_by_sig", "T1", "T2", "lift3", "tests", "floor_alternative")}, default=str))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); del X, sigs

# ═════ holdout (production, descriptive) ═════
P = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute(
    f"{Q} WHERE universe <> 'index' AND date >= DATE '2021-06-01' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date").fetchdf()
BkP = Book(seed=20261119); assert len(P) == BkP.n
elP = np.flatnonzero(BkP.ok); AP = np.full(BkP.n, np.nan); AP[elP] = BkP.adj(elP)
brkP, flP, sigP = features(P); inH = (P.d.to_numpy() >= "2021-10-04") & (P.d.to_numpy() <= "2026-07-20")
evP = brkP & np.isfinite(AP) & inH; xp = AP[evP]; p2, p1 = sigP["2"][0][evP], sigP["1"][0][evP]
R["holdout"] = {"breakouts": int(evP.sum()), "base_rate": round(float(xp.mean()), 3), "lift2": round(float(xp[p2].mean() - xp[~p2].mean()), 3),
                "lift1": round(float(xp[p1].mean() - xp[~p1].mean()), 3)}
log("HOLDOUT", R["holdout"]); json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("done")
