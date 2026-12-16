"""EDGE_COIL_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 → seeded noise; RA_DRY_LOOSE=1 also opens the first tests)
Fires = data/fires.parquet (historical Edge atoms × Book21 rows, ok & all four RSIs present on the fire bar). Book21 entry next open.
H1 (two-sided, side fixed by the MINE sign): arm = C10 (compression on the fire bar or the 10 bars before);
    control = the SAME atom, not C10, same cell (atom × calendar month × ATR split [Book21 ATR quintile top-2 vs rest]), ≥ 2 controls.
H2 (two-sided): arm = CF10 (C10 and pos60 < 0.2); control = the same atom, not C10, pos60 < 0.2, same cell.
x_i = M_i − mean M(controls in the cell). Pooled Δ = Σ w x / Σ w with w = 1 / (arm fires of that atom in the window) → every atom
weighs the same; only atoms with ≥ 20 arm fires (finite x) in the window count.
First test (per hypothesis): MINE |Δ| < 0.25 → STOP. side = sign(MINE Δ).
SUPPORTED = side·Δ_VERIFY ≥ 0.19 & block bound (α 0.025, side) beyond 0 & ≥ 12/18 years (2004-21, weighted Δ per year) with the side &
            side·Δ_VERIFY > placebo p95 (200 within-cell label shuffles) & ≥ 200 days & ≥ 100 tickers (MINE ∪ VERIFY).
WEAK = side·Δ_VERIFY ≥ 0.10 & day bound beyond 0. Else NULL. Per-atom table: descriptive."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DRY = os.environ.get("RA_DRY") == "1"; LOOSE = DRY and os.environ.get("RA_DRY_LOOSE") == "1"; SFX = "_DRY" if DRY else ""
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; SEED = SPEC["seed"]; BAR = SPEC["bar_numbers"]
for f_, h_ in SPEC["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
NPL = 5 if LOOSE else SPEC["n_placebo"]; MINA = 20

bk = Book21(first="2004-01-02", last="2026-12-31"); M2 = bk.market_excess(); Dd = bk.D.astype(str)
Fz = pd.read_parquet(f"{H}/data/fires.parquet"); row = Fz.row.to_numpy(np.int64); n = len(Fz)
assert (Dd[row] == Fz.d.to_numpy()).all(), "fires not aligned with the frame"; assert not Fz.duplicated(["atom", "row"]).any()
win = np.full(n, "", dtype=object)
for nm in ("MINE", "VERIFY"): win[bk.in_window(row, *W[nm])] = nm
M = np.where(bk.ok[row] & (win != ""), M2[row], np.nan)
if DRY: M = np.where(np.isfinite(M), np.random.default_rng(3).normal(0.3, 12.0, n), np.nan)
C10 = Fz.C10.to_numpy(bool); FL = (Fz.pos60.to_numpy() < 0.2); CF10 = C10 & FL
atom = pd.factorize(Fz.atom)[0]; names = pd.factorize(Fz.atom)[1]
ah = (np.searchsorted(bk.qs, bk.atrp[row]) >= 3).astype(np.int64)
cell = pd.factorize(pd.Series(atom).astype(str) + "_" + Fz.d.str[:7] + "_" + pd.Series(ah).astype(str))[0]
dd = pd.factorize(Fz.d, sort=True)[0]; yr = Fz.d.str[:4].astype(int).to_numpy(); sym = Fz.sym.to_numpy()
log("fires", n, "| C10", int(C10.sum()), "CF10", int(CF10.sum()), "| atoms", len(names), "| DRY" if DRY else "")
ARMS = {"H1": (C10, ~C10), "H2": (CF10, ~C10 & FL)}


def xvals(arm, ctl):
    ok = np.isfinite(M); cc = ctl & ok; K = int(cell.max()) + 1
    s = np.bincount(cell[cc], M[cc], K); k = np.bincount(cell[cc], minlength=K); mu = np.where(k >= 2, s / np.maximum(k, 1), np.nan)
    return M - mu[cell]


def weights(x, arm, wmask):
    m = arm & wmask & np.isfinite(x); cnt = np.bincount(atom[m], minlength=len(names)).astype(float)
    w = np.where(m, 1.0 / np.maximum(cnt[atom], 1), 0.0); w[m & (cnt[atom] < MINA)] = 0.0; return w


def wmean(x, w):
    s = w.sum(); return float(np.nansum(np.where(w > 0, x, 0) * w) / s) if s > 0 else float("nan")


def blocks(nd, nb, mb, rng):
    I = np.empty((nb, nd), np.int32)
    for b_ in range(nb):
        i = 0
        while i < nd:
            s_ = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); I[b_, i:i + k] = (s_ + np.arange(k)) % nd; i += k
    return I


def bound(x, w, side, nb=5000):
    m = w > 0; days, di = np.unique(dd[m], return_inverse=True); nd = len(days)
    S = np.bincount(di, x[m] * w[m], nd); N = np.bincount(di, w[m], nd); rng = np.random.default_rng(SEED); out = {"days": int(nd), "tickers": int(len(np.unique(sym[m])))}
    for nm, K in (("block", blocks(nd, nb, 20, rng)), ("day", rng.integers(0, nd, (nb, nd)))):
        bs = side * S[K].sum(1) / N[K].sum(1); out[f"{nm}_bound"] = round(float(side * np.percentile(bs, 100 * ALPHA)), 4)
    return out


R = {"seal": SEAL, "dry": DRY}
for hn, (arm, ctl) in ARMS.items():
    x = xvals(arm, ctl); wM = weights(x, arm, win == "MINE"); wV = weights(x, arm, win == "VERIFY")
    dM = wmean(x, wM); side = 1 if dM >= 0 else -1
    r = {"MINE": round(dM, 4), "n_MINE": int((wM > 0).sum()), "atoms_MINE": int(len(np.unique(atom[wM > 0]))), "side": side,
         "first_test_pass": bool(LOOSE or abs(dM) >= BAR["first_test"])}
    dV = wmean(x, wV); r["n_VERIFY"] = int((wV > 0).sum()); r["atoms_VERIFY"] = int(len(np.unique(atom[wV > 0])))
    wMV = weights(x, arm, win != ""); mv = wMV > 0
    r["days_MV"] = int(len(np.unique(dd[mv]))); r["tickers_MV"] = int(len(np.unique(sym[mv])))
    r["by_year"] = {int(y): round(wmean(x, np.where(yr == y, wMV, 0.0)), 3) for y in range(2004, 2022) if (mv & (yr == y)).any()}
    r["years_with_side"] = int(sum(np.sign(v) == side for v in r["by_year"].values() if np.isfinite(v)))
    if r["first_test_pass"]:
        r["VERIFY"] = round(dV, 4); r.update(bound(x, wV, side))
        # placebo: shuffle arm/control labels within cells (VERIFY rows)
        pool = (arm | ctl) & (win == "VERIFY") & np.isfinite(M); o = np.flatnonzero(pool); rng = np.random.default_rng(SEED + 7); pl = []
        cs = cell[o]; arm_o = arm[o]
        for _ in range(NPL):
            perm = np.lexsort((rng.random(len(o)), cs)); base = np.lexsort((np.arange(len(o)), cs))
            lab = np.zeros(n, bool); lab_o = np.empty(len(o), bool); lab_o[base] = arm_o[perm]; lab[o] = lab_o
            pc = pool & ~lab; xp = xvals(lab, pc); pl.append(side * wmean(xp, weights(xp, lab, win == "VERIFY")))
        pl = np.asarray(pl); r["placebo_side"] = {"mean": round(float(np.nanmean(pl)), 4), "p95": round(float(np.nanpercentile(pl, 95)), 4)}
        enough = r["days_MV"] >= 200 and r["tickers_MV"] >= 100
        if side * dV >= BAR["supported"] and side * r["block_bound"] > 0 and r["years_with_side"] >= 12 and side * dV > r["placebo_side"]["p95"] and enough:
            r["verdict"] = "SUPPORTED (" + ("booster" if side > 0 else "veto") + ")"
        elif side * dV >= BAR["weak"] and side * r["day_bound"] > 0: r["verdict"] = "WEAK (" + ("booster" if side > 0 else "veto") + ")"
        else: r["verdict"] = "NULL"
    else:
        r["verdict"] = "STOP"; r["VERIFY_descriptive_not_a_verdict"] = round(dV, 4)
    # per-atom descriptive
    pa = {}
    for a_ in range(len(names)):
        mm = atom == a_
        row_ = {}
        for w_ in ("MINE", "VERIFY"):
            ma = mm & arm & (win == w_) & np.isfinite(x); row_[w_] = [round(float(x[ma].mean()), 3) if ma.sum() >= 10 else None, int(ma.sum())]
        mc = mm & (win != "") & np.isfinite(M)
        row_["M_arm"] = round(float(M[mc & arm].mean()), 3) if (mc & arm).sum() >= 10 else None
        row_["M_ctl"] = round(float(M[mc & ctl].mean()), 3) if (mc & ctl).sum() >= 10 else None
        row_["share_arm"] = round(float(arm[mm].mean()), 4); pa[str(names[a_])] = row_
    r["per_atom"] = pa
    R[hn] = r; log(hn, {k: r[k] for k in r if k not in ("by_year", "per_atom")})
    json.dump(R, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1)
R["final"] = {"H1": R["H1"]["verdict"], "H2": R["H2"]["verdict"]}
json.dump(R, open(f"{H}/RESULT{SFX}.json", "w"), indent=1); log("done", R["final"])
