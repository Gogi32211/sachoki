"""COIL_UP_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 → seeded noise outcomes; RA_DRY_LOOSE=1 also opens the first test)
Events = data/events.parquet (features.py), stamped on the first close above the box top u; Book21 enters u+1 open (Book exit 60 bars).
DECISION UNIVERSE = events whose bar is NOT a liquid-500 EVAL row AND not in the point-in-time top 500 (close × avg_vol_20d among Book21-liq rows) (liquid-500 'up' numbers were already seen in COIL_SPRING_V1).
H1 (side +): x = M (Book21 market excess) of arm events. Placebo: per arm event day, the same number of random NON-liquid eligible FLOOR rows
     (pos60 < 0.2) of that day; 200 draws.
H2 (side +): x = M(arm) − mean M(ctl) in cell = calendar month × ATR half (≥ 2 ctl). ctl = first-exit-UP after a NOT-compressed floor start.
     Placebo: arm/ctl labels permuted within cell, 200.
First test (gates both): MINE mean M(arm, non-liquid) < +0.25 → STOP.
SUPPORTED = VERIFY ≥ 0.19 & MINE > 0 & block bound (VERIFY) > 0 & VERIFY > placebo p95 & ≥ 200 days & ≥ 100 tickers (MINE ∪ VERIFY).
WEAK = VERIFY ≥ 0.10 & day bound > 0. Else NULL. Liquid-500 and HOLDOUT: descriptive."""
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
NPL = 5 if LOOSE else SPEC["n_placebo"]

bk = Book21(first="2004-01-02", last="2026-12-31"); M2 = bk.market_excess()
E = pd.read_parquet(f"{H}/data/events.parquet").reset_index(drop=True)
row = E.row.to_numpy(np.int64); n = len(E); Dd = bk.D.astype(str); tkk = np.asarray(bk.tk).astype(str)
assert (Dd[row] == E.d.to_numpy()).all() and (tkk[row] == E.tk.to_numpy()).all(), "events no longer aligned with the frame"
assert not E.duplicated("row").any()
win = np.full(n, "", dtype=object)
for name in ("MINE", "VERIFY", "HOLDOUT"): win[bk.in_window(row, *W[name])] = name
M = np.where(bk.ok[row] & (win != ""), M2[row], np.nan)
if DRY: M = np.where(np.isfinite(M), np.random.default_rng(3).normal(0.3, 12.0, n), np.nan)
_dv = bk.c * bk.B.avg_vol_20d.to_numpy(float); _el = np.flatnonzero(bk.liq & np.isfinite(_dv))
_rk = pd.Series(_dv[_el]).groupby(Dd[_el]).rank(ascending=False, method="first").to_numpy()
L500 = np.zeros(bk.n, bool); L500[_el[_rk <= 500]] = True          # point-in-time top-500 by close × avg_vol_20d among Book21-liq rows
LQ = E.liq.to_numpy(bool) | L500[row]; arm_all = E.arm.to_numpy(); ctl_all = E.ctl.to_numpy(); arm = arm_all & ~LQ; ctl = ctl_all & ~LQ
dd = pd.factorize(E.d, sort=True)[0]; yr = E.d.str[:4].astype(int).to_numpy(); sym = E.sym.to_numpy()
ah = (np.searchsorted(bk.qs, bk.atrp[row]) >= 3).astype(np.int64); band = bk.band[row].astype(np.int64)
cell = pd.factorize(pd.Series(E.d.str[:7]) + "_" + pd.Series(ah).astype(str))[0]
log("events", n, "| arm non-liq", int(arm.sum()), "ctl non-liq", int(ctl.sum()), "| arm liq", int((arm_all & LQ).sum()), "| DRY" if DRY else "")

# floor pool for the H1 placebo: NON-liquid eligible rows with pos60 < 0.2
LQm = np.zeros(bk.n, bool); LQm[pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row"]).row.to_numpy()] = True
LIQ = np.flatnonzero(bk.ok & ~LQm & ~L500)
lo60 = pd.Series(bk.l).groupby(tkk, sort=False).transform(lambda s: s.rolling(60).min()).to_numpy()
hi60 = pd.Series(bk.h).groupby(tkk, sort=False).transform(lambda s: s.rolling(60).max()).to_numpy()
pos = (bk.c - lo60) / (hi60 - lo60)
PL = LIQ[(pos[LIQ] < 0.2) & bk.ok[LIQ] & np.isfinite(M2[LIQ])]
PLM = M2[PL]
if DRY: PLM = np.random.default_rng(4).normal(0.0, 12.0, len(PL))
pl_day = pd.Series(np.arange(len(PL))).groupby(Dd[PL]).apply(np.asarray).to_dict()
log("floor placebo pool", len(PL))


def blocks(nd, nb, mb, rng):
    I = np.empty((nb, nd), np.int32)
    for b_ in range(nb):
        i = 0
        while i < nd:
            s_ = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); I[b_, i:i + k] = (s_ + np.arange(k)) % nd; i += k
    return I


def bound(x, m, nb=5000):
    days, di = np.unique(dd[m], return_inverse=True); nd = len(days); S = np.bincount(di, x[m], nd); N = np.bincount(di, minlength=nd).astype(float)
    rng = np.random.default_rng(SEED); out = {"days": int(nd), "tickers": int(len(np.unique(sym[m])))}
    if nd < 5: return out
    for nm, K in (("block", blocks(nd, nb, 20, rng)), ("day", rng.integers(0, nd, (nb, nd)))):
        bs = S[K].sum(1) / N[K].sum(1); out[f"{nm}_bound"] = round(float(np.percentile(bs, 100 * ALPHA)), 4)
    return out


def x_h2(arm_, ctl_):
    ok = np.isfinite(M); cc = ctl_ & ok; K = int(cell.max()) + 1
    s = np.bincount(cell[cc], M[cc], K); k = np.bincount(cell[cc], minlength=K); mu = np.where(k >= 2, s / np.maximum(k, 1), np.nan)
    return M - mu[cell]


def mean(x, m): m = m & np.isfinite(x); return (float(x[m].mean()) if m.sum() else float("nan")), m


R = {"seal": SEAL, "dry": DRY}
mi, mm = mean(M, arm & (win == "MINE"))
ft = {"M_arm_MINE": round(mi, 4), "n_arm_MINE": int(mm.sum()), "pass": bool(LOOSE or mi >= BAR["first_test"])}
R["first_test"] = ft; log("first test", ft)
MV = (win == "MINE") | (win == "VERIFY")
for hn in ("H1", "H2"):
    X = M if hn == "H1" else x_h2(arm, ctl)
    r = {"MINE": round(mean(X, arm & (win == "MINE"))[0], 4), "n_MINE": int(mean(X, arm & (win == "MINE"))[1].sum())}
    v, mv = mean(X, arm & (win == "VERIFY")); r["n_VERIFY"] = int(mv.sum())
    if hn == "H2": r["share_arm_no_ctl_cell_MV"] = round(float(1 - mean(X, arm & MV)[1].sum() / max(1, (arm & MV & np.isfinite(M)).sum())), 4)
    pool = mean(X, arm & MV)[1]; r["days_MV"] = int(len(np.unique(dd[pool]))); r["tickers_MV"] = int(len(np.unique(sym[pool])))
    if ft["pass"]:
        r["VERIFY"] = round(v, 4); r.update(bound(X, mv)); rng = np.random.default_rng(SEED + (1 if hn == "H1" else 2)); pl = []
        vi = np.flatnonzero(mv)
        for _ in range(NPL):
            if hn == "H1":
                vals = []
                for i in vi:
                    c_ = pl_day.get(E.d.iat[i])
                    if c_ is not None and len(c_): vals.append(PLM[c_[rng.integers(len(c_))]])
                pl.append(float(np.mean(vals)) if vals else np.nan)
            else:
                pool_ = (arm | ctl) & np.isfinite(M); o = np.flatnonzero(pool_); lab = np.zeros(n, bool)
                for cc_ in np.unique(cell[o]):
                    ii = o[cell[o] == cc_]; lab[rng.permutation(ii)[:int(arm[ii].sum())]] = True
                pa, pc = lab, pool_ & ~lab; pl.append(mean(x_h2(pa, pc), pa & (win == "VERIFY"))[0])
        pl = np.asarray(pl, float); r["placebo"] = {"mean": round(float(np.nanmean(pl)), 4), "sd": round(float(np.nanstd(pl)), 4), "p95": round(float(np.nanpercentile(pl, 95)), 4)}
        enough = r["days_MV"] >= 200 and r["tickers_MV"] >= 100
        if v >= BAR["supported"] and r.get("block_bound", -1) > 0 and r["MINE"] > 0 and v > r["placebo"]["p95"] and enough: r["verdict"] = "SUPPORTED"
        elif v >= BAR["weak"] and r.get("day_bound", -1) > 0: r["verdict"] = "WEAK"
        else: r["verdict"] = "NULL"
    else:
        r["verdict"] = "STOP"; r["VERIFY_descriptive_not_a_verdict"] = round(v, 4)
    r["HOLDOUT_descriptive"] = round(mean(X, arm & (win == "HOLDOUT"))[0], 4)
    ma = arm & np.isfinite(X)
    r["by_year"] = {int(y): [round(float(X[ma & (yr == y)].mean()), 3), int((ma & (yr == y)).sum())] for y in np.unique(yr[ma])}
    r["by_band"] = {int(b): [round(float(X[ma & (band == b)].mean()), 3), int((ma & (band == b)).sum())] for b in range(3) if (ma & (band == b)).sum() >= 20}
    r["median_x_MV"] = round(float(np.median(X[ma & MV])), 4) if (ma & MV).any() else None
    R[hn] = r; log(hn, {k: r[k] for k in r if k != "by_year"})
    json.dump(R, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1)

# ---- descriptive (no verdict)
c, h, lo_, ends_, atr = bk.c, bk.h, bk.l, bk.ends_of, bk.atrp
DESC = {}
groups = (("arm_nonliq", arm), ("ctl_nonliq", ctl), ("arm_liq_SEEN", arm_all & LQ), ("ctl_liq", ctl_all & LQ))
for nm, gm in groups:
    out = {}
    for w_ in ("MINE", "VERIFY", "HOLDOUT"):
        mm_ = gm & (win == w_) & np.isfinite(M); out[f"M_{w_}"] = [round(float(M[mm_].mean()), 3) if mm_.any() else None, int(mm_.sum())]
    ix = np.flatnonzero(gm & (win != "") & (row + 61 < ends_[row])); r_ = row[ix]; e_ = r_ + 1     # entry next open
    out["n_plain"] = int(len(r_))
    if len(r_):
        o_ = bk.o[e_]
        for hh in (5, 10, 20, 40, 60):
            pc = 100 * (c[r_ + hh] / o_ - 1)
            if DRY: pc = np.random.default_rng(hh).normal(0.2, 6, len(pc))
            out[f"{hh}d_mean%"] = round(float(pc.mean()), 3); out[f"{hh}d_median%"] = round(float(np.median(pc)), 3); out[f"{hh}d_up%"] = round(float((pc > 0).mean() * 100), 1)
        mfe = np.array([100 * (h[a:a + 40].max() / o_[k] - 1) for k, a in enumerate(e_)]); mae = np.array([100 * (lo_[a:a + 40].min() / o_[k] - 1) for k, a in enumerate(e_)])
        if DRY: mfe = np.abs(np.random.default_rng(7).normal(10, 5, len(mfe))); mae = -np.abs(np.random.default_rng(8).normal(8, 5, len(mae)))
        out["MFE40_median%"] = round(float(np.median(mfe)), 2); out["MAE40_median%"] = round(float(np.median(mae)), 2)
        upl = c[r_] * (1 + atr[r_]); dnl = c[r_] * (1 - atr[r_]); res = np.zeros(len(r_), np.int8); done = np.zeros(len(r_), bool)
        for kk in range(1, 11):
            j = r_ + kk; hu, hd = ~done & (h[j] >= upl), ~done & (lo_[j] <= dnl); res[hu & ~hd] = 1; res[hd & ~hu] = -1; done |= hu | hd
        out["10bar_up_first%"] = round(float((res == 1).mean() * 100), 1); out["10bar_down_first%"] = round(float((res == -1).mean() * 100), 1)
    DESC[nm] = out
R["descriptive"] = DESC
R["final"] = {"H1": R["H1"]["verdict"], "H2": R["H2"]["verdict"], "note": "first test " + ("pass" if ft["pass"] else "STOP")}
json.dump(R, open(f"{H}/RESULT{SFX}.json", "w"), indent=1); log("done", R["final"])
