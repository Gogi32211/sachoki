"""OSC3_W_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 → seeded noise; RA_DRY_LOOSE=1 also opens the first test)
Rows = liquid-500 week-end rows with valid oscillators (features.py). Entry next open after the weekly close (Book21).
Arm = arm3 (after an oscillator extreme, all three families A/B/C turn up within 3 weeks — onset week).
Control = ctl1 (after an extreme, a turn-up this week but only ONE family in the 3-week window). Same Friday, same cell.
Cell = day x ATR half (Book21 ATR quintile 0-1-2 vs 3-4) x r60 tercile within the day's arm3+on2+ctl1 rows (same cutpoints for every arm); >= 2 control rows.
H1 (side +): x = M − cell mean of control M (Book21 market excess, %).
H2 (side +): breakout = max high of the next 130 sessions > max high of the prior 252 sessions (chain); x = bo − cell mean of control bo (pp).
First test (gates both): MINE H1 x(arm3) < +0.25 → STOP; or not 0 < x(on2) < x(arm3) in MINE → STOP (no 1 → 2 → 3 ladder).
Bounds: stationary block bootstrap over days (mean 20) + day bootstrap. Placebo: arm/control labels permuted within the day, 200 draws."""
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
NPL = 5 if LOOSE else SPEC["n_placebo"]; HZ = 130

bk = Book21(first="2004-01-02", last="2026-12-31"); M2 = bk.market_excess()
E = pd.read_parquet(f"{H}/data/rows.parquet"); E = E[E.arm3 | E.on2 | E.ctl1].reset_index(drop=True)
row = E.row.to_numpy(np.int64); n = len(E); Dd = bk.D.astype(str)
assert (Dd[row] == E.d.to_numpy()).all() and (np.asarray(bk.tk).astype(str)[row] == E.tk.to_numpy()).all(), "rows.parquet no longer aligned with the frame"
win = np.full(n, "", dtype=object)
for name in ("MINE", "VERIFY", "HOLDOUT"): win[bk.in_window(row, *W[name])] = name
M = np.where(bk.ok[row] & (win != ""), M2[row], np.nan)
# breakout label (outcome) — needs a full 130-session path inside the window and 252 sessions of history in the chain
h, c, ends = bk.h, bk.c, bk.ends_of; tkk = np.asarray(bk.tk)
st_of = pd.Series(np.arange(bk.n)).groupby(tkk, sort=False).transform("min").to_numpy()
BO = np.full(n, np.nan); MFE = np.full(n, np.nan)
for i, r_ in enumerate(row):
    w_ = win[i]
    if w_ == "" or not bk.ok[r_] or r_ + HZ >= ends[r_] or r_ - 251 < st_of[r_] or Dd[r_ + HZ] > W[w_][1]: continue
    fut = h[r_ + 1:r_ + HZ + 1].max(); BO[i] = float(fut > h[r_ - 251:r_ + 1].max()); MFE[i] = 100 * (fut / c[r_] - 1)
if DRY:
    rg = np.random.default_rng(3); M = np.where(np.isfinite(M), rg.normal(0.3, 12.0, n), np.nan); BO = np.where(np.isfinite(BO), rg.random(n) < 0.3, np.nan).astype(float)
arm = E.arm3.to_numpy(); on2 = E.on2.to_numpy(); ctl = E.ctl1.to_numpy()
dd = pd.factorize(E.d, sort=True)[0]; yr = E.d.str[:4].astype(int).to_numpy(); sym = E.sym.to_numpy()
ah = (np.searchsorted(bk.qs, bk.atrp[row]) >= 3).astype(np.int64); band = bk.band[row].astype(np.int64)
pool_ = arm | on2 | ctl; rk = pd.Series(np.where(pool_, E.r60.to_numpy(float), np.nan)).groupby(dd).rank(pct=True).to_numpy(); r60t = np.where(np.isfinite(rk), np.minimum((rk * 3).astype(int), 2), 3)
cell = (dd.astype(np.int64) * 2 + ah) * 4 + r60t
log("rows", n, "| arm3", int(arm.sum()), "on2", int(on2.sum()), "ctl1", int(ctl.sum()), "| DRY" if DRY else "")


def xvals(Y, ctl_):
    ok = np.isfinite(Y); cc = ctl_ & ok; _, ci = np.unique(cell, return_inverse=True); K = int(ci.max()) + 1
    s = np.bincount(ci[cc], Y[cc], K); k = np.bincount(ci[cc], minlength=K); mu = np.where(k >= 2, s / np.maximum(k, 1), np.nan)
    return Y - mu[ci]


def eff(Y, arm_, ctl_, m_):
    x = xvals(Y, ctl_); m = arm_ & m_ & np.isfinite(x); return (float(x[m].mean()) if m.sum() else float("nan")), x, m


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
    for nm, K in (("block", blocks(nd, nb, 20, rng)), ("day", rng.integers(0, nd, (nb, nd)))):
        bs = S[K].sum(1) / N[K].sum(1); out[f"{nm}_bound"] = round(float(np.percentile(bs, 100 * ALPHA)), 4)
    return out


def permute(a_, c_, rng):   # shuffle arm/control labels within the day among arm ∪ control rows
    pool = a_ | c_; g = np.where(pool, dd, -1); o = np.lexsort((rng.random(n), g)); base = np.lexsort((np.arange(n), g))
    lab = np.empty(n, bool); lab[base] = a_[o]; lab &= pool; return lab, pool & ~lab


R = {"seal": SEAL, "dry": DRY}
mi1 = eff(M, arm, ctl, win == "MINE"); mi2 = eff(M, on2, ctl, win == "MINE")
ft = {"x_arm3_MINE": round(mi1[0], 4), "n_arm3_MINE": int(mi1[2].sum()), "x_on2_MINE": round(mi2[0], 4), "n_on2_MINE": int(mi2[2].sum())}
ft["pass"] = bool(LOOSE or (mi1[0] >= BAR["first_test"] and 0 < mi2[0] < mi1[0]))
R["first_test"] = ft; log("first test", ft)
for hn, Y, sup, wk in (("H1", M, BAR["supported"], BAR["weak"]), ("H2", BO * 100, BAR["supported_bo_pp"], BAR["weak_bo_pp"])):
    r = {"MINE": round(eff(Y, arm, ctl, win == "MINE")[0], 4)}
    if ft["pass"]:
        v, xv, mv = eff(Y, arm, ctl, win == "VERIFY"); r["VERIFY"] = round(v, 4); r["n_VERIFY"] = int(mv.sum()); r.update(bound(xv, mv))
        rng = np.random.default_rng(SEED + 3); pl = []
        for _ in range(NPL):
            pa, pc = permute(arm, ctl, rng); pl.append(eff(Y, pa, pc, win == "VERIFY")[0])
        pl = np.asarray(pl); r["placebo"] = {"mean": round(float(pl.mean()), 4), "sd": round(float(pl.std()), 4), "p95": round(float(np.percentile(pl, 95)), 4)}
        if v >= sup and r["block_bound"] > 0 and r["MINE"] > 0 and v > r["placebo"]["p95"]: r["verdict"] = "SUPPORTED"
        elif v >= wk and r["day_bound"] > 0: r["verdict"] = "WEAK"
        else: r["verdict"] = "NULL"
    else:
        r["verdict"] = "STOP"; r["VERIFY_descriptive_not_a_verdict"] = round(eff(Y, arm, ctl, win == "VERIFY")[0], 4)
    r["HOLDOUT_descriptive"] = round(eff(Y, arm, ctl, win == "HOLDOUT")[0], 4)
    r["on2_vs_ctl1_descriptive"] = {w: round(eff(Y, on2, ctl, win == w)[0], 4) for w in ("MINE", "VERIFY", "HOLDOUT")}
    xa = xvals(Y, ctl); ma = arm & np.isfinite(xa)
    r["by_year"] = {int(y): [round(float(xa[ma & (yr == y)].mean()), 3), int((ma & (yr == y)).sum())] for y in np.unique(yr[ma])}
    r["by_band"] = {int(b): round(float(xa[ma & (band == b)].mean()), 3) for b in range(3) if (ma & (band == b)).sum() >= 30}
    r["median_x_MV"] = round(float(np.median(xa[ma & (win != "HOLDOUT")])), 4) if (ma & (win != "HOLDOUT")).any() else None
    r["share_arm_dropped_no_ctl_cell"] = round(float(1 - ma[arm & np.isfinite(Y)].mean()), 4) if (arm & np.isfinite(Y)).any() else None
    R[hn] = r; log(hn, {k: r[k] for k in r if k != "by_year"})
    json.dump(R, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1)
# descriptive: which family pair at the 2-family onset, and which single family in the control
FA, FB, FC = E.famA.to_numpy(), E.famB.to_numpy(), E.famC.to_numpy(); MV = win != "HOLDOUT"
R["family_descriptive_MINE_VERIFY"] = {nm: round(eff(M, a_, ctl, MV)[0], 4) for nm, a_ in
                                       (("2fam_AB", on2 & FA & FB), ("2fam_AC", on2 & FA & FC), ("2fam_BC", on2 & FB & FC))}
R["control_by_family_raw_M_MINE_VERIFY"] = {nm: round(float(np.nanmean(M[ctl & f_ & MV])), 4) for nm, f_ in (("A", FA), ("B", FB), ("C", FC))}
lo_, ends_, atr = bk.l, bk.ends_of, bk.atrp; DESC = {}
for nm, mm in (("arm3", arm), ("on2", on2), ("ctl1", ctl)):
    ix = np.flatnonzero(mm & (win != "") & (row + HZ < ends_[row])); r_ = row[ix]; out = {"n": int(len(r_))}
    for hh in (5, 20, 60, 130):
        pc = 100 * (c[r_ + hh] / c[r_] - 1)
        if DRY: pc = np.random.default_rng(hh).normal(0.2, 6, len(pc))
        out[f"{hh}d_mean%"] = round(float(pc.mean()), 3); out[f"{hh}d_median%"] = round(float(np.median(pc)), 3); out[f"{hh}d_up%"] = round(float((pc > 0).mean() * 100), 1)
    out["breakout130_%"] = round(float(np.nanmean(BO[ix]) * 100), 2); out["MFE130_median%"] = round(float(np.nanmedian(MFE[ix])), 2)
    up = c[r_] * (1 + atr[r_]); dn = c[r_] * (1 - atr[r_]); res = np.zeros(len(r_), np.int8); done = np.zeros(len(r_), bool)
    for kk in range(1, 11):
        j = r_ + kk; hu, hd = ~done & (h[j] >= up), ~done & (lo_[j] <= dn); res[hu & ~hd] = 1; res[hd & ~hu] = -1; done |= hu | hd
    out["10bar_up_first%"] = round(float((res == 1).mean() * 100), 1); out["10bar_down_first%"] = round(float((res == -1).mean() * 100), 1); DESC[nm] = out
R["descriptive_plain"] = DESC
R["final"] = {"H1": {"verdict": R["H1"]["verdict"]}, "H2": {"verdict": R["H2"]["verdict"]},
              "note": "first test " + ("pass" if ft["pass"] else "STOP")}
json.dump(R, open(f"{H}/RESULT{SFX}.json", "w"), indent=1); log("done")
