"""DIV1_NL_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 -> seeded noise; RA_DRY_LOOSE=1 also opens the first test)
Rows = week-end rows with a weekly Stoch RSI up-cross (features.py). DECISION UNIVERSE = NON-liquid: not a liquid-500 EVAL row and not in the
point-in-time top 500 (close x avg_vol_20d among Book21-liq rows), Book21 ok. Entry next open after the weekly close (Book21).
Arm = div1 (first up-cross with price divergence: 6-week low lower than at the previous cross, K low higher). Control = ctl (up-crosses that
are neither div1 nor the STOCH2 arm2 — the post-hoc cell's control).
Cell = day x ATR half x r60 tercile within the day's arm+ctl rows; >= 2 control rows.
H2 (k = 1, side +): hit10 = high >= 1.10 x entry open before low <= stop (6-week low at the signal) within 130 sessions (a session touching both
     = stop); path must end inside the window; x = hit10 - cell mean of control hit10 (pp).
H1 money (Book21 market excess M, same cell) = DESCRIPTIVE only.
First test: MINE H2 x(arm) < +2.5 pp -> STOP.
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
E = pd.read_parquet(f"{H}/data/rows.parquet"); E = E[E.div1 | E.ctl].reset_index(drop=True)
row = E.row.to_numpy(np.int64); n = len(E); Dd = bk.D.astype(str)
assert (Dd[row] == E.d.to_numpy()).all() and (np.asarray(bk.tk).astype(str)[row] == E.tk.to_numpy()).all(), "rows.parquet no longer aligned with the frame"
win = np.full(n, "", dtype=object)
for name in ("MINE", "VERIFY", "HOLDOUT"): win[bk.in_window(row, *W[name])] = name
M = np.where(bk.ok[row] & (win != ""), M2[row], np.nan)
# hit10 label (outcome): +10 % before the stop within 130 sessions, entry next open; full path inside the window
h, c, lo_, ends = bk.h, bk.c, bk.l, bk.ends_of; o_ = bk.o; stop = E.stop.to_numpy(float)
BO = np.full(n, np.nan); MFE = np.full(n, np.nan)
# review fix 1: bk.ok guards bad prints / seams only on t..t+61 — the H2 path runs to t+130, so require no bad print on r..r+131 (both arms)
_tk = np.asarray(bk.tk); _same = np.r_[False, _tk[1:] == _tk[:-1]]; _pc = np.r_[np.nan, c[:-1]]; _pc[~_same] = np.nan
_lr = np.fmin(_pc, c); _hr = np.fmax(_pc, c)
_bad = _same & ((o_ < 0.5 * _lr) | (o_ > 2 * _hr) | (lo_ < 0.5 * _lr) | (h > 2 * _hr)); _cs = np.r_[0, np.cumsum(_bad)]
_j1 = np.minimum(row + HZ + 2, ends[row]); BAD130 = (_cs[_j1] - _cs[row]) > 0
for i, r_ in enumerate(row):
    w_ = win[i]
    if w_ == "" or not bk.ok[r_] or BAD130[i] or r_ + HZ >= ends[r_] or Dd[r_ + HZ] > W[w_][1]: continue
    e = o_[r_ + 1]; tgt = 1.10 * e; res = 0.0
    for j in range(r_ + 1, r_ + HZ + 1):
        if lo_[j] <= stop[i]: res = 0.0; break
        if h[j] >= tgt: res = 1.0; break
    BO[i] = res; MFE[i] = 100 * (h[r_ + 1:r_ + HZ + 1].max() / e - 1)
if DRY:
    rg = np.random.default_rng(3); M = np.where(np.isfinite(M), rg.normal(0.3, 12.0, n), np.nan); BO = np.where(np.isfinite(BO), rg.random(n) < 0.3, np.nan).astype(float)
_dv = bk.c * bk.B.avg_vol_20d.to_numpy(float); _el = np.flatnonzero(bk.liq & np.isfinite(_dv))
_rk = pd.Series(_dv[_el]).groupby(Dd[_el]).rank(ascending=False, method="first").to_numpy()
L500 = np.zeros(bk.n, bool); L500[_el[_rk <= 500]] = True          # point-in-time top-500 by close x avg_vol_20d among Book21-liq rows
LQ = E.liq.to_numpy(bool) | L500[row]
arm_all = E.div1.to_numpy(); ctl_all = E.ctl.to_numpy(); arm = arm_all & ~LQ; ctl = ctl_all & ~LQ
dd = pd.factorize(E.d, sort=True)[0]; yr = E.d.str[:4].astype(int).to_numpy(); sym = E.sym.to_numpy()
ah = (np.searchsorted(bk.qs, bk.atrp[row]) >= 3).astype(np.int64); band = bk.band[row].astype(np.int64)
OK = bk.ok[row]; pool_ = (arm_all | ctl_all) & OK; rk = pd.Series(np.where(pool_, E.r60.to_numpy(float), np.nan)).groupby([dd, LQ]).rank(pct=True).to_numpy(); r60t = np.where(np.isfinite(rk), np.minimum((rk * 3).astype(int), 2), 3)
cell = ((dd.astype(np.int64) * 2 + ah) * 4 + r60t) * 2 + LQ
log("rows", n, "| ok arm non-liq", int((arm & OK).sum()), "ok ctl non-liq", int((ctl & OK).sum()), "| ok arm liq SEEN", int((arm_all & LQ & OK).sum()), "| bad-print dropped", int((BAD130 & OK).sum()), "| DRY" if DRY else "")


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
mi = eff(BO * 100, arm, ctl, win == "MINE")
ft = {"x_arm_MINE_pp": round(mi[0], 4), "n_arm_MINE": int(mi[2].sum())}
ft["pass"] = bool(LOOSE or mi[0] >= BAR["first_test_pp"])
R["first_test"] = ft; log("first test", ft)
for hn, Y, decides in (("H2", BO * 100, True), ("H1_money_descriptive", M, False)):
    r = {"MINE": round(eff(Y, arm, ctl, win == "MINE")[0], 4)}
    v, xv, mv = eff(Y, arm, ctl, win == "VERIFY")
    if decides and ft["pass"]:
        r["VERIFY"] = round(v, 4); r["n_VERIFY"] = int(mv.sum()); r.update(bound(xv, mv))
        rng = np.random.default_rng(SEED + 3); pl = []
        for _ in range(NPL):
            pa, pc = permute(arm, ctl, rng); pl.append(eff(Y, pa, pc, win == "VERIFY")[0])
        pl = np.asarray(pl); r["placebo"] = {"mean": round(float(pl.mean()), 4), "sd": round(float(pl.std()), 4), "p95": round(float(np.percentile(pl, 95)), 4)}
        if v >= BAR["supported_pp"] and r["block_bound"] > 0 and r["MINE"] > 0 and v > r["placebo"]["p95"]: r["verdict"] = "SUPPORTED"
        elif v >= BAR["weak_pp"] and r["day_bound"] > 0: r["verdict"] = "WEAK"
        else: r["verdict"] = "NULL"
    elif decides:
        r["verdict"] = "STOP"; r["VERIFY_descriptive_not_a_verdict"] = round(v, 4)
    else:
        r["VERIFY"] = round(v, 4); r.update(bound(xv, mv)) if mv.sum() else None
    r["HOLDOUT_descriptive"] = round(eff(Y, arm, ctl, win == "HOLDOUT")[0], 4)
    r["liquid500_SEEN_descriptive"] = {w: round(eff(Y, arm_all & LQ, ctl_all & LQ, win == w)[0], 4) for w in ("MINE", "VERIFY", "HOLDOUT")}
    xa = xvals(Y, ctl); ma = arm & np.isfinite(xa)
    EVER = E.groupby("tk").liq.transform("any").to_numpy(bool)    # review fix 5 (descriptive): chain ever a liquid-500 EVAL row
    r["chain_ever_liq_split_descriptive"] = {w: {"ever": round(eff(Y, arm & EVER, ctl, win == w)[0], 4), "never": round(eff(Y, arm & ~EVER, ctl, win == w)[0], 4)} for w in ("MINE", "VERIFY", "HOLDOUT")}
    r["by_year"] = {int(y): [round(float(xa[ma & (yr == y)].mean()), 3), int((ma & (yr == y)).sum())] for y in np.unique(yr[ma])}
    r["years_pos"] = f"{sum(v_[0] > 0 for v_ in r['by_year'].values())}/{len(r['by_year'])}"
    r["by_band"] = {int(b): round(float(xa[ma & (band == b)].mean()), 3) for b in range(3) if (ma & (band == b)).sum() >= 30}
    r["median_x_MV"] = round(float(np.median(xa[ma & (win != "HOLDOUT")])), 4) if (ma & (win != "HOLDOUT")).any() else None
    r["share_arm_dropped_no_ctl_cell"] = round(float(1 - ma[arm & np.isfinite(Y)].mean()), 4) if (arm & np.isfinite(Y)).any() else None
    R[hn] = r; log(hn, {k: r[k] for k in r if k != "by_year"})
    json.dump(R, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1)
lo_, ends_, atr = bk.l, bk.ends_of, bk.atrp; DESC = {}
for nm, mm in (("div1_nonliq", arm), ("ctl_nonliq", ctl), ("div1_liq_SEEN", arm_all & LQ), ("ctl_liq", ctl_all & LQ)):
    ix = np.flatnonzero(mm & OK & ~BAD130 & (win != "") & (row + HZ < ends_[row])); r_ = row[ix]; out = {"n": int(len(r_))}   # review fix 3: ok & no bad print
    for hh in (5, 20, 60, 130):
        pc = 100 * (c[r_ + hh] / c[r_] - 1)
        if DRY: pc = np.random.default_rng(hh).normal(0.2, 6, len(pc))
        out[f"{hh}d_mean%"] = round(float(pc.mean()), 3); out[f"{hh}d_median%"] = round(float(np.median(pc)), 3); out[f"{hh}d_up%"] = round(float((pc > 0).mean() * 100), 1)
    out["hit10_before_stop_%"] = round(float(np.nanmean(BO[ix]) * 100), 2); out["MFE130_median%"] = None if DRY else round(float(np.nanmedian(MFE[ix])), 2)
    out["atrp_median%"] = round(float(np.median(atr[r_]) * 100), 3)
    out["stop_dist_ATR_median"] = round(float(np.median((c[r_] - stop[ix]) / (c[r_] * atr[r_]))), 3)   # known at the signal (review: H2 depends on it)
    up = c[r_] * (1 + atr[r_]); dn = c[r_] * (1 - atr[r_]); res = np.zeros(len(r_), np.int8); done = np.zeros(len(r_), bool)
    for kk in range(1, 11):
        j = r_ + kk; hu, hd = ~done & (h[j] >= up), ~done & (lo_[j] <= dn); res[hu & ~hd] = 1; res[hd & ~hu] = -1; done |= hu | hd
    if DRY: res = np.zeros_like(res)
    out["10bar_up_first%"] = round(float((res == 1).mean() * 100), 1); out["10bar_down_first%"] = round(float((res == -1).mean() * 100), 1); DESC[nm] = out
R["descriptive_plain"] = DESC
R["final"] = {"H2": {"verdict": R["H2"]["verdict"]},
              "note": "first test " + ("pass" if ft["pass"] else "STOP")}
json.dump(R, open(f"{H}/RESULT{SFX}.json", "w"), indent=1); log("done")
