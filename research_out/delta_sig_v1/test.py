"""DELTA_SIG_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 → seeded noise outcomes; RA_DRY_LOOSE=1 also opens the first tests)
Rows = liquid-500 EVAL rows past a 20-bar chain warm-up (features.py). Entry next open (Book21). Outcome M = Book21 market excess (%).
Arm = the signal fires on t; control = the same universe where it does not. Cell = day × price band × ATR quintile × r60 tercile
(within the day's rows); ≥ 2 control rows; x = M − cell control mean.
H1 = absorb_bull (side +), H2 = spring (side +). First test, each on its own: MINE x < +0.19 → STOP.
SUPPORTED = VERIFY x ≥ 0.19 & MINE > 0 & block bound > 0 & VERIFY > placebo p95 (200). WEAK = VERIFY ≥ 0.10 & day bound > 0. Else NULL. α 0.025.
Descriptive (same machinery, no verdict): the other 6 bull signals (side +) and absorb_bear / upthrust (side −), with α/8 family bounds;
HOLDOUT 2022-26; years; bands; median; plain %; 10-bar ±1 ATR; real 1m delta share and residual z on fire days."""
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
NPL = 3 if LOOSE else SPEC["n_placebo"]

bk = Book21(first="2004-01-02", last="2026-12-31"); M2 = bk.market_excess()
E = pd.read_parquet(f"{H}/data/rows.parquet"); row = E.row.to_numpy(np.int64); n = len(E); Dd = bk.D.astype(str)
assert (Dd[row] == E.d.to_numpy()).all(), "rows.parquet no longer aligned with the frame"
win = np.full(n, "", dtype=object)
for name in ("MINE", "VERIFY", "HOLDOUT"): win[bk.in_window(row, *W[name])] = name
M = np.where(bk.ok[row] & (win != ""), M2[row], np.nan)
if DRY: M = np.where(np.isfinite(M), np.random.default_rng(3).normal(0.0, 12.0, n), np.nan)
dd = pd.factorize(E.d, sort=True)[0]; yr = E.d.str[:4].astype(int).to_numpy(); sym = E.sym.to_numpy(); band = bk.band[row].astype(np.int64)
aq = np.minimum(np.searchsorted(bk.qs, bk.atrp[row]), 4).astype(np.int64)
rk = pd.Series(E.r60.to_numpy(float)).groupby(dd).rank(pct=True).to_numpy(); r60t = np.where(np.isfinite(rk), np.minimum((rk * 3).astype(int), 2), 3)
cell = ((dd.astype(np.int64) * 3 + band) * 5 + aq) * 4 + r60t
_, CI = np.unique(cell, return_inverse=True); K = int(CI.max()) + 1
log("rows", n, "| DRY" if DRY else "")


def xvals(Y, ctl_):
    ok = np.isfinite(Y); cc = ctl_ & ok
    s = np.bincount(CI[cc], Y[cc], K); k = np.bincount(CI[cc], minlength=K); mu = np.where(k >= 2, s / np.maximum(k, 1), np.nan)
    return Y - mu[CI]


def eff(Y, arm_, ctl_, m_):
    x = xvals(Y, ctl_); m = arm_ & m_ & np.isfinite(x); return (float(x[m].mean()) if m.sum() else float("nan")), x, m


def blocks(nd, nb, mb, rng):
    I = np.empty((nb, nd), np.int32)
    for b_ in range(nb):
        i = 0
        while i < nd:
            s_ = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); I[b_, i:i + k] = (s_ + np.arange(k)) % nd; i += k
    return I


def bound(x, m, alpha, nb=5000):
    days, di = np.unique(dd[m], return_inverse=True); nd = len(days); S = np.bincount(di, x[m], nd); N = np.bincount(di, minlength=nd).astype(float)
    rng = np.random.default_rng(SEED); out = {"days": int(nd), "tickers": int(len(np.unique(sym[m])))}
    for nm, KK in (("block", blocks(nd, nb, 20, rng)), ("day", rng.integers(0, nd, (nb, nd)))):
        bs = S[KK].sum(1) / N[KK].sum(1); out[f"{nm}_bound"] = round(float(np.percentile(bs, 100 * alpha)), 4)
    return out


def permute(a_, rng):   # arm labels shuffled within the day over all rows
    o = np.lexsort((rng.random(n), dd)); base = np.lexsort((np.arange(n), dd))
    lab = np.empty(n, bool); lab[base] = a_[o]; return lab


R = {"seal": SEAL, "dry": DRY}
PRIMARY = {"H1": "absorb_bull", "H2": "spring"}
DESC_SIGS = [("strong_bull", 1), ("div_bull", 1), ("cd_bull", 1), ("surge_bull", 1), ("blast_bull", 1), ("vd_div_bull", 1), ("absorb_bear", -1), ("upthrust", -1)]
for hn, sg, side in [("H1", "absorb_bull", 1), ("H2", "spring", 1)] + [(f"D_{s}", s, sd) for s, sd in DESC_SIGS]:
    arm = E[sg].to_numpy(bool); ctl = ~arm; Ys = side * M; primary = hn in PRIMARY
    mi = eff(Ys, arm, ctl, win == "MINE")
    r = {"signal": sg, "side": side, "MINE": round(mi[0], 4), "n_MINE": int(mi[2].sum())}
    v, xv, mv = eff(Ys, arm, ctl, win == "VERIFY")
    if primary:
        r["first_test_pass"] = bool(LOOSE or mi[0] >= BAR["first_test"])
        if r["first_test_pass"]:
            r["VERIFY"] = round(v, 4); r["n_VERIFY"] = int(mv.sum()); r.update(bound(xv, mv, ALPHA))
            rng = np.random.default_rng(SEED + 3); pl = np.asarray([eff(Ys, (pa := permute(arm, rng)), ~pa, win == "VERIFY")[0] for _ in range(NPL)])
            r["placebo"] = {"mean": round(float(pl.mean()), 4), "sd": round(float(pl.std()), 4), "p95": round(float(np.percentile(pl, 95)), 4)}
            if v >= BAR["supported"] and r["block_bound"] > 0 and r["MINE"] > 0 and v > r["placebo"]["p95"]: r["verdict"] = "SUPPORTED"
            elif v >= BAR["weak"] and r["day_bound"] > 0: r["verdict"] = "WEAK"
            else: r["verdict"] = "NULL"
        else:
            r["verdict"] = "STOP"; r["VERIFY_descriptive_not_a_verdict"] = round(v, 4)
    else:
        r["VERIFY_descriptive"] = round(v, 4); r["n_VERIFY"] = int(mv.sum()); r.update({f"fam8_{k}": w for k, w in bound(xv, mv, ALPHA / 4).items()})
    r["HOLDOUT_descriptive"] = round(eff(Ys, arm, ctl, win == "HOLDOUT")[0], 4)
    xa = xvals(Ys, ctl); ma = arm & np.isfinite(xa); mvh = ma & (win != "HOLDOUT")
    r["by_year"] = {int(y): [round(float(xa[ma & (yr == y)].mean()), 3), int((ma & (yr == y)).sum())] for y in np.unique(yr[ma])}
    r["years_claimed_side_MV"] = f"{sum(1 for y in np.unique(yr[mvh]) if xa[mvh & (yr == y)].mean() > 0)}/{len(np.unique(yr[mvh]))}"
    r["by_band_MV"] = {int(b): [round(float(xa[mvh & (band == b)].mean()), 3), int((mvh & (band == b)).sum())] for b in range(3) if (mvh & (band == b)).sum() >= 30}
    r["median_xs_MV"] = round(float(np.median(xa[mvh])), 4) if mvh.any() else None
    r["arm_rows_without_cell"] = {w: int((arm & (win == w) & np.isfinite(Ys) & ~np.isfinite(xa)).sum()) for w in ("MINE", "VERIFY", "HOLDOUT")}
    fz = arm & np.isfinite(E.dpct.to_numpy())
    r["real_1m_delta_on_fire"] = {"dpct_mean_fire": round(float(E.dpct[fz].mean()), 4), "dpct_mean_all": round(float(E.dpct.mean()), 4),
                                  "resid_z_mean_fire": round(float(E.resid_z[arm].mean()), 4), "share_dpct_pos_fire%": round(float((E.dpct[fz] > 0).mean() * 100), 1)}
    R[hn] = r; log(hn, {k: r[k] for k in r if k not in ("by_year",)})
    json.dump(R, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1)
c, h, lo_, ends, atr = bk.c, bk.h, bk.l, bk.ends_of, bk.atrp; DESC = {}
for nm in ("absorb_bull", "spring", "not_absorb_bull", "not_spring"):
    mm = (E[nm].to_numpy(bool) if not nm.startswith("not_") else ~E[nm[4:]].to_numpy(bool)) & (win != "") & bk.ok[row] & (row + 60 < ends[row])
    ix = np.flatnonzero(mm)
    if len(ix) > 200000: ix = np.random.default_rng(SEED).choice(ix, 200000, replace=False)
    r_ = row[ix]; out = {"n": int(mm.sum())}
    for hh in (5, 20, 60):
        pc = 100 * (c[r_ + hh] / c[r_] - 1)
        if DRY: pc = np.random.default_rng(hh).normal(0.2, 6, len(pc))
        out[f"{hh}d_mean%"] = round(float(pc.mean()), 3); out[f"{hh}d_median%"] = round(float(np.median(pc)), 3); out[f"{hh}d_up%"] = round(float((pc > 0).mean() * 100), 1)
    up = c[r_] * (1 + atr[r_]); dn = c[r_] * (1 - atr[r_]); res = np.zeros(len(r_), np.int8); done = np.zeros(len(r_), bool)
    for kk in range(1, 11):
        j = r_ + kk; hu, hd = ~done & (h[j] >= up), ~done & (lo_[j] <= dn); res[hu & ~hd] = 1; res[hd & ~hu] = -1; done |= hu | hd
    if DRY: res = np.zeros_like(res)
    out["10bar_up_first%"] = round(float((res == 1).mean() * 100), 1); out["10bar_down_first%"] = round(float((res == -1).mean() * 100), 1)
    out["M_mean"] = round(float(np.nanmean(M[ix])), 3); DESC[nm] = out
R["descriptive_plain"] = DESC
R["final"] = {"H1": R["H1"]["verdict"], "H2": R["H2"]["verdict"]}
json.dump(R, open(f"{H}/RESULT{SFX}.json", "w"), indent=1); log("done", R["final"])
