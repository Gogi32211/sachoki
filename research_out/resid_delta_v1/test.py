"""RESID_DELTA_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 → seeded noise outcomes; RA_DRY_LOOSE=1 also opens the first tests)
Rows = liquid-500 EVAL rows with a residual 1m delta (features.py). Entry next open (Book21). Outcome M = Book21 market excess (%).
H1 (side +): a1 (cr20 first ≥ +2, hidden accumulation) vs c1 (cr20 < +2).
H2 (side −): a2 (near 60-session high & cr20 first ≤ −2, hidden distribution) vs c2 (near high & cr20 > −2).
Cell = day × price band (Book21 band) × r60 tercile within the day's arm+control rows; ≥ 2 control rows. x = M − cell control mean.
Everything below is on the claimed side: xs = side × x.
First test, each hypothesis on its own: MINE xs < +0.19 → STOP.
SUPPORTED = VERIFY xs ≥ 0.19 & MINE xs > 0 & block bound > 0 & VERIFY xs > placebo p95 (200 within-day label shuffles).
WEAK = VERIFY xs ≥ 0.10 & day bound > 0. Else NULL. α = 0.025 (k = 2)."""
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
log("rows", n, "| a1", int(E.a1.sum()), "a2", int(E.a2.sum()), "| DRY" if DRY else "")


def cells(arm_, ctl_):
    pool = arm_ | ctl_; rk = pd.Series(np.where(pool, E.r60.to_numpy(float), np.nan)).groupby(dd).rank(pct=True).to_numpy()
    t = np.where(np.isfinite(rk), np.minimum((rk * 3).astype(int), 2), 3)
    return (dd.astype(np.int64) * 3 + band) * 4 + t


def xvals(Y, ctl_, cell):
    ok = np.isfinite(Y); cc = ctl_ & ok; _, ci = np.unique(cell, return_inverse=True); K = int(ci.max()) + 1
    s = np.bincount(ci[cc], Y[cc], K); k = np.bincount(ci[cc], minlength=K); mu = np.where(k >= 2, s / np.maximum(k, 1), np.nan)
    return Y - mu[ci]


def eff(Y, arm_, ctl_, m_, cell):
    x = xvals(Y, ctl_, cell); m = arm_ & m_ & np.isfinite(x); return (float(x[m].mean()) if m.sum() else float("nan")), x, m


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


def permute(a_, c_, rng):
    pool = a_ | c_; g = np.where(pool, dd, -1); o = np.lexsort((rng.random(n), g)); base = np.lexsort((np.arange(n), g))
    lab = np.empty(n, bool); lab[base] = a_[o]; lab &= pool; return lab, pool & ~lab


R = {"seal": SEAL, "dry": DRY}
for hn, side, A_, C_, cmp_ in (("H1", 1, "a1", "c1", ("raw_a1", "raw_c1", "cand_a1", "cand_c1")), ("H2", -1, "a2", "c2", ("raw_a2", "raw_c2", "cand_a2", "cand_c2"))):
    arm, ctl = E[A_].to_numpy(), E[C_].to_numpy(); cell = cells(arm, ctl); Ys = side * M
    mi = eff(Ys, arm, ctl, win == "MINE", cell)
    r = {"side": side, "MINE": round(mi[0], 4), "n_MINE": int(mi[2].sum())}
    r["first_test_pass"] = bool(LOOSE or mi[0] >= BAR["first_test"])
    if r["first_test_pass"]:
        v, xv, mv = eff(Ys, arm, ctl, win == "VERIFY", cell); r["VERIFY"] = round(v, 4); r["n_VERIFY"] = int(mv.sum()); r.update(bound(xv, mv))
        rng = np.random.default_rng(SEED + 3); pl = []
        for _ in range(NPL):
            pa, pc = permute(arm, ctl, rng); pl.append(eff(Ys, pa, pc, win == "VERIFY", cell)[0])
        pl = np.asarray(pl); r["placebo"] = {"mean": round(float(pl.mean()), 4), "sd": round(float(pl.std()), 4), "p95": round(float(np.percentile(pl, 95)), 4)}
        if v >= BAR["supported"] and r["block_bound"] > 0 and r["MINE"] > 0 and v > r["placebo"]["p95"]: r["verdict"] = "SUPPORTED"
        elif v >= BAR["weak"] and r["day_bound"] > 0: r["verdict"] = "WEAK"
        else: r["verdict"] = "NULL"
    else:
        r["verdict"] = "STOP"; r["VERIFY_descriptive_not_a_verdict"] = round(eff(Ys, arm, ctl, win == "VERIFY", cell)[0], 4)
    r["HOLDOUT_descriptive"] = round(eff(Ys, arm, ctl, win == "HOLDOUT", cell)[0], 4)
    for p in (0, 2):   # comparators: raw 1m delta and our candle delta, same rule
        a_, c_ = E[cmp_[p]].to_numpy(), E[cmp_[p + 1]].to_numpy(); cl = cells(a_, c_)
        r[f"{cmp_[p].split('_')[0]}_descriptive"] = {w: round(eff(Ys, a_, c_, win == w, cl)[0], 4) for w in ("MINE", "VERIFY", "HOLDOUT")} | {"n": int(a_.sum())}
    xa = xvals(Ys, ctl, cell); ma = arm & np.isfinite(xa)
    r["by_year"] = {int(y): [round(float(xa[ma & (yr == y)].mean()), 3), int((ma & (yr == y)).sum())] for y in np.unique(yr[ma])}
    mv_ = ma & (win != "HOLDOUT")
    r["years_claimed_side_MV"] = f"{sum(1 for y in np.unique(yr[mv_]) if xa[mv_ & (yr == y)].mean() > 0)}/{len(np.unique(yr[mv_]))}"
    r["by_band"] = {int(b): [round(float(xa[ma & (band == b)].mean()), 3), int((ma & (band == b)).sum())] for b in range(3) if (ma & (band == b)).sum() >= 30}
    r["median_xs_MV"] = round(float(np.median(xa[mv_])), 4) if mv_.any() else None
    r["share_arm_no_ctl_cell"] = round(float(1 - ma[arm & np.isfinite(Ys)].mean()), 4) if (arm & np.isfinite(Ys)).any() else None
    R[hn] = r; log(hn, {k: r[k] for k in r if k != "by_year"})
    json.dump(R, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1)
# plain descriptives (unsigned), ok rows in a window, path inside the chain
c, h, lo_, ends, atr = bk.c, bk.h, bk.l, bk.ends_of, bk.atrp; DESC = {}
for nm in ("a1", "c1", "a2", "c2"):
    mm = E[nm].to_numpy() & (win != "") & bk.ok[row] & (row + 60 < ends[row])
    ix = np.flatnonzero(mm)
    if nm.startswith("c") and len(ix) > 200000: ix = np.random.default_rng(SEED).choice(ix, 200000, replace=False)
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
