"""INSIDER_OPP_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 → seeded noise; RA_DRY_LOOSE=1 also opens the first tests)
Rows = liquid-500 rows (features.py). Outcome = Book21 market excess M (%), entry next open after the filing day t.
Cell = day x ATR quintile x price band x r60 tercile (within day; 3 = unknown). x = M − mean M of control rows in the cell (>= 3).
H1 (side +): arm = opportunistic officer/director buy filed on t; control = rows with NO officer/director buy filed on t.
H2 (side −): arm = opportunistic sell filed on t; control = rows with NO officer/director sell filed on t.
First test: (a) opportunistic share of all buys (H1) / sells (H2) on liquid rows 2009-21 > 0.85 → STOP; (b) MINE H1 < +0.25 / H2 > −0.25 → STOP.
Bounds: stationary block bootstrap over days (mean 20) + day bootstrap. Placebo: arm permuted within the day among ok rows, 200 draws."""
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
E = pd.read_parquet(f"{H}/data/rows.parquet"); row = E.row.to_numpy(np.int64); n = len(E)
win = np.full(n, "", dtype=object)
for name in ("MINE", "VERIFY", "HOLDOUT"): win[bk.in_window(row, *W[name])] = name
keep = win != ""; E = E[keep].reset_index(drop=True); row = row[keep]; win = win[keep]; n = len(E)
M = np.where(bk.ok[row], M2[row], np.nan)
if DRY: M = np.where(np.isfinite(M), np.random.default_rng(3).normal(0.3, 12.0, n), np.nan)
ok = np.isfinite(M)
aq = np.searchsorted(bk.qs, bk.atrp[row]); band = bk.band[row].astype(np.int64); dd = pd.factorize(E.d, sort=True)[0]
rk = pd.Series(E.r60.to_numpy(float)).groupby(dd).rank(pct=True).to_numpy(); r60t = np.where(np.isfinite(rk), np.minimum((rk * 3).astype(int), 2), 3)
cell = ((dd.astype(np.int64) * 6 + aq) * 3 + band) * 4 + r60t; yr = E.d.str[:4].astype(int).to_numpy(); sym = E.sym.to_numpy()
F = {k: E[k].to_numpy(bool) for k in ("any_buy", "opp_buy", "rout_buy", "any_sell", "opp_sell", "rout_sell")}
log("rows", n, "| ok", int(ok.sum()), {k: int((ok & v).sum()) for k, v in F.items()}, "| DRY" if DRY else "")


def xvals(arm, ctl_flag):
    ctl = ok & ~ctl_flag; _, ci = np.unique(cell, return_inverse=True); K = int(ci.max()) + 1
    s = np.bincount(ci[ctl], M[ctl], K); k = np.bincount(ci[ctl], minlength=K); mu = np.where(k >= 3, s / np.maximum(k, 1), np.nan)
    return M - mu[ci]


def eff(arm, ctl_flag, m_):
    x = xvals(arm, ctl_flag); m = ok & arm & m_ & np.isfinite(x); return (float(x[m].mean()) if m.sum() else float("nan")), x, m


def blocks(nd, nb, mb, rng):
    I = np.empty((nb, nd), np.int32)
    for b_ in range(nb):
        i = 0
        while i < nd:
            s_ = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); I[b_, i:i + k] = (s_ + np.arange(k)) % nd; i += k
    return I


def bound(x, m, side, nb=5000):
    days, di = np.unique(dd[m], return_inverse=True); nd = len(days); S = np.bincount(di, x[m], nd); N = np.bincount(di, minlength=nd).astype(float)
    rng = np.random.default_rng(SEED); out = {"days": int(nd), "tickers": int(len(np.unique(sym[m])))}
    for nm, K in (("block", blocks(nd, nb, 20, rng)), ("day", rng.integers(0, nd, (nb, nd)))):
        bs = S[K].sum(1) / N[K].sum(1); out[f"{nm}_bound"] = round(float(np.percentile(bs, 100 * ALPHA if side > 0 else 100 * (1 - ALPHA))), 4)
    return out


def permute(flag, rng):
    g = np.where(ok, dd, -1); o = np.lexsort((rng.random(n), g)); base = np.lexsort((np.arange(n), g)); out = np.empty(n, bool); out[base] = flag[o]; return out


R = {"seal": SEAL, "dry": DRY}
MV = (win == "MINE") | (win == "VERIFY")
for hn, arm, any_, rout, side in (("H1", F["opp_buy"], F["any_buy"], F["rout_buy"], +1), ("H2", F["opp_sell"], F["any_sell"], F["rout_sell"], -1)):
    share = float((ok & arm & MV).sum() / max(int((ok & any_ & MV).sum()), 1))
    mi, _, mm = eff(arm, any_, win == "MINE")
    r = {"side": side, "opp_share": round(share, 4), "MINE": round(mi, 4), "n_MINE": int(mm.sum())}
    r["first_test_pass"] = bool(LOOSE or (share <= BAR["overlap_max"] and side * mi >= BAR["first_test"]))
    if r["first_test_pass"]:
        v, xv, mv = eff(arm, any_, win == "VERIFY"); r["VERIFY"] = round(v, 4); r["n_VERIFY"] = int(mv.sum()); r.update(bound(xv, mv, side))
        rng = np.random.default_rng(SEED + 3); pl = np.asarray([eff(pa, any_ | pa, win == "VERIFY")[0] for pa in (permute(arm, rng) for _ in range(NPL))])   # placebo arm leaves the control pool
        r["placebo"] = {"mean": round(float(pl.mean()), 4), "sd": round(float(pl.std()), 4), "p95_claimed_side": round(float(np.percentile(pl, 95 if side > 0 else 5)), 4)}
        beyond = (v > r["placebo"]["p95_claimed_side"]) if side > 0 else (v < r["placebo"]["p95_claimed_side"])
        if side * v >= BAR["supported"] and side * r["block_bound"] > 0 and beyond: r["verdict"] = "SUPPORTED"
        elif side * v >= BAR["weak"] and side * r["day_bound"] > 0: r["verdict"] = "WEAK"
        else: r["verdict"] = "NULL"
    else:
        r["verdict"] = "STOP"; r["VERIFY_descriptive_not_a_verdict"] = round(eff(arm, any_, win == "VERIFY")[0], 4)
    r["HOLDOUT_descriptive"] = round(eff(arm, any_, win == "HOLDOUT")[0], 4)
    r["routine_descriptive"] = {w: round(eff(rout, any_, win == w)[0], 4) for w in ("MINE", "VERIFY", "HOLDOUT")}
    r["all_insider_descriptive"] = {w: round(eff(any_, any_, win == w)[0], 4) for w in ("MINE", "VERIFY", "HOLDOUT")}
    xa = xvals(arm, any_); ma = ok & arm & np.isfinite(xa)
    r["by_year"] = {int(y): [round(float(xa[ma & (yr == y)].mean()), 3), int((ma & (yr == y)).sum())] for y in np.unique(yr[ma])}
    r["by_band"] = {int(b): round(float(xa[ma & (band == b)].mean()), 3) for b in range(3) if (ma & (band == b)).sum() >= 30}
    r["median_x_MV"] = round(float(np.median(xa[ma & MV])), 4) if (ma & MV).any() else None
    R[hn] = r; log(hn, {k: r[k] for k in r if k not in ("by_year",)})
    json.dump(R, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1)
c, hi_, lo_, ends, atr = bk.c, bk.h, bk.l, bk.ends_of, bk.atrp; DESC = {}
for nm, mm in (("opp_buy", ok & F["opp_buy"]), ("rout_buy", ok & F["rout_buy"]), ("no_buy", ok & ~F["any_buy"]), ("opp_sell", ok & F["opp_sell"]), ("rout_sell", ok & F["rout_sell"])):
    ix = np.flatnonzero(mm & (row + 60 < ends[row])); r_ = row[ix]
    if nm == "no_buy": r_ = np.random.default_rng(1).choice(r_, min(len(r_), 200000), replace=False)
    out = {"n": int(len(r_))}
    for h in (1, 5, 10, 20, 60):
        pc = 100 * (c[r_ + h] / c[r_] - 1)
        if DRY: pc = np.random.default_rng(h).normal(0.2, 6, len(pc))
        out[f"{h}d_mean%"] = round(float(pc.mean()), 3); out[f"{h}d_up%"] = round(float((pc > 0).mean() * 100), 1)
    up = c[r_] * (1 + atr[r_]); dn = c[r_] * (1 - atr[r_]); res = np.zeros(len(r_), np.int8); done = np.zeros(len(r_), bool)
    for k in range(1, 11):
        j = r_ + k; hu, hd = ~done & (hi_[j] >= up), ~done & (lo_[j] <= dn); res[hu & ~hd] = 1; res[hd & ~hu] = -1; done |= hu | hd
    if DRY: res = np.random.default_rng(7).choice([-1, 0, 1], len(res))
    out["10bar_up_first%"] = round(float((res == 1).mean() * 100), 1); out["10bar_down_first%"] = round(float((res == -1).mean() * 100), 1); DESC[nm] = out
R["descriptive_plain"] = DESC
json.dump(R, open(f"{H}/RESULT{SFX}.json", "w"), indent=1); log("done")
