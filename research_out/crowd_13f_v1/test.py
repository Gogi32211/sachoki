"""CROWD_13F_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 → seeded noise; RA_DRY_LOOSE=1 also opens the first tests)
Events = liquid-500 rows on the day each quarter's 13F becomes public (features.py). Outcome = Book21 market excess M (entry next open, Book exit), %.
Cell = event day x ATR quintile x price band. x = M − mean M of the CONTROL events in the cell (>= 3).
H1 (side −): control = measured events with >= 8 prior quarters and no H1. Effect = mean x of H1 events.
H2 (side +): among events with dsf known, TOP = top quintile of dsf within the event day; control = the rest. Effect = mean x of TOP.
Bounds: bootstrap over event DAYS (quarters; stationary blocks, mean 2 quarters). Placebo: flag permuted within the event day, 200 draws."""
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

bk = Book21(first="2004-01-02", last="2026-12-31"); M2 = bk.market_excess(); D = bk.D.astype(str)
E = pd.read_parquet(f"{H}/data/events.parquet"); row = E.row.to_numpy(np.int64); n = len(E)
assert (D[row] == E.d.to_numpy()).all() and (bk.B.sym.to_numpy()[row].astype(str) == E.sym.to_numpy()).all()
M = np.where(bk.ok[row], M2[row], np.nan)
if DRY: M = np.where(np.isfinite(M), np.random.default_rng(3).normal(0.3, 12.0, n), np.nan)
aq = np.searchsorted(bk.qs, bk.atrp[row]); band = bk.band[row].astype(np.int64); dd = pd.factorize(E.d, sort=True)[0]; ND = int(dd.max()) + 1
cell = (dd * 6 + aq) * 3 + band; yr = E.d.str[:4].astype(int).to_numpy()
win = np.full(n, "", dtype=object)
for name in ("MINE", "VERIFY", "HOLDOUT"): win[bk.in_window(row, *W[name])] = name
ok = (win != "") & np.isfinite(M)
h1 = E.H1.to_numpy(bool); can1 = E.run.to_numpy() >= 8          # review fix 4: H1 pool = names where H1 could fire (>= 8 prior quarters)
dsf = E.dsf.to_numpy(float); has = np.isfinite(dsf)
cut = pd.Series(dsf).where(has).groupby(dd).transform(lambda s: s.quantile(0.8)).to_numpy(); top = has & (dsf >= cut)
log("events", n, "| ok", int(ok.sum()), "| H1", int((ok & h1).sum()), "| TOP", int((ok & top).sum()), "| by window", {w: int((ok & (win == w)).sum()) for w in ("MINE", "VERIFY", "HOLDOUT")}, "| DRY" if DRY else "")


def xvals(arm, pool):
    """x = M − mean M of control rows (pool & ~arm) in the cell (>= 3)."""
    ctl = ok & pool & ~arm; _, ci = np.unique(cell, return_inverse=True); K = int(ci.max()) + 1
    s = np.bincount(ci[ctl], M[ctl], K); k = np.bincount(ci[ctl], minlength=K); mu = np.where(k >= 3, s / np.maximum(k, 1), np.nan)
    return M - mu[ci]


def effect(arm, pool, wn):
    x = xvals(arm, pool); m = ok & pool & arm & (win == wn) & np.isfinite(x)
    return (float(x[m].mean()) if m.sum() else float("nan")), x, m


def blocks(nd, nb, mb, rng):
    I = np.empty((nb, nd), np.int32)
    for b_ in range(nb):
        i = 0
        while i < nd:
            s_ = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); I[b_, i:i + k] = (s_ + np.arange(k)) % nd; i += k
    return I


def bound(x, m, side, nb=5000):
    days, di = np.unique(dd[m], return_inverse=True); nd = len(days); S = np.bincount(di, x[m], nd); N = np.bincount(di, minlength=nd).astype(float)
    rng = np.random.default_rng(SEED); out = {"event_days": int(nd)}
    for nm, K in (("block", blocks(nd, nb, 2, rng)), ("day", rng.integers(0, nd, (nb, nd)))):
        bs = S[K].sum(1) / N[K].sum(1); out[f"{nm}_bound"] = round(float(np.percentile(bs, 100 * ALPHA if side > 0 else 100 * (1 - ALPHA))), 4)
    return out


def permute(flag, pool, rng):
    g = np.where(ok & pool, dd, -1); o = np.lexsort((rng.random(n), g)); base = np.lexsort((np.arange(n), g)); out = np.empty(n, bool); out[base] = flag[o]; return out & pool


RES = {"seal": SEAL, "dry": DRY}
for hn, arm, pool, side in (("H1", h1, can1, -1), ("H2", top, has, +1)):
    mi, x, _ = effect(arm, pool, "MINE"); r = {"side": side, "MINE": round(mi, 4), "n_MINE": int((ok & pool & arm & (win == "MINE")).sum())}
    r["first_test_pass"] = bool(LOOSE or (side * mi >= BAR["first_test"]))
    if r["first_test_pass"]:
        v, xv, mv = effect(arm, pool, "VERIFY"); r["VERIFY"] = round(v, 4); r["n_VERIFY"] = int(mv.sum()); r.update(bound(xv, mv, side))
        rng = np.random.default_rng(SEED + 3); pl = np.asarray([effect(permute(arm, pool, rng), pool, "VERIFY")[0] for _ in range(NPL)])
        r["placebo"] = {"mean": round(float(pl.mean()), 4), "sd": round(float(pl.std()), 4), "p95_claimed_side": round(float(np.percentile(pl, 95 if side > 0 else 5)), 4)}
        beyond = (v > r["placebo"]["p95_claimed_side"]) if side > 0 else (v < r["placebo"]["p95_claimed_side"])
        if side * v >= BAR["supported"] and side * r["block_bound"] > 0 and beyond: r["verdict"] = "SUPPORTED"
        elif side * v >= BAR["weak"] and side * r["day_bound"] > 0: r["verdict"] = "WEAK"
        else: r["verdict"] = "NULL"
    else:
        r["verdict"] = "STOP"; r["VERIFY_descriptive_not_a_verdict"] = round(effect(arm, pool, "VERIFY")[0], 4)
    r["HOLDOUT_descriptive"] = round(effect(arm, pool, "HOLDOUT")[0], 4)
    xa = xvals(arm, pool); ma = ok & pool & arm & np.isfinite(xa)
    r["by_year"] = {int(y): [round(float(xa[ma & (yr == y)].mean()), 3), int((ma & (yr == y)).sum())] for y in np.unique(yr[ma])}
    r["by_band"] = {int(b): round(float(xa[ma & (band == b)].mean()), 3) for b in range(3) if (ma & (band == b)).sum() >= 30}
    RES[hn] = r; log(hn, {k: r[k] for k in r if k not in ("by_year", "by_band")})
    json.dump(RES, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1)

# descriptive plain % from the close of t, and the 10-bar ±1 ATR first touch (arms vs their controls, all windows)
c, hi_, lo_, ends, atr = bk.c, bk.h, bk.l, bk.ends_of, bk.atrp; DESC = {}
for nm, m in (("H1", ok & h1), ("not_H1", ok & can1 & ~h1), ("TOP_dsf", ok & top), ("rest_dsf", ok & has & ~top)):
    ix = np.flatnonzero(m & (row + 60 < ends[row])); r_ = row[ix]; out = {"n": int(len(ix))}
    for h in (1, 5, 10, 20, 60):
        pc = 100 * (c[r_ + h] / c[r_] - 1)
        if DRY: pc = np.random.default_rng(h).normal(0.2, 6, len(pc))
        out[f"{h}d_mean%"] = round(float(pc.mean()), 3); out[f"{h}d_up%"] = round(float((pc > 0).mean() * 100), 1)
    up = c[r_] * (1 + atr[r_]); dn = c[r_] * (1 - atr[r_]); res = np.zeros(len(ix), np.int8); done = np.zeros(len(ix), bool)
    for k in range(1, 11):
        j = r_ + k; hu, hd = ~done & (hi_[j] >= up), ~done & (lo_[j] <= dn); res[hu & ~hd] = 1; res[hd & ~hu] = -1; done |= hu | hd
    if DRY: res = np.random.default_rng(7).choice([-1, 0, 1], len(res))
    out["10bar_up_first%"] = round(float((res == 1).mean() * 100), 1); out["10bar_down_first%"] = round(float((res == -1).mean() * 100), 1); DESC[nm] = out
RES["descriptive_plain"] = DESC
json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1); log("done")
