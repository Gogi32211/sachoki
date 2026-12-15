"""CROWD_RESID_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 → seeded noise; RA_DRY_LOOSE=1 also opens the first test)
Does CROWD_13F_V1's H2 (top quintile of quarterly holder-share rise, within the event day) survive momentum controls?
Pool = events with dsf known AND C:rs known. TOP = top quintile of dsf within the event day (among pool).
Cell = event day x ATR quintile x price band x r60 tercile (within the event day) x rs21 x e200u; x = M − mean M of non-TOP pool events in the cell (>= 3).
First test: (a) share of TOP with (r60 top tercile OR rs21) > 0.80 → STOP (it IS momentum); (b) pooled 2013-23 effect < +0.25 → STOP.
Verdict: pooled >= +0.19, block bound > 0 (alpha 0.05, k=1), beyond placebo p95 → FORWARD_CANDIDATE (data already seen in CROWD_13F_V1); else NULL."""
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
E = pd.read_parquet(f"{RO}/crowd_13f_v1/data/events.parquet"); F = pd.read_parquet(f"{H}/data/mom.parquet")
assert (E.row.to_numpy() == F.row.to_numpy()).all()
row = E.row.to_numpy(np.int64); n = len(E)
M = np.where(bk.ok[row], M2[row], np.nan)
if DRY: M = np.where(np.isfinite(M), np.random.default_rng(3).normal(0.3, 12.0, n), np.nan)
aq = np.searchsorted(bk.qs, bk.atrp[row]); band = bk.band[row].astype(np.int64); dd = pd.factorize(E.d, sort=True)[0]
yr = E.d.str[:4].astype(int).to_numpy()
dsf = E.dsf.to_numpy(float); pool = np.isfinite(dsf) & F.rs_known.to_numpy(bool)
cut = pd.Series(dsf).where(pool).groupby(dd).transform(lambda s: s.quantile(0.8)).to_numpy(); top = pool & (dsf >= cut)
r60 = F.r60.to_numpy(float); rk = pd.Series(r60).where(pool).groupby(dd).rank(pct=True).to_numpy()
r60t = np.where(np.isfinite(rk), np.minimum((rk * 3).astype(int), 2), 3)       # within-day tercile; 3 = unknown
rs21 = F.rs21.to_numpy(bool); e2 = np.where(F.e200_known.to_numpy(bool), F.e200u.to_numpy(bool).astype(int), 2)   # review: 2 = EMA200 unknown (< 220 bars)
cell = ((((dd * 6 + aq) * 3 + band) * 4 + r60t) * 2 + rs21) * 3 + e2
win = np.full(n, "", dtype=object)
for name in ("POOL", "HOLDOUT"): win[bk.in_window(row, *W[name])] = name
mine = bk.in_window(row, *W["MINE"]); verify = bk.in_window(row, *W["VERIFY"])
ok = (win != "") & np.isfinite(M)
log("events", n, "| pool ok", int((ok & pool).sum()), "| TOP", int((ok & top).sum()), "| POOL/HOLDOUT", int((ok & pool & (win == "POOL")).sum()), int((ok & pool & (win == "HOLDOUT")).sum()), "| DRY" if DRY else "")


def xvals(arm, cl):
    ctl = ok & pool & ~arm; _, ci = np.unique(cl, return_inverse=True); K = int(ci.max()) + 1
    s = np.bincount(ci[ctl], M[ctl], K); k = np.bincount(ci[ctl], minlength=K); mu = np.where(k >= 3, s / np.maximum(k, 1), np.nan)
    return M - mu[ci]


def eff(arm, cl, m_):
    x = xvals(arm, cl); m = ok & pool & arm & m_ & np.isfinite(x); return (float(x[m].mean()) if m.sum() else float("nan")), x, m


def blocks(nd, nb, mb, rng):
    I = np.empty((nb, nd), np.int32)
    for b_ in range(nb):
        i = 0
        while i < nd:
            s_ = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); I[b_, i:i + k] = (s_ + np.arange(k)) % nd; i += k
    return I


def bound(x, m, nb=5000):
    days, di = np.unique(dd[m], return_inverse=True); nd = len(days); S = np.bincount(di, x[m], nd); N = np.bincount(di, minlength=nd).astype(float)
    rng = np.random.default_rng(SEED); out = {"event_days": int(nd)}
    for nm, K in (("block", blocks(nd, nb, 2, rng)), ("day", rng.integers(0, nd, (nb, nd)))):
        bs = S[K].sum(1) / N[K].sum(1); out[f"{nm}_bound"] = round(float(np.percentile(bs, 100 * ALPHA)), 4)
    return out


def permute(flag, rng):
    g = np.where(ok & pool, dd, -1); o = np.lexsort((rng.random(n), g)); base = np.lexsort((np.arange(n), g)); out = np.empty(n, bool); out[base] = flag[o]; return out & pool


cell0 = (dd * 6 + aq) * 3 + band                 # CROWD_13F_V1 cell (no momentum), for the comparison line
P = ok & pool & top & (win == "POOL")
ov = float(((r60t[P] == 2) | rs21[P]).mean()); ov_base = float(((r60t[ok & pool & ~top & (win == "POOL")] == 2) | rs21[ok & pool & ~top & (win == "POOL")]).mean())
R = {"seal": SEAL, "dry": DRY, "overlap_TOP_momentum": round(ov, 4), "overlap_rest_momentum": round(ov_base, 4)}
R["uncontrolled_POOL_rsknown_pool"] = round(eff(top, cell0, win == "POOL")[0], 4)
v, x, m = eff(top, cell, win == "POOL"); R["controlled_POOL"] = round(v, 4); R["n"] = int(m.sum())
R["note_MINE_VERIFY"] = "each purged separately: events whose horizon crosses 2019-12-31 are in POOL only"; R["controlled_MINE"] = round(eff(top, cell, mine)[0], 4); R["controlled_VERIFY"] = round(eff(top, cell, verify)[0], 4)
R["first_test_a_pass"] = bool(LOOSE or ov <= BAR["overlap_max"]); R["first_test_b_pass"] = bool(LOOSE or v >= BAR["first_test"])
if R["first_test_a_pass"] and R["first_test_b_pass"]:
    R.update(bound(x, m)); rng = np.random.default_rng(SEED + 3)
    pl = np.asarray([eff(permute(top, rng), cell, win == "POOL")[0] for _ in range(NPL)])
    R["placebo"] = {"mean": round(float(pl.mean()), 4), "sd": round(float(pl.std()), 4), "p95": round(float(np.percentile(pl, 95)), 4)}
    R["verdict"] = "FORWARD_CANDIDATE" if (v >= BAR["candidate"] and R["block_bound"] > 0 and v > R["placebo"]["p95"]) else "NULL"
else:
    R["verdict"] = "STOP"
R["HOLDOUT_descriptive"] = round(eff(top, cell, win == "HOLDOUT")[0], 4); R["HOLDOUT_uncontrolled"] = round(eff(top, cell0, win == "HOLDOUT")[0], 4)
xa = xvals(top, cell); ma = ok & pool & top & np.isfinite(xa) & (win == "POOL")   # review: breakdowns on POOL only (HOLDOUT separate)
R["by_year"] = {int(y): [round(float(xa[ma & (yr == y)].mean()), 3), int((ma & (yr == y)).sum())] for y in np.unique(yr[ma])}
R["by_band"] = {int(b): round(float(xa[ma & (band == b)].mean()), 3) for b in range(3) if (ma & (band == b)).sum() >= 30}
R["by_momentum"] = {f"r60t{t_}_rs{int(r_)}": [round(float(xa[ma & (r60t == t_) & (rs21 == r_)].mean()), 3), int((ma & (r60t == t_) & (rs21 == r_)).sum())] for t_ in range(3) for r_ in (False, True) if (ma & (r60t == t_) & (rs21 == r_)).sum() >= 30}
R["cells_used_share"] = round(float(m.sum()) / max(int(P.sum()), 1), 4)
R["cells_used_share_by_momentum"] = {f"r60t{t_}_rs{int(r_)}": round(float((m & (r60t == t_) & (rs21 == r_)).sum()) / max(int((P & (r60t == t_) & (rs21 == r_)).sum()), 1), 3) for t_ in range(4) for r_ in (False, True)}
log({k: R[k] for k in R if k not in ("by_year", "by_band", "by_momentum")})
c, hi_, lo_, ends, atr = bk.c, bk.h, bk.l, bk.ends_of, bk.atrp; DESC = {}
for nm, mm in (("TOP", ok & top), ("rest", ok & pool & ~top)):
    ix = np.flatnonzero(mm & (row + 60 < ends[row])); r_ = row[ix]; out = {"n": int(len(ix))}
    for h in (1, 5, 10, 20, 60):
        pc = 100 * (c[r_ + h] / c[r_] - 1)
        if DRY: pc = np.random.default_rng(h).normal(0.2, 6, len(pc))
        out[f"{h}d_mean%"] = round(float(pc.mean()), 3); out[f"{h}d_up%"] = round(float((pc > 0).mean() * 100), 1)
    up = c[r_] * (1 + atr[r_]); dn = c[r_] * (1 - atr[r_]); res = np.zeros(len(ix), np.int8); done = np.zeros(len(ix), bool)
    for k in range(1, 11):
        j = r_ + k; hu, hd = ~done & (hi_[j] >= up), ~done & (lo_[j] <= dn); res[hu & ~hd] = 1; res[hd & ~hu] = -1; done |= hu | hd
    if DRY: res = np.random.default_rng(7).choice([-1, 0, 1], len(res))
    out["10bar_up_first%"] = round(float((res == 1).mean() * 100), 1); out["10bar_down_first%"] = round(float((res == -1).mean() * 100), 1); DESC[nm] = out
R["descriptive_plain"] = DESC
json.dump(R, open(f"{H}/RESULT{SFX}.json", "w"), indent=1); log("done")
