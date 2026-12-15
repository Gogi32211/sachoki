"""RS_ATR_V1 — sealed test. usage: test.py <seal16>  (RA_DRY=1 → seeded-noise outcomes, files _DRY; RA_DRY_LOOSE=1 also opens the first test)
Rows = liquid-500 non-fire rows with known RS (features.py). Outcome = Book21 market excess M (entry next open, Book exit), percent.
Cell = day x ATR tercile x ret60 tercile x price band (tercile cuts from MINE rows). x = M - mean M of CONTROL rows (not rs21) in the cell (>= 3 controls).
Δ_t = mean x of rs21 rows in ATR tercile t.  H1 = Δ_high − Δ_low.  H2 = Δ_high."""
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

bk = Book21(first="2004-01-02", last="2026-10-28"); M2 = bk.market_excess(); D = bk.D.astype(str)
R = pd.read_parquet(f"{H}/data/rows.parquet"); row = R.row.to_numpy(np.int64); n = len(R)
assert (D[row] == R.d.to_numpy()).all() and (bk.B.sym.to_numpy()[row].astype(str) == R.sym.to_numpy()).all()
rs = R.rs21.to_numpy(bool)
M = np.where(bk.ok[row], M2[row], np.nan)
if DRY: M = np.where(np.isfinite(M), np.random.default_rng(3).normal(0.3, 12.0, n), np.nan)
s0 = np.searchsorted(bk.starts, row, side="right") - 1; first = bk.starts[s0]
r60 = np.where(row - 60 >= first, bk.c[row] / bk.c[np.maximum(row - 60, 0)] - 1, np.nan)
atr = bk.atrp[row]; band = bk.band[row].astype(np.int64); c = bk.c; hi_, lo_ = bk.h, bk.l; ends = bk.ends_of[row]
dcode = pd.factorize(pd.Series(R.d.to_numpy()), sort=True)[0].astype(np.int64); ND = int(dcode.max()) + 1; yr = R.d.str[:4].astype(int).to_numpy()
win = np.full(n, "", dtype=object)
for name in ("MINE", "VERIFY", "HOLDOUT"): win[bk.in_window(row, *W[name])] = name
mine = win == "MINE"
ok = (win != "") & np.isfinite(M) & np.isfinite(atr) & np.isfinite(r60)
qa = np.nanquantile(atr[mine & ok], [1 / 3, 2 / 3]); qr = np.nanquantile(r60[mine & ok], [1 / 3, 2 / 3])   # review: cuts on ok MINE rows
at = np.where(np.isfinite(atr), np.searchsorted(qa, atr), 3);   # review: NaN ATR → own bin
rt = np.where(np.isfinite(r60), np.searchsorted(qr, r60), 3)
cell = ((dcode * 3 + at) * 4 + rt) * 3 + band
log("rows", n, "| ok", int(ok.sum()), "| rs21 share", round(float(rs[ok].mean()), 3), "| atr cuts", qa.round(4), "| DRY" if DRY else "")


def xvals(lab):
    """x = M − mean M of the control rows (not lab) in the cell; nan when the cell has < 3 controls."""
    ctl = ok & ~lab; _, ci = np.unique(cell, return_inverse=True); K = int(ci.max()) + 1
    s = np.bincount(ci[ctl], M[ctl], K); k = np.bincount(ci[ctl], minlength=K); mu = np.where(k >= 3, s / np.maximum(k, 1), np.nan)
    return M - mu[ci]


def stats(lab, wn):
    x = xvals(lab); m = ok & lab & (win == wn) & np.isfinite(x)
    d = {t: float(x[m & (at == t)].mean()) for t in range(3)}
    return {"low": round(d[0], 4), "mid": round(d[1], 4), "high": round(d[2], 4), "H1": round(d[2] - d[0], 4), "n_high": int((m & (at == 2)).sum()), "n_low": int((m & (at == 0)).sum())}, x, m


def blocks(nd, nb, mb, rng):
    I = np.empty((nb, nd), np.int32)
    for b_ in range(nb):
        i = 0
        while i < nd:
            s_ = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); I[b_, i:i + k] = (s_ + np.arange(k)) % nd; i += k
    return I


def bounds(x, m, nb=3000):
    hm, lm = m & (at == 2), m & (at == 0); days, di = np.unique(dcode[m], return_inverse=True); nd = len(days); mi = np.full(ND, -1); mi[days] = np.arange(nd)
    Sh = np.bincount(mi[dcode[hm]], x[hm], nd); Nh = np.bincount(mi[dcode[hm]], minlength=nd).astype(float)
    Sl = np.bincount(mi[dcode[lm]], x[lm], nd); Nl = np.bincount(mi[dcode[lm]], minlength=nd).astype(float)
    rng = np.random.default_rng(SEED); out = {"days": int(nd)}
    for nm, K in (("block", blocks(nd, nb, 60, rng)), ("day", rng.integers(0, nd, (nb, nd)))):
        h1 = Sh[K].sum(1) / Nh[K].sum(1) - Sl[K].sum(1) / Nl[K].sum(1); h2 = Sh[K].sum(1) / Nh[K].sum(1)
        out[f"H1_{nm}_bound"] = round(float(np.percentile(h1, 100 * ALPHA)), 4); out[f"H2_{nm}_bound"] = round(float(np.percentile(h2, 100 * ALPHA)), 4)
    return out


_x0 = xvals(rs); RES_DROP = {w_: {t: {"rs21_rows": int((ok & rs & (win == w_) & (at == t)).sum()), "scored": int((ok & rs & (win == w_) & (at == t) & np.isfinite(_x0)).sum())} for t in range(3)} for w_ in ("MINE", "VERIFY", "HOLDOUT")}
RES = {"coverage_by_tercile": RES_DROP, "seal": SEAL, "dry": DRY, "atr_cuts": qa.round(5).tolist(), "ret60_cuts": qr.round(4).tolist()}
sm, xm, mm = stats(rs, "MINE"); RES["MINE"] = sm
RES["first_test_pass"] = bool(sm["H1"] >= (-9 if LOOSE else BAR["first_test"]))
log("MINE", sm, "| first test", RES["first_test_pass"])
json.dump(RES, open(f"{H}/RESULT_partial{SFX}.json", "w"), indent=1)
if RES["first_test_pass"]:
    sv, xv, mv = stats(rs, "VERIFY"); RES["VERIFY"] = sv; RES["VERIFY_bounds"] = bounds(xv, mv)
    rng = np.random.default_rng(SEED + 5); pl = []
    grp = dcode * 3 + at
    for _ in range(NPL):
        g2 = np.where(ok, grp, -1)   # review: permute only among ok rows
        o = np.lexsort((rng.random(n), g2)); base = np.lexsort((np.arange(n), g2)); lab = np.empty(n, bool); lab[base] = rs[o]
        pl.append(stats(lab, "VERIFY")[0]["H1"])
    pl = np.asarray(pl); RES["placebo_VERIFY_H1"] = {"mean": round(float(pl.mean()), 4), "sd": round(float(pl.std()), 4), "p95": round(float(np.percentile(pl, 95)), 4)}
    yrs = {}
    for y in range(2004, 2022):
        m_ = mv | mm; m_ = m_ & (yr == y)
        yrs[y] = round(float(np.nanmean(np.where(m_ & (at == 2), xv if y >= 2013 else xm, np.nan)) - np.nanmean(np.where(m_ & (at == 0), xv if y >= 2013 else xm, np.nan))), 3)
    RES["H1_by_year_2004_21"] = yrs; pos = sum(v > 0 for v in yrs.values()); RES["H1_years_pos"] = int(pos)
    b = RES["VERIFY_bounds"]; p95 = RES["placebo_VERIFY_H1"]["p95"]
    RES["verdict_H1"] = "SUPPORTED" if (sv["H1"] >= BAR["supported"] and b["H1_block_bound"] > 0 and pos >= 12 and sv["H1"] > p95) else ("WEAK" if sv["H1"] >= BAR["weak"] and b["H1_day_bound"] > 0 else "NULL")
    RES["verdict_H2"] = "SUPPORTED" if (sv["high"] >= BAR["supported"] and b["H2_block_bound"] > 0) else ("WEAK" if sv["high"] >= BAR["weak"] and b["H2_day_bound"] > 0 else "NULL")
    sh, _, _ = stats(rs, "HOLDOUT"); RES["HOLDOUT"] = sh
else:
    RES["verdict_H1"] = RES["verdict_H2"] = "STOP"
    RES["VERIFY_descriptive_not_a_verdict"] = stats(rs, "VERIFY")[0]; RES["HOLDOUT"] = stats(rs, "HOLDOUT")[0]
log("verdicts", RES["verdict_H1"], RES["verdict_H2"], RES.get("VERIFY"), RES.get("VERIFY_bounds"), RES.get("placebo_VERIFY_H1"))

# ── descriptive: plain % from the close of t and the 10-bar ±1 ATR first-touch label, rs21 vs control, by ATR tercile, 2004-21 ──
hist = ok & ((win == "MINE") | (win == "VERIFY")); DESC = {}
for t, tn in ((0, "low"), (2, "high")):
    for lab, ln in ((rs, "rs21"), (~rs, "ctrl")):
        m = hist & lab & (at == t); ix = np.flatnonzero(m & (row + 20 < ends)); r_ = row[ix]; e_ = ends[ix]; out = {"n": int(len(ix))}   # review: only rows with >= 20 bars ahead
        for h in (1, 5, 10, 20):
            j = r_ + h; v = j < e_; pc = 100 * (c[j[v]] / c[r_[v]] - 1)
            if DRY: pc = np.random.default_rng(h).normal(0.2, 6, len(pc))
            out[f"{h}d_mean%"] = round(float(pc.mean()), 3); out[f"{h}d_up%"] = round(float((pc > 0).mean() * 100), 1)
        up = c[r_] * (1 + atr[ix]); dn = c[r_] * (1 - atr[ix]); res = np.zeros(len(ix), np.int8); done = np.zeros(len(ix), bool)
        for k in range(1, 11):
            j = r_ + k; v = (j < e_) & ~done; jj = np.where(v, j, r_)
            hu, hd = v & (hi_[jj] >= up), v & (lo_[jj] <= dn)
            res[hu & ~hd] = 1; res[hd & ~hu] = -1; res[hu & hd] = 0; done |= hu | hd
        if DRY: res = np.random.default_rng(7).choice([-1, 0, 1], len(res))
        out["10bar_up_first%"] = round(float((res == 1).mean() * 100), 1); out["10bar_down_first%"] = round(float((res == -1).mean() * 100), 1)
        DESC[f"{ln}_{tn}ATR"] = out
RES["descriptive_plain_2004_21"] = DESC
json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1); log("done")
