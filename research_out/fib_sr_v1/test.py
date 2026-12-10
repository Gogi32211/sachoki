"""FIB_SR_V1 — sealed test. usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/fib_sr_v1/test.py <seal16> > research_out/fib_sr_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
for f_, s_ in (("h1_real", "6db1b261a75f9404"), ("h1_null", "9af984569c262c6b"), ("h2_real", "9537dd64483e274f")):
    assert sha(f"{H}/data/{f_}.parquet") == s_, f"{f_} changed"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/swing_laws_mtf")
import numpy as np, pandas as pd
from numba import njit
import logging; logging.disable(logging.WARNING)
from book2 import Book21
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold_pp"]
RATIOS = np.array([0.33, 0.382, 0.44, 0.5, 0.56, 0.618, 0.67, 0.72, 0.786, 0.85])
FIBI = {1: (0, 2), 3: (2, 4), 5: (4, 6), 8: (7, 9)}
NEXT = {0: 2, 2: 4, 4: 6, 6: 7, 7: 9, 9: -1, 1: 3, 3: 5, 5: 8, 8: -1}     # next deeper level of the same family (-1 = swing low)
rng = np.random.default_rng(SPEC["seed"])
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)


@njit(cache=False)
def hold_of(rows, L, A, side, h, l, c, ends_of):
    out = np.full(len(rows), -1, np.int8)
    for k in range(len(rows)):
        t = rows[k]; e = ends_of[t]; a = A[k]; s = side[k]
        if not (a > 0): continue
        if s * (c[t] - L[k]) <= -0.5 * a: out[k] = 0; continue
        for j in range(t + 1, min(t + 21, e)):
            up = (h[j] >= L[k] + a) if s > 0 else (l[j] <= L[k] - a)
            dn = (c[j] <= L[k] - 0.5 * a) if s > 0 else (c[j] >= L[k] + 0.5 * a)
            if dn: out[k] = 0; break
            if up: out[k] = 1; break
    return out


@njit(cache=False)
def travel_of(rows, L, Lnext, A, h, l, c, ends_of):
    """after a failed support touch: reach Lnext (low ≤ Lnext) within 20 bars before a close ≥ L + 0.5 ATR → 1, back → 0, neither → −1."""
    out = np.full(len(rows), -1, np.int8)
    for k in range(len(rows)):
        t = rows[k]; e = ends_of[t]; a = A[k]
        for j in range(t, min(t + 21, e)):
            if l[j] <= Lnext[k]: out[k] = 1; break
            if j > t and c[j] >= L[k] + 0.5 * a: out[k] = 0; break
    return out


bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; E_ = bk.ends_of
o, h, l, c = (np.asarray(z, float) for z in (bk.o, bk.h, bk.l, bk.c))
idx = np.arange(n); g = idx + 20 < E_
h20 = np.full(n, np.nan); h20[g] = (c[idx[g] + 20] / o[idx[g] + 1] - 1) * 100; h20[~bk.ok] = np.nan
dv = c * bk.B.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
m_ = L500 & np.isfinite(h20); MK = pd.Series(h20[m_]).groupby(D[m_]).mean().reindex(D).to_numpy(); M = h20 - MK
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
import run_null as RN
oN, hN, lN, cN, _ = RN.shuffle_series(o, h, l, c, bk.B.volume.to_numpy(float), starts, ends, 20261210)
log("frame + null ready")


def win_mask(X, w):
    lo, hi = WIN[w]; r = X.row.to_numpy(np.int64); end = D[np.minimum(r + 20, E_[r] - 1)]
    return (X.d >= lo).to_numpy() & (end <= hi)


def prep_h1(tag, hh, ll, cc):
    X = pd.read_parquet(f"{H}/data/h1_{tag}.parquet"); X = X[X.L500].reset_index(drop=True)
    r = X.row.to_numpy(np.int64)
    X["hold"] = hold_of(r, X.level.to_numpy(), X.atr.to_numpy(), np.ones(len(X), np.int8), hh, ll, cc, E_)
    nxt = np.array([NEXT[i] for i in X.ri.to_numpy()])
    Ln = np.where(nxt >= 0, X.hi.to_numpy() - RATIOS[np.maximum(nxt, 0)] * (X.hi - X.lo).to_numpy(), X.lo.to_numpy())
    X["travel"] = travel_of(r, X.level.to_numpy(), Ln, X.atr.to_numpy(), hh, ll, cc, E_)
    X["M"] = M[r] if tag == "real" else np.nan
    return X


def bump_from(S, C):
    """S, C: hold sums / resolved counts per ratio (10) → bump in pp."""
    rate = S / np.maximum(C, 1)
    return float(np.mean([rate[f] - (rate[a] + rate[b]) / 2 for f, (a, b) in FIBI.items()]) * 100)


def h1_stats(X, bounds):
    R = X[X.hold >= 0]
    S = np.bincount(R.ri, R.hold, 10); C = np.bincount(R.ri, None, 10)
    out = {"touches": int(len(X)), "resolved_share": round(float((X.hold >= 0).mean()), 3), "hold_by_ratio": {f"{RATIOS[i]}": round(float(S[i] / max(C[i], 1)) * 100, 2) for i in range(10)},
           "bump_pp": round(bump_from(S, C), 2), "per_fib_pp": {f"{RATIOS[f]}": round(float(S[f] / C[f] - (S[a] / C[a] + S[b] / C[b]) / 2) * 100, 2) for f, (a, b) in FIBI.items()}}
    yrs = {}
    for y, G in R.groupby(R.d.str[:4]):
        yrs[y] = round(bump_from(np.bincount(G.ri, G.hold, 10), np.bincount(G.ri, None, 10)), 2)
    out["yearly"] = yrs; out["years_pos"] = f"{sum(v > 0 for v in yrs.values())}/{len(yrs)}"
    T = X[X.travel >= 0]
    out["travel_by_ratio_%"] = {f"{RATIOS[i]}": round(float(T[T.ri == i].travel.mean() * 100), 1) for i in range(10) if (T.ri == i).any()}
    if bounds:
        days = np.unique(R.d.to_numpy()); di = np.searchsorted(days, R.d.to_numpy()); nd = len(days)
        Sd = np.zeros((nd, 10)); Cd = np.zeros((nd, 10)); np.add.at(Sd, (di, R.ri.to_numpy()), R.hold.to_numpy()); np.add.at(Cd, (di, R.ri.to_numpy()), 1)
        for lab, block in (("block_bound", True), ("day_bound", False)):
            bs = np.empty(5000)
            for k in range(5000):
                if block:
                    st0 = rng.integers(nd, size=nd); new = rng.random(nd) < 1 / 20; new[0] = True
                    grp = np.cumsum(new) - 1; first = np.flatnonzero(new); ii = (st0[first][grp] + (np.arange(nd) - first[grp])) % nd
                else:
                    ii = rng.integers(nd, size=nd)
                w = np.bincount(ii, minlength=nd); bs[k] = bump_from(w @ Sd, w @ Cd)
            out[lab] = round(float(np.percentile(bs, 100 * ALPHA)), 2)
    if X.M.notna().any():
        out["money_M_fib_vs_placebo"] = round(float(X[X.fib].M.mean() - X[~X.fib].M.mean()), 3)
    return out


def boot2(a, ad, b, bd, block, B=5000):
    days = np.unique(np.r_[ad, bd]); nd = len(days); ia, ib = np.searchsorted(days, ad), np.searchsorted(days, bd)
    Sa, Na = np.bincount(ia, a, nd), np.bincount(ia, None, nd); Sb, Nb = np.bincount(ib, b, nd), np.bincount(ib, None, nd)
    out = np.empty(B)
    for k in range(B):
        if block:
            st0 = rng.integers(nd, size=nd); new = rng.random(nd) < 1 / 20; new[0] = True
            grp = np.cumsum(new) - 1; first = np.flatnonzero(new); ii = (st0[first][grp] + (np.arange(nd) - first[grp])) % nd
        else:
            ii = rng.integers(nd, size=nd)
        w = np.bincount(ii, minlength=nd); out[k] = ((w @ Sa) / max(w @ Na, 1) - (w @ Sb) / max(w @ Nb, 1)) * 100
    return round(float(np.percentile(out, 100 * ALPHA)), 2)


def h2_stats(Y, bounds):
    R = Y[Y.hold >= 0]; rate = lambda Z: float(Z.hold.mean() * 100) if len(Z) else np.nan
    F, Rd, O = R[R.kind == "FIB"], R[R.kind == "ROUND"], R[R.kind == "ODD"]
    out = {"touches": int(len(Y)), "resolved_share": round(float((Y.hold >= 0).mean()), 3), "n": {"FIB": len(F), "ROUND": len(Rd), "ODD": len(O)},
           "hold_%": {"FIB": round(rate(F), 2), "ROUND": round(rate(Rd), 2), "ODD": round(rate(O), 2)},
           "diff_pp": round(rate(F) - rate(Rd), 2), "fib_minus_odd_pp": round(rate(F) - rate(O), 2), "round_minus_odd_pp": round(rate(Rd) - rate(O), 2),
           "by_side": {("support" if s == 1 else "resistance"): {k: round(rate(R[(R.side == s) & (R.kind == k)]), 2) for k in ("FIB", "ROUND", "ODD")} for s in (1, -1)}}
    yrs = {}
    for y, G in R.groupby(R.d.str[:4]):
        a, b = G[G.kind == "FIB"], G[G.kind == "ROUND"]
        if len(a) and len(b): yrs[y] = round(rate(a) - rate(b), 2)
    out["yearly"] = yrs; out["years_pos"] = f"{sum(v > 0 for v in yrs.values())}/{len(yrs)}"
    if bounds:
        out["block_bound"] = boot2(F.hold.to_numpy(float), F.d.to_numpy(), Rd.hold.to_numpy(float), Rd.d.to_numpy(), True)
        out["day_bound"] = boot2(F.hold.to_numpy(float), F.d.to_numpy(), Rd.hold.to_numpy(float), Rd.d.to_numpy(), False)
    out["money_M_fib_vs_round"] = round(float(Y[Y.kind == "FIB"].M.mean() - Y[Y.kind == "ROUND"].M.mean()), 3)
    return out


res = {"seal": SEAL, "H1": {}, "H1_null": {}, "H2": {}}
XR = prep_h1("real", h, l, c); XN = prep_h1("null", hN, lN, cN)
Y = pd.read_parquet(f"{H}/data/h2_real.parquet"); Y = Y[Y.L500 & Y.unadjusted].reset_index(drop=True)
Y["hold"] = hold_of(Y.row.to_numpy(np.int64), Y.level.to_numpy(float), Y.atr.to_numpy(float), Y.side.to_numpy(np.int8), h, l, c, E_)
Y["M"] = M[Y.row.to_numpy(np.int64)]
log("H1 real", len(XR), "null", len(XN), "| H2", len(Y))
for w in WIN:
    res["H1"][w] = h1_stats(XR[win_mask(XR, w)], w == "VERIFY"); res["H1_null"][w] = h1_stats(XN[win_mask(XN, w)], False)
    res["H2"][w] = h2_stats(Y[win_mask(Y, w)], w == "VERIFY")
    a, b, z = res["H1"][w], res["H1_null"][w], res["H2"][w]
    log(w, "H1 bump", a["bump_pp"], a.get("block_bound"), a.get("day_bound"), a["years_pos"], "| per fib", a["per_fib_pp"], "| null bump", b["bump_pp"])
    log("   hold real", a["hold_by_ratio"]); log("   hold null", b["hold_by_ratio"])
    log("   travel real", a["travel_by_ratio_%"]); log("   travel null", b["travel_by_ratio_%"]); log("   money fib−placebo", a.get("money_M_fib_vs_placebo"))
    log(w, "H2", {k: z[k] for k in ("n", "hold_%", "diff_pp", "fib_minus_odd_pp", "round_minus_odd_pp", "years_pos", "block_bound", "day_bound", "money_M_fib_vs_round") if k in z}, "| sides", z["by_side"])
VER = {}
for hh, key in (("H1", "bump_pp"), ("H2", "diff_pp")):
    m, v = res[hh]["MINE"][key], res[hh]["VERIFY"]
    yp, yn = (int(x) for x in v["years_pos"].split("/"))
    if m < FT: VER[hh] = "STOP (first test)"
    elif v[key] >= 3.0 and v["block_bound"] > 0 and yp >= 6: VER[hh] = "SUPPORTED"
    elif v[key] >= 1.5 and v["day_bound"] > 0: VER[hh] = "WEAK"
    else: VER[hh] = "NULL"
res["verdicts"] = VER; log("VERDICTS", VER)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
