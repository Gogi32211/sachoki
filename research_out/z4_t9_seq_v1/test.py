"""Z4_T9_SEQ_V1 — the sealed test: the first T9 within 3 bars after a Z4 with EDGE + A >= 20; statistic = market excess M (next open, Book exit) of the entry on the arm bar minus the control, day + cell effects removed. usage (repo root):
taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/code_level_cluster_v1/test.py <seal16>   (RA_DRY=1 → outcomes replaced by seeded noise)
Outcome (strictly forward of t), the SAME for every row: a = ATR14[t], y = 1 when in t+1 … t+20 a close >= close[t] + 2a comes before any close <= close[t] - 2a;
 y = 0 when the lower barrier comes first (the cluster price m is only a definition; barriers around m would give a cluster row the offset d = (close[t]-m)/ATR); unknown (row left out) when neither is
 touched in 20 bars or the series ends first. Money: Book21 market excess M (entry next open, Book exit).
Helpers windows_of / twoway / blocks / contrast / fake are copied without a change from the reviewed research_out/reversal_anatomy_v1/test.py."""
import os, sys, json, hashlib, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DRY = os.environ.get("RA_DRY") == "1"


def fake(y_, m_, seed):
    r_ = np.random.default_rng(seed)
    return (np.where(np.isfinite(y_), (r_.random(len(y_)) < 0.15).astype(float), np.nan), np.where(np.isfinite(m_), r_.normal(0.0, 10.0, len(m_)), np.nan),
            r_.normal(0.5, 10.0, len(m_)))


SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; SEED = SPEC["seed"]
for f_, h_ in SPEC["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; M2 = bk.market_excess(); R2 = bk.R2; D = bk.D.astype(str); tk = bk.tk; c = bk.c
atr = bk.B.atr_14.to_numpy(float); ends_of = bk.ends_of.astype(np.int64)


def windows_of(rows):
    w = np.full(len(rows), "", dtype=object)
    for name in ("MINE", "VERIFY", "HOLDOUT"):
        w[bk.in_window(rows, *W[name])] = name
    return w


TW = []


def twoway(y, a, b):
    """residual of y after additive day (a) and cell (b) effects — alternating projections."""
    r = y - y.mean(); ca = np.maximum(np.bincount(a), 1); cb = np.maximum(np.bincount(b), 1); gap = np.inf; k = 0
    while k < 500 and gap > 1e-9:
        r = r - (np.bincount(a, r) / ca)[a]
        r = r - (np.bincount(b, r) / cb)[b]
        gap = float(np.abs(np.bincount(a, r) / ca).max()); k += 1   # cell means are 0 after the second step; the day means measure convergence
    TW.append({"sweeps": k, "max_abs_day_mean": gap})
    return r


def blocks(nd, nb, mb, rng):
    I = np.empty((nb, nd), np.int32)
    for b_ in range(nb):
        i = 0
        while i < nd:
            st = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); I[b_, i:i + k] = (st + np.arange(k)) % nd; i += k
    return I


def contrast(res, dcode, top, bot, pbar=None, nb=5000):
    """top-vs-bottom rung on a residual. pbar given → ratio (pbar + r_top) / (pbar + r_bot); else difference r_top − r_bot.
    Bounds: one-sided lower at ALPHA, stationary block bootstrap over event days (mean block 20) and plain day bootstrap; 95 % CI (block)."""
    m = top | bot
    if top.sum() < 50 or bot.sum() < 50: return {"n_top": int(top.sum()), "n_bot": int(bot.sum())}
    days, di = np.unique(dcode[m], return_inverse=True); nd = len(days)
    St = np.bincount(di, np.where(top[m], res[m], 0.0), nd); nt = np.bincount(di, top[m].astype(float), nd)
    Sb = np.bincount(di, np.where(bot[m], res[m], 0.0), nd); nb_ = np.bincount(di, bot[m].astype(float), nd)
    f = (lambda a_, b_: (pbar + a_) / (pbar + b_)) if pbar is not None else (lambda a_, b_: a_ - b_)
    est = float(f(St.sum() / nt.sum(), Sb.sum() / nb_.sum()))
    rng = np.random.default_rng(SEED); I = blocks(nd, nb, 20, rng); J = rng.integers(0, nd, (nb, nd))
    out = {"n_top": int(top.sum()), "n_bot": int(bot.sum()), "days": int(nd), "est": round(est, 4)}
    for nm, K in (("block", I), ("day", J)):
        with np.errstate(invalid="ignore", divide="ignore"):
            bs = f(St[K].sum(1) / nt[K].sum(1), Sb[K].sum(1) / nb_[K].sum(1))
        bs = bs[np.isfinite(bs)]
        out[f"{nm}_bound"] = round(float(np.percentile(bs, 100 * ALPHA)), 4)
        if nm == "block": out["CI95"] = [round(float(np.percentile(bs, 2.5)), 4), round(float(np.percentile(bs, 97.5)), 4)]
    return out



R = pd.read_parquet(f"{H}/data/rows.parquet"); row = R.row.to_numpy(np.int64); nR = len(R)
win = windows_of(row); dA = D[row]; dcode = pd.factorize(pd.Series(dA), sort=True)[0]; yr = pd.Series(dA).str[:4].astype(int).to_numpy(); tkA = tk[row]
aq = np.searchsorted(bk.qs, bk.atrp[row]); bd = bk.band[row]
cell = ((((yr - 2000) * 5 + aq) * 3 + bd) * 5 + R.pbk.to_numpy().astype(int)) * 5 + R.rbk.to_numpy().astype(int)      # the candle colour is NOT in the cell: H2 compares a green T9 bar with a red Z4 bar
mny = np.where(bk.ok[row], M2[row], np.nan); raw = R2[row]
if DRY: _, mny, raw = fake(np.zeros(nR), mny, 5)
live = (win != "") & np.isfinite(mny); rm = np.full(nR, np.nan)
_, a_ = np.unique(dcode[live], return_inverse=True); _, b_ = np.unique(cell[live], return_inverse=True); rm[live] = twoway(mny[live], a_, b_)
log("base rows", nR, "| by window", {w_: int((win == w_).sum()) for w_ in ("MINE", "VERIFY", "HOLDOUT")})
RES = {"study": "Z4_T9_SEQ_V1", "seal": SEAL, "alpha": ALPHA, "rows": int(nR)}
FIRST = SPEC["first_test_min_money"]; CAP = "FORWARD_CANDIDATE — "


def pair(A, B_, nb=2000):
    out = {}
    for wn in ("MINE", "VERIFY", "HOLDOUT", "DECISION"):
        mw = live & (np.isin(win, ("MINE", "VERIFY")) if wn == "DECISION" else (win == wn)); a2, b2 = mw & A, mw & B_
        if a2.sum() < 50 or b2.sum() < 50: out[wn] = {"n_arm": int(a2.sum()), "n_ctl": int(b2.sum())}; continue
        out[wn] = {"n_arm": int(a2.sum()), "n_ctl": int(b2.sum()), "M_arm_raw": round(float(mny[a2].mean()), 3), "M_ctl_raw": round(float(mny[b2].mean()), 3), "raw_arm": round(float(raw[a2].mean()), 3), "win_arm_%": round(100 * float((raw[a2] > 0).mean()), 1),
                   "diff": contrast(rm, dcode, a2, b2, nb=nb), "days_arm": int(len(np.unique(dcode[a2]))), "tickers_arm": int(len(np.unique(tkA[a2])))}
    return out


def verdict(P):
    m_, v_, h_ = P.get("MINE", {}), P.get("VERIFY", {}), P.get("HOLDOUT", {})
    if "diff" not in m_ or "diff" not in v_: return "NULL (too few rows)"
    if m_["diff"]["est"] < FIRST: return "NULL (first-test STOP)"
    ok_n = v_["days_arm"] >= 200 and v_["tickers_arm"] >= 100; hold = ("diff" in h_) and h_["diff"]["est"] > 0
    if v_["diff"]["est"] >= FIRST and v_["diff"]["block_bound"] > 0 and m_["diff"]["est"] > 0 and hold and ok_n: return CAP + "SUPPORTED"
    if v_["diff"]["est"] >= FIRST / 2 and v_["diff"]["day_bound"] > 0: return CAP + "WEAK"
    return "NULL"


seq = R.seq.to_numpy(bool); ordt9 = R.ordt9.to_numpy(bool); z4b = R.z4b.to_numpy(bool)
V = {}
P1 = pair(seq, ordt9, nb=5000); V["H1_Z4_then_T9_vs_ordinary_T9"] = verdict(P1); RES["H1_Z4_then_T9_vs_ordinary_T9"] = {"verdict": V["H1_Z4_then_T9_vs_ordinary_T9"], "pairs": P1}
P2 = pair(seq, z4b, nb=5000); V["H2_wait_for_T9_vs_enter_at_Z4"] = verdict(P2); RES["H2_wait_for_T9_vs_enter_at_Z4"] = {"verdict": V["H2_wait_for_T9_vs_enter_at_Z4"], "pairs": P2}
for k_, v_ in V.items(): log(k_, v_)
RES["first_test_min_money"] = FIRST
RES["descriptive_Z4B_itself_vs_ordinary_T9"] = pair(z4b, ordt9, nb=1000)
RES["by_band"] = {nm: {b_: {w_: {"n_arm": v_.get("n_arm"), "diff": v_.get("diff", {}).get("est")} for w_, v_ in pair(A_ & (bd == i), B_ & (bd == i), nb=300).items() if w_ in ("VERIFY", "HOLDOUT")} for i, b_ in enumerate(("<21", "21-89", ">=89"))} for nm, A_, B_ in (("H1", seq, ordt9), ("H2", seq, z4b))}
RES["final"] = {k_: {"verdict": v_} for k_, v_ in V.items()}
RES["twoway_convergence"] = {"fits": len(TW), "max_sweeps": max(x["sweeps"] for x in TW), "worst_max_abs_day_mean": max(x["max_abs_day_mean"] for x in TW)}
RES["runtime_s"] = round(time.time() - t0)
json.dump(RES, open(f"{H}/RESULT_DRY.json" if DRY else f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps(RES["final"], indent=1)); log("done")
