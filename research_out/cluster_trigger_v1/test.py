"""CLUSTER_TRIGGER_V1 — the sealed test (rows = T4 / Z4 bars; same outcome, cells (WITHOUT the candle colour: T4 is always green, Z4 always red, so colour = code) and helpers as CODE_LEVEL_CLUSTER_V1). usage (repo root):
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


@njit(cache=False)
def level_label(c, atr, rows, m, ends_of):
    out = np.full(len(rows), np.nan)
    for i in range(len(rows)):
        t = rows[i]
        if not (atr[t] > 0) or not (m[i] == m[i]): continue
        end = min(t + 21, ends_of[t]); up = m[i] + 2.0 * atr[t]; dn = m[i] - 2.0 * atr[t]
        for q in range(t + 1, end):
            if c[q] >= up: out[i] = 1.0; break
            if c[q] <= dn: out[i] = 0.0; break
    return out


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
cell = (((((yr - 2000) * 5 + aq) * 3 + bd) * 5 + R.pbk.to_numpy().astype(int)) * 5 + R.rbk.to_numpy().astype(int))
mny0 = np.where(bk.ok[row], M2[row], np.nan); raw0 = R2[row]; cl = c[row]
side = R.side.to_numpy(); tcore = R.trig_core.to_numpy(bool); tall = R.trig_all.to_numpy(bool); ordc = R.ordc.to_numpy(bool)
log("code rows", nR, "| by window", {w_: int((win == w_).sum()) for w_ in ("MINE", "VERIFY", "HOLDOUT")})
RES = {"study": "CLUSTER_TRIGGER_V1", "seal": SEAL, "alpha": ALPHA, "code_rows": int(nR)}
y_all = level_label(c, atr, row, cl.astype(np.float64), ends_of); mn_all = mny0; rw_all = raw0
if DRY: y_all, mn_all, rw_all = fake(y_all, mn_all, 7)
live = (win != "") & np.isfinite(y_all) & np.isfinite(mn_all)
ry = np.full(nR, np.nan); rm = np.full(nR, np.nan)
_, a_ = np.unique(dcode[live], return_inverse=True); _, b_ = np.unique(cell[live], return_inverse=True)
ry[live] = twoway(y_all[live], a_, b_); rm[live] = twoway(mn_all[live], a_, b_)
S = dict(y=y_all, mn=mn_all, rw=rw_all, w=win, live=live, ry=ry, rm=rm, dc=dcode, tk=tkA, yr=yr, bd=bd)


def pair(A, B_, nb=2000, wins=("MINE", "VERIFY", "HOLDOUT"), extra=None):
    out = {}
    for wn in wins + (("DECISION",) if "DECISION" not in wins else ()):
        mw = S["live"] & (np.isin(S["w"], ("MINE", "VERIFY")) if wn == "DECISION" else (S["w"] == wn))
        if extra is not None: mw = mw & extra
        a2, b2 = mw & A, mw & B_
        if a2.sum() < 50 or b2.sum() < 50: out[wn] = {"n_arm": int(a2.sum()), "n_ctl": int(b2.sum())}; continue
        out[wn] = {"n_arm": int(a2.sum()), "n_ctl": int(b2.sum()), "P_up_arm_%": round(100 * float(S["y"][a2].mean()), 2), "P_up_ctl_%": round(100 * float(S["y"][b2].mean()), 2),
                   "diff": contrast(S["ry"], S["dc"], a2, b2, nb=nb), "money": contrast(S["rm"], S["dc"], a2, b2, nb=nb),
                   "M_arm_raw": round(float(S["mn"][a2].mean()), 3), "M_ctl_raw": round(float(S["mn"][b2].mean()), 3),
                   "days_arm": int(len(np.unique(S["dc"][a2]))), "tickers_arm": int(len(np.unique(S["tk"][a2])))}
    return out


FIRST = SPEC["first_test_min_diff"]


def verdict(P):
    d = P.get("DECISION", {}); m_, v_ = P.get("MINE", {}), P.get("VERIFY", {})
    if "diff" not in m_ or "diff" not in v_ or "diff" not in d: return "NULL (too few rows)"
    if m_["diff"]["est"] < FIRST: return "NULL (first-test STOP)"
    df = d["diff"]; ok_n = d["days_arm"] >= 200 and d["tickers_arm"] >= 100; both = m_["diff"]["est"] > 0 and v_["diff"]["est"] > 0
    if df["est"] >= 0.05 and df["block_bound"] > 0 and both and ok_n: return "SUPPORTED"
    if df["est"] >= 0.025 and df["day_bound"] > 0: return "WEAK"
    return "NULL"


T4c = tcore & (side == 1); Z4c = tcore & (side == -1); T4o = ordc & (side == 1); Z4o = ordc & (side == -1)
P1 = pair(T4c, Z4c, nb=5000); v1 = verdict(P1); RES["H1_T4_vs_Z4_after_cluster"] = {"verdict": v1, "pairs": P1}; log("H1", v1, P1["DECISION"].get("diff"))
P2 = pair(T4c, T4o, nb=5000); v2 = verdict(P2); RES["H2_cluster_adds_to_T4"] = {"verdict": v2, "pairs": P2}; log("H2", v2, P2["DECISION"].get("diff"))
RES["first_test_min_diff"] = FIRST
# descriptive
RES["Z4_side_cluster_vs_ordinary_Z4 (P_up should be LOWER if the user is right: diff negative)"] = pair(Z4c, Z4o, nb=2000)
RES["ordinary_T4_vs_ordinary_Z4 (the code bars' own gap)"] = pair(T4o, Z4o, nb=2000)
RES["difference_in_differences_T4_minus_Z4"] = {w_: None if "diff" not in P1.get(w_, {}) or "diff" not in RES["ordinary_T4_vs_ordinary_Z4 (the code bars' own gap)"].get(w_, {}) else round(P1[w_]["diff"]["est"] - RES["ordinary_T4_vs_ordinary_Z4 (the code bars' own gap)"][w_]["diff"]["est"], 4) for w_ in ("MINE", "VERIFY", "HOLDOUT", "DECISION")}
RES["ALL_set_clusters_(descriptive, with the inside-bar codes)"] = {"T4_vs_Z4": pair(tall & (side == 1), tall & (side == -1), nb=2000), "T4_vs_ordinary_T4": pair(tall & (side == 1), T4o, nb=2000)}
RES["by_band"] = {nm: {b_: {w_: {"n_arm": v_.get("n_arm"), "diff": v_.get("diff", {}).get("est")} for w_, v_ in pair(A_, B2_, nb=300, wins=("MINE", "VERIFY"), extra=(bd == i)).items() if w_ == "DECISION"} for i, b_ in enumerate(("<21", "21-89", ">=89"))} for nm, A_, B2_ in (("H1", T4c, Z4c), ("H2", T4c, T4o))}
RES["by_era"] = {nm: {e_: {"n_arm": v_.get("n_arm"), "diff": v_.get("diff", {}).get("est")} for e_, lo_, hi_ in (("2004-07", 2004, 2007), ("2008-12", 2008, 2012), ("2013-17", 2013, 2017), ("2018-21", 2018, 2021)) for v_ in [pair(A_, B2_, nb=300, wins=("MINE", "VERIFY"), extra=((yr >= lo_) & (yr <= hi_)))["DECISION"]]} for nm, A_, B2_ in (("H1", T4c, Z4c), ("H2", T4c, T4o))}
fin = lambda m_: round(100 * float(np.isfinite(y_all[m_]).mean()), 1)
RES["resolution_%"] = {"T4_after_cluster": fin(T4c), "Z4_after_cluster": fin(Z4c), "ordinary_T4": fin(T4o), "ordinary_Z4": fin(Z4o)}
RES["holdout_note"] = "2022-26 is reported, not decisive"
RES["final"] = {"H1_T4_vs_Z4_after_cluster": {"verdict": v1}, "H2_cluster_adds_to_T4": {"verdict": v2}}
RES["twoway_convergence"] = {"fits": len(TW), "max_sweeps": max(x["sweeps"] for x in TW), "worst_max_abs_day_mean": max(x["max_abs_day_mean"] for x in TW)}
RES["runtime_s"] = round(time.time() - t0)
json.dump(RES, open(f"{H}/RESULT_DRY.json" if DRY else f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps(RES["final"], indent=1)); log("done")
