"""CODE_LEVEL_CLUSTER_V1 — the sealed test. usage (repo root):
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
cell = ((((((yr - 2000) * 5 + aq) * 3 + bd) * 2 + R.green.to_numpy().astype(int)) * 5 + R.pbk.to_numpy().astype(int)) * 5 + R.rbk.to_numpy().astype(int))
mny0 = np.where(bk.ok[row], M2[row], np.nan); raw0 = R2[row]; cl = c[row]
log("EVAL rows", nR, "| by window", {w_: int((win == w_).sum()) for w_ in ("MINE", "VERIFY", "HOLDOUT")})
RES = {"study": "CODE_LEVEL_CLUSTER_V1", "seal": SEAL, "alpha": ALPHA, "eval_rows": int(nR)}


def run(name, arm, m_arm, ctl, sub=None):
    """arm / ctl: boolean masks over EVAL rows. Level m = m_arm on arm rows, close[t] on control rows. Returns the per-window pairs and the arrays."""
    sel = arm | ctl; ix = np.flatnonzero(sel); rr = row[ix]
    m = cl[ix].astype(np.float64)
    y = level_label(c, atr, rr, m, ends_of); mn = mny0[ix]; rw = raw0[ix]
    if DRY: y, mn, rw = fake(y, mn, sum(map(ord, name)))
    w_ = win[ix]; live = (w_ != "") & np.isfinite(y) & np.isfinite(mn)
    ry = np.full(len(ix), np.nan); rm = np.full(len(ix), np.nan)
    _, a = np.unique(dcode[ix][live], return_inverse=True); _, b = np.unique(cell[ix][live], return_inverse=True)
    ry[live] = twoway(y[live], a, b); rm[live] = twoway(mn[live], a, b)
    return dict(ix=ix, y=y, mn=mn, rw=rw, w=w_, live=live, ry=ry, rm=rm, a=arm[ix], c=ctl[ix], dc=dcode[ix], tk=tkA[ix], yr=yr[ix], bd=bd[ix])


def pair(S, A, B_, nb=2000, wins=("MINE", "VERIFY", "HOLDOUT"), extra=None):
    out = {}
    for wn in wins + (("DECISION",) if "DECISION" not in wins else ()):
        mw = S["live"] & (np.isin(S["w"], ("MINE", "VERIFY")) if wn == "DECISION" else (S["w"] == wn))
        if extra is not None: mw = mw & extra
        a_, b_ = mw & A, mw & B_
        if a_.sum() < 50 or b_.sum() < 50: out[wn] = {"n_arm": int(a_.sum()), "n_ctl": int(b_.sum())}; continue
        out[wn] = {"n_arm": int(a_.sum()), "n_ctl": int(b_.sum()), "P_up_arm_%": round(100 * float(S["y"][a_].mean()), 2), "P_up_ctl_%": round(100 * float(S["y"][b_].mean()), 2),
                   "diff": contrast(S["ry"], S["dc"], a_, b_, nb=nb), "money": contrast(S["rm"], S["dc"], a_, b_, nb=nb),
                   "M_arm_raw": round(float(S["mn"][a_].mean()), 3), "M_ctl_raw": round(float(S["mn"][b_].mean()), 3), "raw_arm": round(float(S["rw"][a_].mean()), 3),
                   "days_arm": int(len(np.unique(S["dc"][a_]))), "tickers_arm": int(len(np.unique(S["tk"][a_])))}
    return out


FIRST = SPEC["first_test_min_diff"]


def verdict(P):
    d = P.get("DECISION", {}); m_, v_ = P.get("MINE", {}), P.get("VERIFY", {})
    if "diff" not in m_ or "diff" not in v_ or "diff" not in d: return "NULL (too few rows)", True
    if m_["diff"]["est"] < FIRST: return "NULL (first-test STOP)", True
    df = d["diff"]; ok_n = d["days_arm"] >= 200 and d["tickers_arm"] >= 100
    both = m_["diff"]["est"] > 0 and v_["diff"]["est"] > 0
    if df["est"] >= 0.05 and df["block_bound"] > 0 and both and ok_n: return "SUPPORTED", False
    if df["est"] >= 0.025 and df["day_bound"] > 0: return "WEAK", False
    return "NULL", False


core = R.ev_core.to_numpy(bool); allonly = R.ev_allonly.to_numpy(bool); ctrl = R.ctrl.to_numpy(bool); slc = R.sl_core.to_numpy()
mcore = R.m_core.to_numpy(np.float64); mall = R.m_all.to_numpy(np.float64)
# H1 — a T9 / T5 cluster vs ordinary rows
S1 = run("H1", core, mcore, ctrl); P1 = pair(S1, S1["a"], S1["c"], nb=5000); v1, stop1 = verdict(P1)
RES["H1_cluster_sets_a_level"] = {"verdict": v1, "pairs": P1}; log("H1", v1, P1["DECISION"].get("diff"))
# H2 — inside T9 / T5 clusters: rising vs falling
S2 = S1
rise = core[S2["ix"]] & (slc[S2["ix"]] == 1); fall_ = core[S2["ix"]] & (slc[S2["ix"]] == -1)
P2 = pair(S2, rise, fall_, nb=5000); v2, stop2 = verdict(P2)
RES["H2_rising_vs_falling"] = {"verdict": v2, "pairs": P2, "flat_events": int((core & (slc == 0)).sum())}; log("H2", v2, P2["DECISION"].get("diff"))
# H3 — events that only appear when the inside bars are added, vs ordinary rows
S3 = run("H3", allonly, mall, ctrl); P3 = pair(S3, S3["a"], S3["c"], nb=5000); v3, stop3 = verdict(P3)
RES["H3_inside_bars_add"] = {"verdict": v3, "pairs": P3}; log("H3", v3, P3["DECISION"].get("diff"))
RES["first_test_min_diff"] = FIRST

# descriptive: every pair of the tests above split by price band and by era; direction of the money; code subsets; the other side
DESC = {}
for nm, S, A_, B_ in (("H1", S1, S1["a"], S1["c"]), ("H2", S2, rise, fall_), ("H3", S3, S3["a"], S3["c"])):
    DESC[nm] = {"by_band": {k_: pair(S, A_, B_, nb=500, wins=("MINE", "VERIFY"), extra=(S["bd"] == i)) for i, k_ in enumerate(("<21", "21-89", ">=89"))},
                "by_era": {k_: pair(S, A_, B_, nb=500, wins=("MINE", "VERIFY"), extra=((S["yr"] >= lo_) & (S["yr"] <= hi_))) for k_, lo_, hi_ in (("2004-07", 2004, 2007), ("2008-12", 2008, 2012), ("2013-17", 2013, 2017), ("2018-21", 2018, 2021), ("2022-26", 2022, 2026))}}
RES["by_band"] = {k_: {b_: {w_: {"n_arm": v_.get("n_arm"), "diff": v_.get("diff", {}).get("est"), "money": v_.get("money", {}).get("est")} for w_, v_ in p_.items() if w_ in ("MINE", "VERIFY", "DECISION")} for b_, p_ in d_["by_band"].items()} for k_, d_ in DESC.items()}
RES["by_era"] = {k_: {e_: {w_: {"n_arm": v_.get("n_arm"), "diff": v_.get("diff", {}).get("est"), "money": v_.get("money", {}).get("est")} for w_, v_ in p_.items() if w_ in ("DECISION",)} for e_, p_ in d_["by_era"].items()} for k_, d_ in DESC.items()}
fin = lambda S, m_: round(100 * float(np.isfinite(S["y"][m_]).mean()), 1)
RES["resolution"] = {"note": "share of rows whose 20-bar outcome resolved (touched a barrier), by arm", "H1_arm_%": fin(S1, S1["a"]), "ctrl_%": fin(S1, S1["c"]), "H2_rising_%": fin(S1, rise), "H2_falling_%": fin(S1, fall_),
                     "H3_arm_%": fin(S3, S3["a"]), "H3_ctrl_%": fin(S3, S3["c"])}
# descriptive: the cluster against ordinary CODE bars (the code bar itself is not the cluster) and the mean offset d of each arm
codectl = R.codectl.to_numpy(bool); Sc = run("H1b", core, mcore, codectl); RES["H1b_cluster_vs_ordinary_code_bar"] = pair(Sc, Sc["a"], Sc["c"], nb=2000)
d_off = (cl - mcore) / (atr[row])
RES["offset_d_ATR_mean"] = {"core_events": round(float(np.nanmean(d_off[core])), 3), "rising": round(float(np.nanmean(d_off[core & (slc == 1)])), 3), "falling": round(float(np.nanmean(d_off[core & (slc == -1)])), 3)}
RES["holdout_note"] = "2022-26 is reported, not decisive (the verdict reads MINE + VERIFY)"
RES["final"] = {"H1_cluster_sets_a_level": {"verdict": v1}, "H2_rising_vs_falling": {"verdict": v2}, "H3_inside_bars_add": {"verdict": v3}}
RES["twoway_convergence"] = {"fits": len(TW), "max_sweeps": max(x["sweeps"] for x in TW), "worst_max_abs_day_mean": max(x["max_abs_day_mean"] for x in TW)}
RES["runtime_s"] = round(time.time() - t0)
json.dump(RES, open(f"{H}/RESULT_DRY.json" if DRY else f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps(RES["final"], indent=1)); log("done")
