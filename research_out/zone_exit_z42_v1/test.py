"""ZONE_EXIT_Z42_V1 — the sealed test (rows = Z4 / Z2 bars; ZONE = [low, high] of the signal bar; helpers windows_of / twoway / blocks / contrast / fake copied unchanged from the reviewed studies). usage (repo root):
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
def zone_exit(c, h, l, rows, ends_of):
    """first close above the signal bar's high (+1) or below its low (-1) in t+1..t+20; returns side, exit offset q, and 1.0 if the next 3 closes after the exit
    include one back inside the zone (false break)."""
    n_ = len(rows); side = np.zeros(n_, np.int8); q_ = np.zeros(n_, np.int16); fb = np.zeros(n_, np.int8)
    for i in range(n_):
        t = rows[i]; end = min(t + 21, ends_of[t]); hi = h[t]; lo = l[t]
        for q in range(t + 1, end):
            if c[q] > hi: side[i] = 1; q_[i] = q - t; break
            if c[q] < lo: side[i] = -1; q_[i] = q - t; break
        if side[i] != 0:
            e = t + q_[i]
            for r in range(e + 1, min(e + 4, ends_of[t])):
                if (side[i] == 1 and c[r] <= hi) or (side[i] == -1 and c[r] >= lo): fb[i] = 1; break
    return side, q_, fb


def windows_of(rows):
    w = np.full(len(rows), "", dtype=object)
    for name in ("MINE", "VERIFY"):                      # no HOLDOUT window here (EDGE history ends 2021-12-31)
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
h_ = bk.h; l_ = bk.l
side, qx, fb = zone_exit(c, h_, l_, row, ends_of)
exit_row = np.where(side != 0, row + qx.astype(np.int64), -1)
win = windows_of(row); dA = D[row]; dcode = pd.factorize(pd.Series(dA), sort=True)[0]; yr = pd.Series(dA).str[:4].astype(int).to_numpy(); tkA = tk[row]
aq = np.searchsorted(bk.qs, bk.atrp[row]); bd = bk.band[row]
cell = (((((((yr - 2000) * 5 + aq) * 3 + bd) * 5 + R.pbk.to_numpy().astype(int)) * 5 + R.rbk.to_numpy().astype(int)) * 5 + R.wbk.to_numpy().astype(int)) * 5 + R.cbk.to_numpy().astype(int)) * 2 + (R.code.to_numpy() == 4).astype(int)
ea = R.edgeA.to_numpy(bool); code = R.code.to_numpy()
log("rows", nR, "| exits found %", round(100 * float((side != 0).mean()), 1), "| by window", {w_: int((win == w_).sum()) for w_ in ("MINE", "VERIFY")})
RES = {"study": "ZONE_EXIT_Z42_V1", "seal": SEAL, "alpha": ALPHA, "rows": int(nR)}
y_ = np.where(side == 1, 1.0, np.where(side == -1, 0.0, np.nan)); mn_ = np.full(nR, np.nan)
ok_exit = (exit_row >= 0); mn_[ok_exit] = np.where(bk.ok[exit_row[ok_exit]], M2[exit_row[ok_exit]], np.nan)   # M of the trade entered at the open after the exit bar
rw_ = np.full(nR, np.nan); rw_[ok_exit] = R2[exit_row[ok_exit]]
if DRY: y_, mn_, rw_ = fake(y_, mn_, 11)
# H1: direction of the exit (label by event bar, window by event row)
live1 = (win != "") & np.isfinite(y_)
ry = np.full(nR, np.nan); _, a1 = np.unique(dcode[live1], return_inverse=True); _, b1 = np.unique(cell[live1], return_inverse=True); ry[live1] = twoway(y_[live1], a1, b1)
# H2: money of the entry after an UP exit (day = the exit date, window = the exit row's own 60-bar horizon)
up = (side == 1) & np.isfinite(mn_)
dx = np.where(up, D[np.maximum(exit_row, 0)], ""); win2 = np.full(nR, "", dtype=object)
if up.any(): win2[up] = windows_of(exit_row[up])
dcode2 = np.zeros(nR, np.int64); dcode2[up] = pd.factorize(pd.Series(dx[up]), sort=True)[0]
live2 = up & (win2 != "")
rm = np.full(nR, np.nan); _, a2 = np.unique(dcode2[live2], return_inverse=True); _, b2 = np.unique(cell[live2], return_inverse=True); rm[live2] = twoway(mn_[live2], a2, b2)
FIRST1, FIRST2 = SPEC["first_test_min_diff"], SPEC["first_test_min_money"]


def pair(live, wv, dc, ry_, A, B_, nb=2000, wins=("MINE", "VERIFY"), extra=None, y=None, mn=None):
    out = {}
    for wn in wins + ("DECISION",):
        mw = live & (np.isin(wv, ("MINE", "VERIFY")) if wn == "DECISION" else (wv == wn))
        if extra is not None: mw = mw & extra
        a_, b_ = mw & A, mw & B_
        if a_.sum() < 50 or b_.sum() < 50: out[wn] = {"n_arm": int(a_.sum()), "n_ctl": int(b_.sum())}; continue
        out[wn] = {"n_arm": int(a_.sum()), "n_ctl": int(b_.sum()), "mean_arm": round(float(y[a_].mean()), 4), "mean_ctl": round(float(y[b_].mean()), 4), "diff": contrast(ry_, dc, a_, b_, nb=nb),
                   "days_arm": int(len(np.unique(dc[a_]))), "tickers_arm": int(len(np.unique(tkA[a_])))}
    return out


def verdict(P, first, bar):
    d = P.get("DECISION", {}); m_, v_ = P.get("MINE", {}), P.get("VERIFY", {})
    if "diff" not in m_ or "diff" not in v_ or "diff" not in d: return "NULL (too few rows)"
    if m_["diff"]["est"] < first: return "NULL (first-test STOP)"
    df = d["diff"]; ok_n = d["days_arm"] >= 200 and d["tickers_arm"] >= 100; both = m_["diff"]["est"] > 0 and v_["diff"]["est"] > 0
    if df["est"] >= bar and df["block_bound"] > 0 and both and ok_n: return "SUPPORTED"
    if df["est"] >= bar / 2 and df["day_bound"] > 0: return "WEAK"
    return "NULL"


ctl = ~ea
P1 = pair(live1, win, dcode, ry, ea, ctl, nb=5000, y=y_); v1 = verdict(P1, FIRST1, 0.05); RES["H1_edgeA_zone_exits_up_more"] = {"verdict": v1, "pairs": P1}; log("H1", v1, P1["DECISION"].get("diff"))
P2 = pair(live2, win2, dcode2, rm, ea, ctl, nb=5000, y=mn_); v2 = verdict(P2, FIRST2, 0.19); RES["H2_up_exit_entry_pays"] = {"verdict": v2, "pairs": P2}; log("H2", v2, P2["DECISION"].get("diff"))
RES["first_test_min_diff"] = FIRST1; RES["first_test_min_money"] = FIRST2
# descriptive
ex = side != 0
RES["exit_profile"] = {nm: {"exits_%": round(100 * float(ex[m_].mean()), 1), "up_exit_share_%": round(100 * float((side[m_ & ex] == 1).mean()), 1), "exit_in_1_bar_%": round(100 * float((qx[m_ & ex] == 1).mean()), 1),
                            "median_bars_to_exit": float(np.median(qx[m_ & ex])), "false_break_up_%": round(100 * float(fb[m_ & (side == 1)].mean()), 1), "false_break_down_%": round(100 * float(fb[m_ & (side == -1)].mean()), 1)}
                       for nm, m_ in (("edgeA", ea & (win != "")), ("ordinary", ~ea & (win != "")), ("edgeA Z4", ea & (code == 4) & (win != "")), ("edgeA Z2", ea & (code == 2) & (win != "")), ("ordinary Z4", ~ea & (code == 4) & (win != "")), ("ordinary Z2", ~ea & (code == 2) & (win != "")))}
for nm, cd in (("Z4", 4), ("Z2", 2)):
    RES[f"H1_{nm}_only"] = pair(live1, win, dcode, ry, ea & (code == cd), ctl & (code == cd), nb=1000, y=y_)
    RES[f"H2_{nm}_only"] = pair(live2, win2, dcode2, rm, ea & (code == cd), ctl & (code == cd), nb=1000, y=mn_)
dn = (side == -1) & np.isfinite(mn_); RES["down_exit_entry_money_(long after a DOWN exit, descriptive)"] = {w_: {"edgeA_M": round(float(mn_[dn & ea & (win == w_)].mean()), 3), "edgeA_n": int((dn & ea & (win == w_)).sum()), "ordinary_M": round(float(mn_[dn & ~ea & (win == w_)].mean()), 3)} for w_ in ("MINE", "VERIFY")}
RES["by_band_H1"] = {b_: {w_: {"n_arm": v_.get("n_arm"), "diff": v_.get("diff", {}).get("est")} for w_, v_ in pair(live1, win, dcode, ry, ea, ctl, nb=300, extra=(bd == i), y=y_).items() if w_ == "DECISION"} for i, b_ in enumerate(("<21", "21-89", ">=89"))}
RES["by_era_H1"] = {e_: pair(live1, win, dcode, ry, ea, ctl, nb=300, extra=((yr >= lo_) & (yr <= hi_)), y=y_).get("DECISION", {}).get("diff", {}).get("est") for e_, lo_, hi_ in (("2004-07", 2004, 2007), ("2008-12", 2008, 2012), ("2013-17", 2013, 2017), ("2018-21", 2018, 2021))}
RES["holdout_note"] = "EDGE history ends 2021-12-31: no 2022-26 window in this study"
RES["final"] = {"H1_edgeA_zone_exits_up_more": {"verdict": v1}, "H2_up_exit_entry_pays": {"verdict": v2}}
RES["twoway_convergence"] = {"fits": len(TW), "max_sweeps": max(x["sweeps"] for x in TW), "worst_max_abs_day_mean": max(x["max_abs_day_mean"] for x in TW)}
RES["runtime_s"] = round(time.time() - t0)
json.dump(RES, open(f"{H}/RESULT_DRY.json" if DRY else f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps(RES["final"], indent=1)); log("done")
