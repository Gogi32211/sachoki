"""EDGE_OP_V1 — the sealed test (one hypothesis). usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/edge_op_v1/test.py <seal16>
RA_DRY=1 → every outcome is replaced by seeded noise (rehearsal, writes RESULT_DRY.json).
Outcome: Book21 market excess M of the fire (entry next open, Book exit; minus the same-day mean of all ok rows), percent.
Residual: exactly as in the reviewed research_out/edge_booster_v1/test.py — on (fire, setup) pairs, M minus additive effects of the pair's (setup, day) group (groups of one pair
dropped) and of year x ATR quintile x price band x window; a fire's residual = the mean over its pairs. ALL fires of the window enter the fit, with or without an OP.
Arms: TOP = OP tercile 2, BOT = OP tercile 0 (terciles of the day's liquid cross-section, research_out/edge_op_v1/features.py).
Order of work: MINE first test → if it fails: STOP, RESULT is written and NO VERIFY / HOLDOUT number is computed. Otherwise VERIFY once, HOLDOUT, 40 placebo draws, descriptive.
twoway / blocks / contrast / fire_resid are copied without a change from research_out/edge_booster_v1/test.py."""
import os, sys, json, hashlib, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO); HB = f"{RO}/edge_booster_v1"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DRY = os.environ.get("RA_DRY") == "1"; SFX = "_DRY" if DRY else ""
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; SEED = SPEC["seed"]; N_PLACEBO = SPEC["controls_n_placebo"]; FT = SPEC["first_test_numbers"]; BAR = SPEC["bar_numbers"]
for f_, h_ in SPEC["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
bk = Book21(first="2004-01-02", last="2026-10-28"); M2 = bk.market_excess(); D = bk.D.astype(str); tk = bk.tk
RA = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row", "sym", "d"]); rowA = RA.row.to_numpy(np.int64); nR = len(RA)
assert (D[rowA] == RA.d.to_numpy()).all() and (bk.B.sym.to_numpy()[rowA].astype(str) == RA.sym.to_numpy()).all(), "rows.parquet does not match the frame"
MA = np.where(bk.ok[rowA], M2[rowA], np.nan)
if DRY: MA = np.where(np.isfinite(MA), np.random.default_rng(3).normal(0.3, 12.0, nR), np.nan)
dcodeA = pd.factorize(pd.Series(D[rowA]), sort=True)[0].astype(np.int64); ND = int(dcodeA.max()) + 1; yrA = pd.Series(D[rowA]).str[:4].astype(int).to_numpy()
tcodeA = pd.factorize(pd.Series(tk[rowA]))[0].astype(np.int64); NT = int(tcodeA.max()) + 1
F = pd.read_parquet(f"{HB}/data/fires.parquet"); pos = F.pos.to_numpy(np.int64); nF = len(F); assert (rowA[pos] == F.row.to_numpy()).all() and (RA.d.to_numpy()[pos] == F.d.to_numpy()).all()
row = rowA[pos]; dcode = dcodeA[pos]; yr = yrA[pos]; tcode = tcodeA[pos]; MF = MA[pos]
aqA = np.searchsorted(bk.qs, bk.atrp[rowA]).astype(np.int64); aq = aqA[pos]; bd = bk.band[row].astype(np.int64)
win = np.full(nF, "", dtype=object); wix = np.zeros(nF, np.int64)
for k_, name in enumerate(("MINE", "VERIFY", "HOLDOUT")): m_ = bk.in_window(row, *W[name]); win[m_] = name; wix[m_] = k_ + 1
cellb = (((yr - 2000) * 6 + aq) * 3 + bd) * 4 + wix
PRS = pd.read_parquet(f"{HB}/data/pairs.parquet"); pf = PRS.fire.to_numpy(np.int64); psu = PRS.setup.to_numpy(np.int64)
OP = pd.read_parquet(f"{H}/data/op.parquet"); assert (F.sym.to_numpy()[OP.fire.to_numpy()] == OP.sym.to_numpy()).all() and (F.d.to_numpy()[OP.fire.to_numpy()] == OP.d.to_numpy()).all()
terc = np.full(nF, -1, np.int64); terc[OP.fire.to_numpy()] = OP.terc.to_numpy(); tsec = np.full(nF, -1, np.int64); tsec[OP.fire.to_numpy()] = OP.terc_sec.to_numpy()
opv = np.full(nF, np.nan); opv[OP.fire.to_numpy()] = OP.opv.to_numpy()
Z = np.load(f"{HB}/data/inc.npz"); NAMES = json.load(open(f"{HB}/data/atoms.json")); jr = NAMES.index("C:rs=1"); rs1 = np.zeros(nF, bool); rs1[Z["idx"][Z["indptr"][jr]:Z["indptr"][jr + 1]]] = True; del Z
log("fires", nF, "| by window", {w_: int((win == w_).sum()) for w_ in ("MINE", "VERIFY", "HOLDOUT")}, "| with OP", int((terc >= 0).sum()), "| DRY" if DRY else "")
del bk, M2, D; gc.collect()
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


def fire_resid(y, cb=cellb, sel=None):
    """y: outcome per fire (nan = unknown). → residual per fire (nan when the fire has no pair in a (setup, day) group of >= 2 pairs)."""
    lv = (win != "") & np.isfinite(y)
    if sel is not None: lv &= sel
    pm = lv[pf]; f_ = pf[pm]; _, a = np.unique(psu[pm] * ND + dcode[f_], return_inverse=True)
    k2 = np.bincount(a)[a] >= 2; f_ = f_[k2]; _, a = np.unique(a[k2], return_inverse=True); _, b = np.unique(cb[f_], return_inverse=True)
    rp = twoway(y[f_], a, b); S_ = np.bincount(f_, rp, nF); C_ = np.bincount(f_, minlength=nF); out = np.full(nF, np.nan); m = C_ > 0; out[m] = S_[m] / C_[m]
    return out


dm_ = lambda rf, a_, b_: float(rf[a_].mean() - rf[b_].mean()) if a_.sum() >= 50 and b_.sum() >= 50 else float("nan")


def arms(rf, wn, t_=None, extra=None):
    t_ = terc if t_ is None else t_; lw = np.isfinite(rf) & (win == wn)
    if extra is not None: lw = lw & extra
    return lw & (t_ == 2), lw & (t_ == 0)


RF = fire_resid(MF); fin = np.isfinite(RF)
RES = {"study": "EDGE_OP_V1", "seal": SEAL, "alpha": ALPHA, "fires": int(nF)}
# ───────────────────────── first test (MINE only)
t_, b_ = arms(RF, "MINE"); mine_est = dm_(RF, t_, b_); my = {str(int(y_)): round(dm_(RF, t_ & (yr == y_), b_ & (yr == y_)), 3) for y_ in np.unique(yr[win == "MINE"])}
pos_years = int(sum(v > 0 for v in my.values() if np.isfinite(v))); stop = bool(not (mine_est >= FT["min_diff"] and pos_years >= FT["min_positive_years"]))
RES["first_test"] = {"MINE_top_minus_bot_pp": round(mine_est, 4), "n_top": int(t_.sum()), "n_bot": int(b_.sum()), "by_year": my, "positive_years": pos_years, "STOP": stop,
                     "raw_M_top": round(float(MF[t_].mean()), 3), "raw_M_bot": round(float(MF[b_].mean()), 3)}
if DRY and os.environ.get("RA_DRY_LOOSE") == "1": stop = False                                           # rehearsal only: lets noise through so that the VERIFY path is exercised too
log("FIRST TEST MINE top − bot", round(mine_est, 4), "| years", my, "| STOP" if stop else "| pass")
if stop:
    RES["final"] = {"H1": {"verdict": "STOP — H1 NOT TESTED (first test: MINE top − bot %.3f, positive years %d of %d; the first test has about even odds of stopping a true +0.15..+0.20, so this is not a NULL)" % (mine_est, pos_years, len(my))}}
    json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False, default=str); log("STOP — no VERIFY / HOLDOUT number was computed"); sys.exit(0)

# ───────────────────────── H1: VERIFY once, HOLDOUT
H1 = {}
for wn in ("MINE", "VERIFY", "HOLDOUT"):
    t_, b_ = arms(RF, wn); lw = fin & (win == wn); mid = lw & (terc == 1); non = lw & (terc == -1)
    c_ = contrast(RF, dcode, t_, b_, nb=5000)
    c_.update({"raw_M_top": round(float(MF[t_].mean()), 3), "raw_M_mid": round(float(MF[mid].mean()), 3), "raw_M_bot": round(float(MF[b_].mean()), 3), "raw_M_no_OP": round(float(MF[non].mean()), 3),
               "resid_top": round(float(RF[t_].mean()), 3), "resid_mid": round(float(RF[mid].mean()), 3), "resid_bot": round(float(RF[b_].mean()), 3), "resid_no_OP": round(float(RF[non].mean()), 3), "n_no_OP": int(non.sum()),
               "median_resid_top": round(float(np.median(RF[t_])), 3), "median_resid_bot": round(float(np.median(RF[b_])), 3),
               "days_top": int(len(np.unique(dcode[t_]))), "days_bot": int(len(np.unique(dcode[b_]))), "tickers_top": int(len(np.unique(tcode[t_]))), "tickers_bot": int(len(np.unique(tcode[b_])))})
    H1[wn] = c_; log("REAL", wn, "top − bot", c_.get("est"), "| block bound", c_.get("block_bound"), "| n", c_["n_top"], c_["n_bot"])
RES["H1"] = H1
json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False, default=str)

# PLACEBO x N: the same contrast on outcomes moved between tickers — fire (ticker i, day d) gets the outcome of (p(i), d) from ALL liquid rows; p = a random bijection without fixed
# points of the year's tickers inside blocks of 20 tickers of the same volatility class and similar row count (edge_booster_v1, reviewed). The OP terciles stay with the fire.
keyA = tcodeA * ND + dcodeA; assert len(np.unique(keyA)) == nR; oA = np.argsort(keyA); ksA = keyA[oA]; yv = np.unique(yrA); yi = np.searchsorted(yv, yr)
YIDS = []
for yy in yv:
    m_ = yrA == yy; ids, inv, cnt = np.unique(tcodeA[m_], return_inverse=True, return_counts=True); med = np.round(np.bincount(inv, aqA[m_]) / cnt); YIDS.append(ids[np.lexsort((-cnt, med))])
PL = []
for q in range(N_PLACEBO):
    rng = np.random.default_rng(SEED + 1000 + q); PT = np.tile(np.arange(NT, dtype=np.int64), (len(yv), 1))
    for k_, yy in enumerate(yv):
        ids = YIDS[k_]
        for a_ in range(0, len(ids), 20):
            blk = ids[a_:a_ + 20]
            if len(blk) > 1:
                while True:
                    sh = rng.permutation(blk)
                    if (sh != blk).all(): break
                PT[k_, blk] = sh
    qk = PT[yi, tcode] * ND + dcode; ix = np.minimum(np.searchsorted(ksA, qk), nR - 1); Yp = np.where(ksA[ix] == qk, MA[oA[ix]], np.nan); rfp = fire_resid(Yp)
    rec = {"draw": q, "coverage_%": round(100 * float(np.isfinite(Yp[win != ""]).sum() / max(np.isfinite(MF[win != ""]).sum(), 1)), 1)}
    for wn in ("MINE", "VERIFY", "HOLDOUT"): rec[wn] = round(dm_(rfp, *arms(rfp, wn)), 4)
    PL.append(rec)
pv = np.array([x["VERIFY"] for x in PL if np.isfinite(x["VERIFY"])]); real_v = H1["VERIFY"].get("est", float("nan"))
RES["placebo"] = ({"draws": len(PL), "usable": int(len(pv)), "VERIFY_p95": float("inf"), "note": "fewer than 20 usable draws: the bar cannot be met", "all": PL} if len(pv) < 20 else
                  {"draws": len(PL), "usable": int(len(pv)), "VERIFY_mean": round(float(pv.mean()), 4), "VERIFY_sd": round(float(pv.std(ddof=1)), 4), "VERIFY_p95": round(float(np.percentile(pv, 95)), 4), "VERIFY_max": round(float(pv.max()), 4),
                   "MINE_mean": round(float(np.nanmean([x["MINE"] for x in PL])), 4), "p_value_real_vs_placebo": round(float((1 + (pv >= real_v).sum()) / (len(pv) + 1)), 4), "all": PL})
v_, h_ = H1["VERIFY"], H1["HOLDOUT"]; sec_v = dm_(RF, *arms(RF, "VERIFY", t_=tsec))                        # pre-seal review: the sector-neutral contrast must keep the sign
RES["sector_neutral_VERIFY_top_minus_bot"] = round(sec_v, 4)
if "est" not in v_: vd = "FAIL (too few rows)"
elif (v_["est"] >= BAR["candidate"] and v_["block_bound"] > 0 and h_.get("est", -1) > 0 and min(v_["days_top"], v_["days_bot"]) >= 200 and min(v_["tickers_top"], v_["tickers_bot"]) >= 100
      and v_["est"] > RES["placebo"]["VERIFY_p95"] and sec_v > 0): vd = "FORWARD_CANDIDATE (the bar is met; the factor was noticed post hoc on these years, so only a forward read can confirm it)"
elif v_["est"] >= BAR["weak"] and v_["day_bound"] > 0 and v_["est"] > RES["placebo"]["VERIFY_p95"]: vd = "WEAK"   # the tercile is a firm trait: only the placebo carries firm-level noise (pre-seal review)
else: vd = "NULL"
RES["final"] = {"H1": {"verdict": vd, "VERIFY_top_minus_bot_pp": v_.get("est"), "block_bound": v_.get("block_bound"), "HOLDOUT": h_.get("est"), "placebo_p95": RES["placebo"]["VERIFY_p95"], "sector_neutral_VERIFY": round(sec_v, 4)}}
log("VERDICT", vd, "| placebo VERIFY mean / p95 / max", RES["placebo"].get("VERIFY_mean"), RES["placebo"]["VERIFY_p95"], RES["placebo"].get("VERIFY_max"))
json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False, default=str)

# ───────────────────────── descriptive (no verdict)
DS = {}; oos = (win == "VERIFY") | (win == "HOLDOUT"); T_ = fin & (terc == 2); B_ = fin & (terc == 0)
DS["by_year_top_minus_bot"] = {str(int(y_)): round(dm_(RF, T_ & (yr == y_) & oos, B_ & (yr == y_) & oos), 3) for y_ in np.unique(yr[oos])}
DS["by_price_band"] = {wn: {str(int(b2)): round(dm_(RF, *arms(RF, wn, extra=(bd == b2))), 3) for b2 in np.unique(bd)} for wn in ("VERIFY", "HOLDOUT")}
DS["sector_neutral_terciles (today's sector map, not point in time)"] = {wn: {"top_minus_bot": round(dm_(RF, *arms(RF, wn, t_=tsec)), 3), "n_top": int(arms(RF, wn, t_=tsec)[0].sum()), "n_bot": int(arms(RF, wn, t_=tsec)[1].sum())} for wn in ("MINE", "VERIFY", "HOLDOUT")}
rf_rs = fire_resid(MF, cb=cellb * 2 + rs1.astype(np.int64))
DS["above_RS (RS intact added to the cell)"] = {wn: round(dm_(rf_rs, *arms(rf_rs, wn)), 3) for wn in ("MINE", "VERIFY", "HOLDOUT")}
DS["inside_RS_intact_fires / inside_RS_broken_fires"] = {wn: [round(dm_(RF, *arms(RF, wn, extra=rs1)), 3), round(dm_(RF, *arms(RF, wn, extra=~rs1)), 3)] for wn in ("MINE", "VERIFY", "HOLDOUT")}
DS["RS_intact_share_%: top / bot"] = {wn: [round(100 * float(rs1[arms(RF, wn)[0]].mean()), 1), round(100 * float(rs1[arms(RF, wn)[1]].mean()), 1)] for wn in ("VERIFY", "HOLDOUT")}
neg = np.isfinite(opv) & (opv < 0); posv = np.isfinite(opv) & (opv >= 0)
DS["loss_makers (OP < 0) minus profitable"] = {wn: {"diff": round(dm_(RF, fin & (win == wn) & neg, fin & (win == wn) & posv), 3), "n_loss": int((fin & (win == wn) & neg).sum())} for wn in ("MINE", "VERIFY", "HOLDOUT")}
tv, _ = arms(RF, "VERIFY"); top20 = pd.Series(tcode[tv]).value_counts().index[:20].to_numpy(); keep_ = ~np.isin(tcode, top20)
DS["VERIFY_without_the_20_most_frequent_top_tickers"] = round(dm_(RF, *arms(RF, "VERIFY", extra=keep_)), 3)
DS["ATR_quintile_mean: top / bot (VERIFY)"] = [round(float(aq[arms(RF, "VERIFY")[0]].mean()), 2), round(float(aq[arms(RF, "VERIFY")[1]].mean()), 2)]
RES["descriptive"] = DS
RES["twoway_convergence"] = {"fits": len(TW), "max_sweeps": max(x["sweeps"] for x in TW), "worst_max_abs_day_mean": max(x["max_abs_day_mean"] for x in TW)}; RES["runtime_s"] = round(time.time() - t0)
json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False, default=str); log("done")
