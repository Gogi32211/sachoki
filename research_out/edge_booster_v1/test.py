"""EDGE_BOOSTER_V1 — the sealed test. Two stages, one seal:
  test.py <seal16> mine     MINE (2004-12) only: picks the helper and the harmer signals, writes data/frozen.json. No VERIFY / HOLDOUT number is computed or printed.
  (between the stages: the definition of every frozen signal is read in the code and data/audit.json is written — rules in spec.json "audit"; both files are committed)
  test.py <seal16> verify   re-derives the same lists (asserted), applies the audit drops, reads VERIFY once, HOLDOUT, the placebo draws and the descriptive tables → RESULT.json
RA_DRY=1 → every outcome is replaced by seeded noise (rehearsal; files get the suffix _DRY and no audit is needed).
Outcome: Book21 market excess M of the fire (entry next open, Book exit; minus the same-day mean of all ok rows), in percent.
Residual: on (fire, setup) pairs, M minus additive effects of (a) the pair's (setup, day) group — groups with one pair are dropped — and (b) year x ATR quintile x price band;
a fire's residual = the mean over its pairs. So a signal is compared with the fires of the same setup on the same day, at matched volatility and price.
Helpers twoway / blocks / contrast are copied without a change from the reviewed research_out/up_combo_mine_v1/test.py."""
import os, sys, json, hashlib, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
MODE = sys.argv[2]; assert MODE in ("mine", "verify")
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DRY = os.environ.get("RA_DRY") == "1"; SFX = "_DRY" if DRY else ""
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; SEED = SPEC["seed"]; P = SPEC["mining"]
MIN_N, MIN_HALF, N_PICK, TAIL, N_PLACEBO = P["min_events"], P["min_half"], P["n_pick"], SPEC["score"]["tail_share"], SPEC["controls_n_placebo"]
for f_, h_ in SPEC["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
bk = Book21(first="2004-01-02", last="2026-10-28"); M2 = bk.market_excess(); D = bk.D.astype(str); tk = bk.tk
RA = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row", "sym", "d"]); rowA = RA.row.to_numpy(np.int64); nR = len(RA)
assert (D[rowA] == RA.d.to_numpy()).all() and (bk.B.sym.to_numpy()[rowA].astype(str) == RA.sym.to_numpy()).all(), "rows.parquet does not match the frame"
MA = np.where(bk.ok[rowA], M2[rowA], np.nan)                                                          # outcome of every liquid row (the fires use theirs; the placebo borrows another ticker's)
if DRY: MA = np.where(np.isfinite(MA), np.random.default_rng(3).normal(0.3, 12.0, nR), np.nan)
dcodeA = pd.factorize(pd.Series(D[rowA]), sort=True)[0].astype(np.int64); ND = int(dcodeA.max()) + 1; yrA = pd.Series(D[rowA]).str[:4].astype(int).to_numpy()
tcodeA = pd.factorize(pd.Series(tk[rowA]))[0].astype(np.int64); NT = int(tcodeA.max()) + 1
F = pd.read_parquet(f"{H}/data/fires.parquet"); pos = F.pos.to_numpy(np.int64); nF = len(F); assert (rowA[pos] == F.row.to_numpy()).all() and (RA.d.to_numpy()[pos] == F.d.to_numpy()).all()
row = rowA[pos]; dcode = dcodeA[pos]; yr = yrA[pos]; tcode = tcodeA[pos]; MF = MA[pos]
aqA = np.searchsorted(bk.qs, bk.atrp[rowA]).astype(np.int64); aq = aqA[pos]; bd = bk.band[row].astype(np.int64)
win = np.full(nF, "", dtype=object); wix = np.zeros(nF, np.int64)
for k_, name in enumerate(("MINE", "VERIFY", "HOLDOUT")): m_ = bk.in_window(row, *W[name]); win[m_] = name; wix[m_] = k_ + 1
cellb = (((yr - 2000) * 6 + aq) * 3 + bd) * 4 + wix                                                   # pre-seal review: the window is part of the cell (2021 holds VERIFY and HOLDOUT fires)
PRS = pd.read_parquet(f"{H}/data/pairs.parquet"); pf = PRS.fire.to_numpy(np.int64); psu = PRS.setup.to_numpy(np.int64); SETUPS = json.load(open(f"{H}/data/setups.json"))
Z = np.load(f"{H}/data/inc.npz"); IP = Z["indptr"]; IX = Z["idx"]; NAMES = json.load(open(f"{H}/data/atoms.json")); NA = len(NAMES)
log("fires", nF, "| outcome known", int(np.isfinite(MF).sum()), "| by window", {w_: int((win == w_).sum()) for w_ in ("MINE", "VERIFY", "HOLDOUT")}, "| atoms", NA, "| mode", MODE, "| DRY" if DRY else "")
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


def mine_lists(rf):
    """MINE fires only. → helpers, harmers (lists of dicts), number of atoms with a statistic, positions of the MINE fires used."""
    pm = np.flatnonzero(np.isfinite(rf) & (win == "MINE")); N = len(pm); mi = np.full(nF, -1, np.int64); mi[pm] = np.arange(N)
    r = rf[pm] - rf[pm].mean(); _, dm = np.unique(dcode[pm], return_inverse=True); NDm = int(dm.max()) + 1; h1 = yr[pm] <= 2008; S = []
    for j in range(NA):
        p = mi[IX[IP[j]:IP[j + 1]]]; p = p[p >= 0]; n = len(p)
        if n < MIN_N or N - n < MIN_N: continue
        x = r[p]; s = float(x.sum()); rss = float(np.sqrt((np.bincount(dm[p], x, NDm) ** 2).sum())); hh = h1[p]; n1 = int(hh.sum())
        if n1 < MIN_HALF or n - n1 < MIN_HALF or rss < 1e-6: continue
        S.append((s / rss, j, n, s / n + s / (N - n), float(x[hh].mean()), float(x[~hh].mean())))      # day-clustered t, atom, n, arm minus rest (r sums to 0), arm mean in each half

    def mask(j):
        bm = np.zeros(N, bool); p = mi[IX[IP[j]:IP[j + 1]]]; bm[p[p >= 0]] = True; return bm

    jac = lambda a_, b_: (a_ & b_).sum() / max((a_ | b_).sum(), 1)
    rec = lambda x: {"atom": NAMES[x[1]], "n_MINE": x[2], "effect_pp": round(x[3], 3), "t_day": round(x[0], 2), "arm_resid_2004-08": round(x[4], 3), "arm_resid_2009-12": round(x[5], 3)}
    helpers, hm, harmers, km = [], [], [], []
    for x in sorted([x for x in S if x[0] > 0 and x[4] > 0 and x[5] > 0], key=lambda x: -x[0]):
        bm = mask(x[1])
        if any(jac(bm, q) > 0.5 for q in hm): continue
        helpers.append(rec(x)); hm.append(bm)
        if len(helpers) >= N_PICK: break
    for x in sorted([x for x in S if x[0] < 0 and x[4] < 0 and x[5] < 0], key=lambda x: x[0]):
        bm = mask(x[1])
        if any(jac(bm, q) > 0.5 for q in km) or any(jac(~bm, q) > 0.5 and jac(bm, ~q) > 0.5 for q in hm): continue   # no near-copies, and not the complement of a chosen helper (both sides: pre-seal review)
        harmers.append(rec(x)); km.append(bm)
        if len(harmers) >= N_PICK: break
    return helpers, harmers, len(S), pm


def atom_t(rf, wn):
    """day-clustered t of every atom in one window (nan when on / off < MIN_N). Used only for the descriptive rank correlation MINE vs VERIFY."""
    pm = np.flatnonzero(np.isfinite(rf) & (win == wn)); N = len(pm); mi = np.full(nF, -1, np.int64); mi[pm] = np.arange(N)
    r = rf[pm] - rf[pm].mean(); _, dm = np.unique(dcode[pm], return_inverse=True); NDm = int(dm.max()) + 1; out = np.full(NA, np.nan)
    for j in range(NA):
        p = mi[IX[IP[j]:IP[j + 1]]]; p = p[p >= 0]; n = len(p)
        if n < MIN_N or N - n < MIN_N: continue
        x = r[p]; rss = float(np.sqrt((np.bincount(dm[p], x, NDm) ** 2).sum()))
        if rss > 1e-6: out[j] = float(x.sum()) / rss
    return out


def rank_rho(rf):
    a_, b_ = atom_t(rf, "MINE"), atom_t(rf, "VERIFY"); m = np.isfinite(a_) & np.isfinite(b_)
    return (round(float(pd.Series(a_[m]).corr(pd.Series(b_[m]), method="spearman")), 4), int(m.sum())) if m.sum() >= 30 else (float("nan"), int(m.sum()))


J_OF = {x: j for j, x in enumerate(NAMES)}
on = lambda nm: IX[IP[J_OF[nm]]:IP[J_OF[nm] + 1]]


def score_cuts(hp, hr, pm):
    """score = helpers on − harmers on; cuts from the MINE fires: the integers whose tails are closest to TAIL of the MINE fires."""
    sc = np.zeros(nF, np.int64)
    for nm in hp: sc[on(nm)] += 1
    for nm in hr: sc[on(nm)] -= 1
    v = np.unique(sc[pm]); assert len(v) >= 3, "the score has fewer than three values"
    c_hi = int(min(v[1:], key=lambda c_: abs(float((sc[pm] >= c_).mean()) - TAIL)))
    c_lo = int(min([c_ for c_ in v if c_ < c_hi], key=lambda c_: abs(float((sc[pm] <= c_).mean()) - TAIL)))
    return sc, c_hi, c_lo


dm_ = lambda rf, a_, b_: float(rf[a_].mean() - rf[b_].mean()) if a_.sum() >= 50 and b_.sum() >= 50 else float("nan")
arms = lambda rf, sc, c_hi, c_lo, wn: ((lambda lw: (lw & (sc >= c_hi), lw & (sc <= c_lo)))(np.isfinite(rf) & (win == wn)))

RF = fire_resid(MF); hp_, hr_, n_stat, PM = mine_lists(RF); HP = [x["atom"] for x in hp_]; HR = [x["atom"] for x in hr_]
log("REAL atoms with a statistic", n_stat, "| helpers", len(HP), "| harmers", len(HR), "| MINE fires used", len(PM))
MIN_LIST = SPEC["first_test_min_list"]
if MODE == "mine":
    FZ = {"study": "EDGE_BOOSTER_V1", "seal": SEAL, "atoms_with_a_statistic": n_stat, "MINE_fires_used": int(len(PM)), "helpers": hp_, "harmers": hr_, "STOP": bool(len(HP) < MIN_LIST or len(HR) < MIN_LIST)}
    if not FZ["STOP"]:
        sc, c_hi, c_lo = score_cuts(HP, HR, PM); t_, b_ = arms(RF, sc, c_hi, c_lo, "MINE")
        FZ.update({"c_hi": c_hi, "c_lo": c_lo, "MINE_in_sample": {"top_share_%": round(100 * float((sc[PM] >= c_hi).mean()), 1), "bot_share_%": round(100 * float((sc[PM] <= c_lo).mean()), 1), "top_minus_bot_pp (in sample, selected)": round(dm_(RF, t_, b_), 3)}})
    json.dump(FZ, open(f"{H}/data/frozen{SFX}.json", "w"), indent=1, ensure_ascii=False); print(json.dumps(FZ, indent=1, ensure_ascii=False)); log("mine stage done"); sys.exit(0)

# ───────────────────────── verify stage
FZ = json.load(open(f"{H}/data/frozen{SFX}.json")); assert FZ["seal"] == SEAL
assert [x["atom"] for x in FZ["helpers"]] == HP and [x["atom"] for x in FZ["harmers"]] == HR, "the re-derived lists differ from data/frozen.json"
DROP = {} if DRY else json.load(open(f"{H}/data/audit.json"))["dropped"]; assert set(DROP) <= set(HP + HR), "audit drops an atom that is not frozen"
HPa = [x for x in HP if x not in DROP]; HRa = [x for x in HR if x not in DROP]
if len(HPa) < MIN_LIST or len(HRa) < MIN_LIST:                                                         # the sealed first test: too few helpers or harmers (after the audit) → STOP, nothing is read
    json.dump({"study": "EDGE_BOOSTER_V1", "seal": SEAL, "helpers": FZ["helpers"], "harmers": FZ["harmers"], "audit_dropped": DROP, "final": {"H1": {"verdict": "STOP (first test: fewer than %d helpers or harmers)" % MIN_LIST}}},
              open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False); log("STOP"); sys.exit(0)
sc, c_hi, c_lo = score_cuts(HPa, HRa, PM)
TWOERA = set(json.load(open(__import__("analytics.paths", fromlist=["x"]).LAKE + "/atoms/atoms.json"))["two_era"])
RES = {"study": "EDGE_BOOSTER_V1", "seal": SEAL, "alpha": ALPHA, "fires": int(nF), "atoms": NA, "atoms_with_a_statistic": n_stat, "helpers": FZ["helpers"], "harmers": FZ["harmers"],
       "audit_dropped": DROP, "audit_sha256": None if DRY else hashlib.sha256(open(f"{H}/data/audit.json", "rb").read()).hexdigest()[:16],
       "helpers_used": HPa, "harmers_used": HRa, "two_era_marks_in_the_score": [x for x in HPa + HRa if x in TWOERA], "c_hi": c_hi, "c_lo": c_lo}
tkc = pd.factorize(pd.Series(tcode))[0]
H1 = {}
for wn in ("MINE", "VERIFY", "HOLDOUT"):
    t_, b_ = arms(RF, sc, c_hi, c_lo, wn); lw = np.isfinite(RF) & (win == wn); mid = lw & ~t_ & ~b_
    c_ = contrast(RF, dcode, t_, b_, nb=5000)
    c_.update({"top_share_%": round(100 * float(t_.sum() / max(lw.sum(), 1)), 1), "bot_share_%": round(100 * float(b_.sum() / max(lw.sum(), 1)), 1),
               "raw_M_top": round(float(MF[t_].mean()), 3), "raw_M_mid": round(float(MF[mid].mean()), 3) if mid.any() else None, "raw_M_bot": round(float(MF[b_].mean()), 3), "raw_M_all_fires": round(float(MF[lw].mean()), 3),
               "median_resid_top": round(float(np.median(RF[t_])), 3), "median_resid_bot": round(float(np.median(RF[b_])), 3),
               "days_top": int(len(np.unique(dcode[t_]))), "days_bot": int(len(np.unique(dcode[b_]))), "tickers_top": int(len(np.unique(tcode[t_]))), "tickers_bot": int(len(np.unique(tcode[b_])))})
    H1[wn] = c_; log("REAL", wn, "top − bot", c_.get("est"), "| block bound", c_.get("block_bound"), "| n", c_["n_top"], c_["n_bot"])
RES["H1"] = H1

# PLACEBO draws: the whole pipeline (residual → mine → score → cuts → read) on outcomes moved between tickers. Fire (ticker i, day d) gets the outcome of (p(i), d) taken from ALL
# liquid rows; p = a random bijection without fixed points of the year's tickers inside blocks of 20 tickers of the same volatility class (the ticker's mean ATR quintile that year,
# rounded) and similar row count (pre-seal review: the partner should be as volatile and as often liquid as the fire's own ticker). Day effects and the outcome's own serial and
# cross-sectional structure stay; the link between a ticker's signals and its outcome goes.
keyA = tcodeA * ND + dcodeA; assert len(np.unique(keyA)) == nR, "two liquid rows share (ticker, day)"; oA = np.argsort(keyA); ksA = keyA[oA]; yv = np.unique(yrA); yi = np.searchsorted(yv, yr)
YIDS = []
for yy in yv:
    m_ = yrA == yy; ids, inv, cnt = np.unique(tcodeA[m_], return_inverse=True, return_counts=True); med = np.round(np.bincount(inv, aqA[m_]) / cnt); YIDS.append(ids[np.lexsort((-cnt, med))])
RHO_REAL = rank_rho(RF); log("REAL rank correlation of atom t, MINE vs VERIFY", RHO_REAL)
vfin = np.isfinite(RF) & (win == "VERIFY"); sd_real = float(RF[vfin].std())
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
    qk = PT[yi, tcode] * ND + dcode; ix = np.minimum(np.searchsorted(ksA, qk), nR - 1); Yp = np.where(ksA[ix] == qk, MA[oA[ix]], np.nan)
    rfp = fire_resid(Yp); h_, k2_, _, pmp = mine_lists(rfp); hpp = [x["atom"] for x in h_]; hrp = [x["atom"] for x in k2_]
    if len(hpp) < MIN_LIST or len(hrp) < MIN_LIST: PL.append({"draw": q, "failed": "too few helpers or harmers"}); continue
    scp, ch, cl = score_cuts(hpp, hrp, pmp); rec = {"draw": q, "coverage_%": round(100 * float(np.isfinite(Yp).sum() / max(np.isfinite(MF).sum(), 1)), 1), "helpers": len(hpp), "harmers": len(hrp)}
    for wn in ("MINE", "VERIFY", "HOLDOUT"): rec[wn] = round(dm_(rfp, *arms(rfp, scp, ch, cl, wn)), 4)
    vp = np.isfinite(rfp) & (win == "VERIFY"); rec["sd_resid_vs_real_VERIFY"] = round(float(rfp[vp].std()) / sd_real, 3); rec["rank_rho_MINE_VERIFY"] = rank_rho(rfp)[0]
    if q == 0: rec["coverage_by_ATR_quintile_%"] = {str(int(a_)): round(100 * float(np.isfinite(Yp[(aq == a_) & np.isfinite(MF)]).mean()), 1) for a_ in np.unique(aq)}
    PL.append(rec)
    if q % 10 == 0: log("PLACEBO draw", q, rec)
pv = np.array([x["VERIFY"] for x in PL if "VERIFY" in x and np.isfinite(x["VERIFY"])]); real_v = H1["VERIFY"].get("est", float("nan")); rp_ = np.array([x["rank_rho_MINE_VERIFY"] for x in PL if np.isfinite(x.get("rank_rho_MINE_VERIFY", np.nan))])
if len(pv) < 20: RES["placebo"] = {"draws": len(PL), "usable": int(len(pv)), "VERIFY_mean": None, "VERIFY_p95": float("inf"), "VERIFY_max": None, "note": "fewer than 20 usable draws: SUPPORTED is not possible", "all": PL}
else:
    RES["placebo"] = {"draws": len(PL), "usable": int(len(pv)), "VERIFY_mean": round(float(pv.mean()), 4), "VERIFY_sd": round(float(pv.std(ddof=1)), 4), "VERIFY_p95": round(float(np.percentile(pv, 95)), 4), "VERIFY_max": round(float(pv.max()), 4),
                      "MINE_in_sample_mean": round(float(np.nanmean([x.get("MINE", np.nan) for x in PL])), 4), "p_value_real_vs_placebo": round(float((1 + (pv >= real_v).sum()) / (len(pv) + 1)), 4),
                      "sd_resid_vs_real_VERIFY_mean": round(float(np.mean([x["sd_resid_vs_real_VERIFY"] for x in PL if "sd_resid_vs_real_VERIFY" in x])), 3), "all": PL}
RES["rank_correlation_of_atom_t_MINE_vs_VERIFY (descriptive)"] = {"real": RHO_REAL[0], "atoms": RHO_REAL[1], "placebo_mean": round(float(rp_.mean()), 4) if len(rp_) else None, "placebo_sd": round(float(rp_.std(ddof=1)), 4) if len(rp_) > 1 else None,
                                                                 "placebo_p95": round(float(np.percentile(rp_, 95)), 4) if len(rp_) else None, "placebo_max": round(float(rp_.max()), 4) if len(rp_) else None}
v_, h_ = H1["VERIFY"], H1["HOLDOUT"]; bar = SPEC["bar_numbers"]
if "est" not in v_: vd = "FAIL (too few rows)"
elif (v_["est"] >= bar["supported"] and v_["block_bound"] > 0 and h_.get("est", -1) > 0 and min(v_["days_top"], v_["days_bot"]) >= 200 and min(v_["tickers_top"], v_["tickers_bot"]) >= 100
      and v_["est"] > RES["placebo"]["VERIFY_p95"]): vd = "SUPPORTED"
elif v_["est"] >= bar["weak"] and v_["day_bound"] > 0: vd = "WEAK"
else: vd = "NULL"
RES["final"] = {"H1": {"verdict": vd, "VERIFY_top_minus_bot_pp": v_.get("est"), "block_bound": v_.get("block_bound"), "HOLDOUT": h_.get("est"), "placebo_p95": RES["placebo"]["VERIFY_p95"]}}
log("VERDICT", vd, "| placebo VERIFY mean / p95 / max", RES["placebo"]["VERIFY_mean"], RES["placebo"]["VERIFY_p95"], RES["placebo"]["VERIFY_max"])
json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False, default=str)             # saved before the descriptive block, so that a failure there cannot lose the read

# ───────────────────────── descriptive (no verdict)
DS = {}; fin = np.isfinite(RF)
DS["score_ladder"] = {wn: {str(int(s_)): {"n": int(m_.sum()), "resid": round(float(RF[m_].mean()), 3), "raw_M": round(float(MF[m_].mean()), 3)} for s_ in np.unique(sc[fin & (win == wn)]) for m_ in [fin & (win == wn) & (sc == s_)] if m_.sum() >= 200}
                      for wn in ("MINE", "VERIFY", "HOLDOUT")}
nh = np.zeros(nF, np.int64); nk = np.zeros(nF, np.int64)
for nm in HPa: nh[on(nm)] += 1
for nm in HRa: nk[on(nm)] += 1
for lab, cnt_ in (("helpers_only_count", nh), ("harmers_only_count", nk)):
    DS[lab] = {wn: {str(int(s_)): {"n": int(m_.sum()), "resid": round(float(RF[m_].mean()), 3)} for s_ in np.unique(cnt_[fin & (win == wn)]) for m_ in [fin & (win == wn) & (cnt_ == s_)] if m_.sum() >= 200} for wn in ("VERIFY", "HOLDOUT")}
per_atom = []
for kind, lst in (("helper", HP), ("harmer", HR)):
    for nm in lst:
        bm = np.zeros(nF, bool); bm[on(nm)] = True; r_ = {"atom": nm, "kind": kind, "dropped_by_audit": nm in DROP, "two_era": nm in TWOERA}
        for wn in ("VERIFY", "HOLDOUT"): lw = fin & (win == wn); r_[wn] = {"n": int((lw & bm).sum()), "arm_minus_rest_pp": round(dm_(RF, lw & bm, lw & ~bm), 3)}
        per_atom.append(r_)
DS["per_atom (descriptive: 20 unadjusted reads)"] = per_atom
t_all = fin & (sc >= c_hi); b_all = fin & (sc <= c_lo); oos = (win == "VERIFY") | (win == "HOLDOUT")
DS["by_year_top_minus_bot"] = {str(int(y_)): round(dm_(RF, t_all & (yr == y_) & oos, b_all & (yr == y_) & oos), 3) for y_ in np.unique(yr[oos])}
DS["by_price_band_VERIFY"] = {str(int(b2)): round(dm_(RF, t_all & (win == "VERIFY") & (bd == b2), b_all & (win == "VERIFY") & (bd == b2)), 3) for b2 in np.unique(bd)}
if "C:rs=1" in J_OF:
    rs1 = np.zeros(nF, bool); rs1[on("C:rs=1")] = True; rf_rs = fire_resid(MF, sel=rs1)
    DS["inside_RS_intact_fires_only"] = {wn: {"top_minus_bot": round(dm_(rf_rs, *arms(rf_rs, sc, c_hi, c_lo, wn)), 3), "n": int((np.isfinite(rf_rs) & (win == wn)).sum())} for wn in ("VERIFY", "HOLDOUT")}
tv, _ = arms(RF, sc, c_hi, c_lo, "VERIFY"); top20 = pd.Series(tcode[tv]).value_counts().index[:20].to_numpy(); keep_ = ~np.isin(tcode, top20)
DS["VERIFY_without_the_20_most_frequent_top_tickers"] = round(dm_(RF, t_all & (win == "VERIFY") & keep_, b_all & (win == "VERIFY") & keep_), 3)
try:                                                                                                  # above the evidence count ⚖️ ev_n (app store, full only from 2021-05 → HOLDOUT only): the same contrast with ev_n added to the cell
    EV = pd.read_parquet(f"{ROOT}/data/evidence.parquet", columns=["ticker", "date", "ev_n"]); EV["date"] = EV.date.astype(str).str[:10]; EV = EV.drop_duplicates(["ticker", "date"], keep="last")
    ev = EV.set_index(["ticker", "date"]).ev_n.reindex(pd.MultiIndex.from_arrays([F.sym.to_numpy().astype(str), F.d.to_numpy().astype(str)])).to_numpy(float); has = np.isfinite(ev); evb = np.where(has, np.clip(ev, 0, 5), 0).astype(np.int64)
    r0 = fire_resid(MF, sel=has); r1 = fire_resid(MF, cb=cellb * 6 + evb, sel=has)
    DS["above_ev_n (HOLDOUT only: the evidence store is full from 2021-05)"] = {wn: {"n": int((np.isfinite(r0) & (win == wn)).sum()), "top_minus_bot": round(dm_(r0, *arms(r0, sc, c_hi, c_lo, wn)), 3), "top_minus_bot_with_ev_n_in_the_cell": round(dm_(r1, *arms(r1, sc, c_hi, c_lo, wn)), 3),
                                                                    "mean_ev_n_top": round(float(ev[arms(r0, sc, c_hi, c_lo, wn)[0]].mean()), 2), "mean_ev_n_bot": round(float(ev[arms(r0, sc, c_hi, c_lo, wn)[1]].mean()), 2)} for wn in ("HOLDOUT",)}
except Exception as e_:  # descriptive only
    DS["above_ev_n (HOLDOUT only: the evidence store is full from 2021-05)"] = {"error": str(e_)[:200]}
RES["descriptive"] = DS
RES["twoway_convergence"] = {"fits": len(TW), "max_sweeps": max(x["sweeps"] for x in TW), "worst_max_abs_day_mean": max(x["max_abs_day_mean"] for x in TW)}; RES["runtime_s"] = round(time.time() - t0)
json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, ensure_ascii=False, default=str); log("done")
