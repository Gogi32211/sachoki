"""REVERSAL_ANATOMY_LTF_V1 — the sealed test (add-on to REVERSAL_ANATOMY_V1: TZ 4H / TZ 1H / TZ W / TZ M rows and daily arrows).
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/reversal_anatomy_ltf_v1/test.py <seal16>
Label, windows, cells, residualisation, bootstrap and model parameters are those of REVERSAL_ANATOMY_V1; the helper functions below are
copied from its reviewed test.py without a change (label_of, windows_of, twoway, blocks, contrast, auc_boot)."""
import os, sys, json, hashlib, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); RA = f"{RO}/reversal_anatomy_v1"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import scipy.sparse as sp  # noqa: E402
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3  # noqa: E402
import lightgbm as lgb  # noqa: E402
from sklearn.metrics import roc_auc_score  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DRY = os.environ.get("RA_DRY") == "1"       # rehearsal on seeded noise outcomes → RESULT_DRY.json


def fake(y_, m_, seed):
    r_ = np.random.default_rng(seed)
    return (np.where(np.isfinite(y_), (r_.random(len(y_)) < 0.15).astype(float), np.nan), np.where(np.isfinite(m_), r_.normal(0.0, 10.0, len(m_)), np.nan),
            r_.normal(0.5, 10.0, len(m_)))


SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; SEED = SPEC["seed"]
for f_, h_ in SPEC["inputs_sha256"].items():                                   # the seal pins the producers and every table read
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; M2 = bk.market_excess(); R2 = bk.R2; D = bk.D.astype(str); tk = bk.tk; c = bk.c
atr = bk.B.atr_14.to_numpy(float); ends_of = bk.ends_of.astype(np.int64)
zl20 = pd.Series(c).rolling(20, min_periods=20).min().to_numpy()


@njit(cache=False)
def label_of(c, atr, rows, zl, ends_of):
    out = np.full(len(rows), np.nan)
    for i in range(len(rows)):
        t = rows[i]
        if not (atr[t] > 0) or not (zl[i] == zl[i]): continue
        end = min(t + 21, ends_of[t]); tgt = c[t] + 3.0 * atr[t]; r = 0.0; hit = False
        for q in range(t + 1, end):
            if c[q] < zl[i]: hit = True; break
            if c[q] >= tgt: r = 1.0; hit = True; break
        if not hit and end < t + 21: continue                       # the series ends inside the 20 bars with no barrier touched → unknown
        out[i] = r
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



def prep(T, rows, green, dist, nl10, anchor):
    """label, money, window, day code and the REVERSAL_ANATOMY_V1 cell for a set of frame rows."""
    y_ = label_of(c, atr, rows, zl20[rows], ends_of); m_ = np.where(bk.ok[rows], M2[rows], np.nan); r_ = R2[rows]
    w_ = windows_of(rows); d_ = D[rows]; dc = pd.factorize(pd.Series(d_), sort=True)[0]; yr = pd.Series(d_).str[:4].astype(int).to_numpy()
    aq = np.searchsorted(bk.qs, bk.atrp[rows]); bd = bk.band[rows]
    if anchor:
        j = T.j.to_numpy(); jd = np.where(j == 0, 0, 1 + 3 * (j - 1) + np.where(dist <= 0.5, 0, np.where(dist <= 1.5, 1, 2)))
        nlb = np.where(nl10 <= 1, 0, np.where(nl10 <= 3, 1, 2))
        cell = ((((yr - 2000) * 5 + aq) * 3 + bd) * 2 + green) * 7 * 3 + jd * 3 + nlb
    else:
        pdb = np.where(dist <= 0.5, 0, np.where(dist <= 1.5, 1, np.where(dist <= 3, 2, np.where(dist <= 5, 3, 4)))); pnl = np.minimum(nl10, 2)
        cell = ((((yr - 2000) * 5 + aq) * 3 + bd) * 2 + green) * 5 * 3 + pdb * 3 + pnl
    return y_, m_, r_, w_, d_, dc, cell, tk[rows]


def resid(y_, m_, dc, cell, w_):
    live = (w_ != "") & np.isfinite(y_) & np.isfinite(m_); ry = np.full(len(y_), np.nan); rm = np.full(len(y_), np.nan)
    _, a = np.unique(dc[live], return_inverse=True); _, b = np.unique(cell[live], return_inverse=True)
    ry[live] = twoway(y_[live], a, b); rm[live] = twoway(m_[live], a, b)
    return live, ry, rm


def pair(name, arm, ctl, S, nb=2000):
    """arm vs control by window: lift on the label residual, difference on the money residual."""
    y_, m_, r_, w_, d_, dc, cell, tk_, live, ry, rm = S; out = {"name": name}
    for wn in ("MINE", "VERIFY", "HOLDOUT"):
        mw = live & (w_ == wn); a_, c_ = mw & arm, mw & ctl
        if a_.sum() < 50 or c_.sum() < 50: out[wn] = {"n_arm": int(a_.sum()), "n_ctl": int(c_.sum())}; continue
        pb = float(y_[mw].mean())
        out[wn] = {"n_arm": int(a_.sum()), "n_ctl": int(c_.sum()), "base_%": round(100 * pb, 2), "raw_rate_arm_%": round(100 * float(y_[a_].mean()), 2),
                   "raw_rate_ctl_%": round(100 * float(y_[c_].mean()), 2), "lift": contrast(ry, dc, a_, c_, pbar=pb, nb=nb), "money": contrast(rm, dc, a_, c_, nb=nb),
                   "M_arm_raw": round(float(m_[a_].mean()), 3), "M_ctl_raw": round(float(m_[c_].mean()), 3), "days_arm": int(len(np.unique(dc[a_]))), "tickers_arm": int(len(np.unique(tk_[a_])))}
    return out


# ── anchors and placebo ─────────────────────────────────────────────────────────────────────────────────────────────────────
A = pd.read_parquet(f"{RA}/data/anchors.parquet"); F = pd.read_parquet(f"{H}/data/tz_flags.parquet"); FA = F[F.anchor].reset_index(drop=True); FP = F[~F.anchor].reset_index(drop=True)
P = pd.read_parquet(f"{RA}/data/placebo.parquet")
assert (FA.row.to_numpy() == A.row.to_numpy()).all() and (FP.row.to_numpy() == P.row.to_numpy()).all(), "flag rows are not aligned with the anchor / placebo tables"
row = A.row.to_numpy(np.int64); nA = len(A)
SA = prep(A, row, A.g_green.to_numpy().astype(int), A.dist.to_numpy(float), A.nl10.to_numpy(), True)
SP = prep(P, P.row.to_numpy(np.int64), P.g_green.to_numpy().astype(int), P.dist.to_numpy(float), P.nl10.to_numpy(), False)
if DRY:
    f1 = fake(SA[0], SA[1], 1); f2 = fake(SP[0], SP[1], 2); SA = (f1[0], f1[1], f1[2]) + SA[3:]; SP = (f2[0], f2[1], f2[2]) + SP[3:]; log("DRY RUN — outcomes are noise")
SA = SA + resid(SA[0], SA[1], SA[5], SA[6], SA[3]); SP = SP + resid(SP[0], SP[1], SP[5], SP[6], SP[3])
y, mny, raw, win, dA, dcode, cell, tkA, live, ry, rm = SA
log("anchors", nA, "| label known", int(np.isfinite(y).sum()), "| base rate %", round(100 * float(np.nanmean(y)), 2), "| by window", {w_: int((win == w_).sum()) for w_ in ("MINE", "VERIFY", "HOLDOUT")})
# COVERAGE: "no arrow" must not mean "no data" (pre-seal review). covI = the chain has 4H AND 1H arrow marks in the calendar year of t;
# covD = it has daily arrow marks in that year. Every arm / control below lives inside covered rows; uncovered rows are counted and left out.
covI = FA.cov4.to_numpy(bool) & FA.cov1.to_numpy(bool); covD = FA.covd.to_numpy(bool); covA = covI & covD
U3 = FA.U3.to_numpy(bool) & covI; D3 = FA.D3.to_numpy(bool) & covI; none = ~FA.U3.to_numpy(bool) & ~FA.D3.to_numpy(bool) & covI
RES = {"study": "REVERSAL_ANATOMY_LTF_V1", "seal": SEAL, "alpha": ALPHA, "anchors": int(nA),
       "coverage_%": {w_: {"4H and 1H": round(100 * float(covI[win == w_].mean()), 1), "4H, 1H and 1D": round(100 * float(covA[win == w_].mean()), 1)} for w_ in ("MINE", "VERIFY", "HOLDOUT")},
       "arm_share_of_covered_%": {"U3 (↑ on 4H or 1H in t-2..t)": round(100 * float(U3[covI].mean()), 1), "no arrow": round(100 * float(none[covI].mean()), 1),
                                  "only ↓": round(100 * float((D3 & ~U3)[covI].mean()), 1)}}

CAP = "FORWARD_CANDIDATE — "      # the shown arrow sides were chosen with 2013-26 returns: on this data only a NULL is decisive (spec "bar")
# ── H1: an ↑ arrow on 4H or 1H in the last three days vs no arrow ───────────────────────────────────────────────────────────
H1 = pair("↑ arrow on TZ 4H or TZ 1H in t-2..t  vs  no 4H / 1H arrow", U3, none, SA, nb=5000)
RES["H1_pairs"] = H1
v = H1["VERIFY"]; lf = v["lift"]; first = lf.get("est"); stop = not (first is not None and first >= SPEC["first_test_min_lift"])
RES["first_test"] = {"VERIFY_lift": first, "min": SPEC["first_test_min_lift"], "STOP": bool(stop)}
if stop:
    v1 = "NULL (first-test STOP)"
else:
    v1 = "SUPPORTED" if (lf["est"] >= 1.25 and lf["block_bound"] > 1 and v["days_arm"] >= 200 and v["tickers_arm"] >= 100) else ("WEAK" if (lf["est"] >= 1.125 and lf["day_bound"] > 1) else "NULL")
    if v1 != "NULL": v1 = CAP + v1
armV = live & (win == "VERIFY") & U3
RES["arm_vs_market_VERIFY"] = verdict_v3(raw[armV], mny[armV], dA[armV], tkA[armV], ALPHA)
RES["H1_up_arrows_identify"] = {"verdict": v1, "VERIFY_lift": lf, "VERIFY_money": v["money"], "MINE_lift(in-sample for the arrow rules)": H1["MINE"].get("lift", {}).get("est"),
                                "HOLDOUT_lift": H1["HOLDOUT"].get("lift", {}).get("est"), "HOLDOUT_money": H1["HOLDOUT"].get("money", {}).get("est")}
log("H1", v1, lf, "| money", v["money"])

# descriptive pairs
g = lambda k_: FA[k_].to_numpy(bool)
nod = ~g("dayup_t") & ~g("daydn_t") & covD
DESC = [("↓ arrow only (4H / 1H, t-2..t) vs no arrow", D3 & ~U3, none), ("↑ and ↓ both vs no arrow", U3 & D3, none), ("↑ only vs no arrow", U3 & ~D3, none),
        ("↑ on TZ 4H vs no arrow", g("u4") & covI, none), ("↑ on TZ 1H vs no arrow", g("u1") & covI, none), ("↓ on TZ 4H vs no arrow", g("d4") & covI & ~U3, none),
        ("↓ on TZ 1H vs no arrow", g("d1") & covI & ~U3, none),
        ("daily ↑ arrow on t vs no daily arrow on t", g("dayup_t") & covD, nod), ("daily ↓ arrow on t vs no daily arrow on t", g("daydn_t") & covD, nod),
        ("daily ↑ arrow in t-2..t vs none", g("dayup_3") & covD, ~g("dayup_3") & ~g("daydn_3") & covD),
        ("most recent completed week = T code vs Z code", g("wT"), g("wZ")), ("most recent completed month = T code vs Z code", g("mT"), g("mZ")),
        ("↑ on 4H / 1H AND daily ↑ on t vs no arrow anywhere", U3 & g("dayup_t") & covD, none & nod)]
RES["descriptive_pairs"] = [pair(nm, a_, c_, SA, nb=1000) for nm, a_, c_ in DESC]
log("descriptive pairs done")
gp = lambda k_: FP[k_].to_numpy(bool); pcov = gp("cov4") & gp("cov1")
RES["placebo_ordinary_days"] = pair("PLACEBO ordinary days: ↑ arrow on 4H / 1H in t-2..t vs no arrow (covered rows)", gp("U3") & pcov, ~gp("U3") & ~gp("D3") & pcov, SP, nb=2000)
pl = RES["placebo_ordinary_days"]["VERIFY"].get("lift", {}).get("est")
RES["bottom_specific"] = {"VERIFY_lift_anchor_minus_placebo": None if (pl is None or first is None) else round(first - pl, 4)}
log("placebo done", pl)

# ── H2: the REVERSAL_ANATOMY_V1 model with and without the TZ rows ──────────────────────────────────────────────────────────
del bk, M2, R2, D, tk, c, atr, zl20, ends_of, SP, P, FP; gc.collect()
X = sp.load_npz(f"{RA}/data/sig_X.npz").tocsr(); cols = json.load(open(f"{RA}/data/sig_cols.json"))
XT = sp.load_npz(f"{H}/data/tz_X.npz").tocsr(); tcols = json.load(open(f"{H}/data/tz_cols.json"))
g0 = [x for x in A.columns if x.startswith("g_")]; g1 = [x for x in A.columns if x.startswith("x_")]; ax = ["ax1", "ax2", "ax3", "ax4", "ax5", "ax6", "N"]
F0 = A[g0].to_numpy(np.float32); F0[~np.isfinite(F0)] = np.nan; F1 = np.c_[F0, A[g1].to_numpy(np.float32)]
F0f = np.nan_to_num(F0, nan=-9.0); F1f = np.nan_to_num(F1, nan=-9.0)
FAll = sp.hstack([sp.csr_matrix(F1f), sp.csr_matrix(A[ax].to_numpy(np.float32)), X], format="csr"); del X; gc.collect()
FTz = sp.hstack([FAll, XT], format="csr")
tr = live & (win == "MINE") & covA; ve = live & (win == "VERIFY") & covA; ho = live & (win == "HOLDOUT") & covA      # both models: covered rows only
PRM = dict(SPEC["model"]["params"])


def fit(Xm, colsample):
    m_ = lgb.LGBMClassifier(**PRM, colsample_bytree=colsample, random_state=SEED, n_jobs=4, verbose=-1)
    m_.fit(Xm[tr], y[tr].astype(int)); return m_, m_.predict_proba(Xm)[:, 1]


_, sA = fit(FAll, 0.3); log("model ALL (REVERSAL_ANATOMY_V1) fit", FAll.shape)
mT, sT = fit(FTz, 0.3); log("model ALL + TZ rows fit", FTz.shape)
_, s0 = fit(F0f, 0.8); _, s0t = fit(sp.hstack([sp.csr_matrix(F0f), XT], format="csr"), 0.8); log("geometry models fit")
auc = lambda s_, m: round(float(roc_auc_score(y[m], s_[m])), 4)


def auc_boot(sa, sb, m, nb=1000):
    """day-block bootstrap of AUC(sa) − AUC(sb) on rows m (paired)."""
    ix = np.flatnonzero(m); dd = dcode[ix]; order = np.argsort(dd, kind="stable"); ix = ix[order]; dd = dd[order]
    days, st = np.unique(dd, return_index=True); en = np.r_[st[1:], len(dd)]; nd = len(days)
    rng = np.random.default_rng(SEED); I = blocks(nd, nb, 20, rng); out = []
    for b_ in range(nb):
        rr = np.concatenate([ix[st[q]:en[q]] for q in I[b_]]); yy = y[rr]
        if yy.min() == yy.max(): continue
        out.append(roc_auc_score(yy, sa[rr]) - roc_auc_score(yy, sb[rr]))
    out = np.array(out)
    return {"delta": round(float(roc_auc_score(y[ix], sa[ix]) - roc_auc_score(y[ix], sb[ix])), 4), "block_bound": round(float(np.percentile(out, 100 * ALPHA)), 4),
            "CI95": [round(float(np.percentile(out, 2.5)), 4), round(float(np.percentile(out, 97.5)), 4)]}



d2 = auc_boot(sT, sA, ve); d2h = auc_boot(sT, sA, ho, nb=300); d2g = auc_boot(s0t, s0, ve, nb=300)
v2 = "SUPPORTED" if (d2["delta"] >= 0.02 and d2["block_bound"] > 0) else ("WEAK" if (d2["delta"] >= 0.01 and d2["block_bound"] > 0) else "NULL")
if v2 != "NULL": v2 = CAP + v2
gain = mT.booster_.feature_importance(importance_type="gain"); tot = float(gain.sum()) or 1.0; nb0 = FAll.shape[1]; gt = gain[nb0:]
o_ = np.argsort(-gt)[:20]
RES["H2_tz_rows_add"] = {"verdict": v2, "rows": {"train_MINE": int(tr.sum()), "VERIFY": int(ve.sum()), "HOLDOUT": int(ho.sum())}, "VERIFY_delta_AUC": d2, "HOLDOUT_delta_AUC": d2h, "VERIFY_geometry_plus_TZ_minus_geometry": d2g,
                         "AUC": {w_: {"ALL": auc(sA, m), "ALL + TZ rows": auc(sT, m), "G0": auc(s0, m), "G0 + TZ rows": auc(s0t, m)} for w_, m in (("MINE(in-sample)", tr), ("VERIFY", ve), ("HOLDOUT", ho))},
                         "tz_columns": len(tcols), "tz_gain_share_%": round(100 * float(gt.sum()) / tot, 2),
                         "tz_gain_by_row_%": pd.Series(gt / tot * 100).groupby([(x[4:] if x.startswith("NOT ") else x).split("|")[1] for x in tcols]).sum().round(2).to_dict(),
                         "top_tz_features": [{"feature": tcols[i], "gain_%": round(100 * float(gt[i]) / tot, 3)} for i in o_]}
log("H2", v2, d2)


def top_decile(s_, m):
    q = pd.qcut(pd.Series(s_[m]).rank(method="first"), 10, labels=False).to_numpy(); z = np.flatnonzero(m)[q == 9]; v_ = verdict_v3(raw[z], mny[z], dA[z], tkA[z], 0.05)
    return {"label_%": round(100 * float(y[z].mean()), 2), **{k_: v_.get(k_) for k_ in ("n", "raw_mean", "mkt_mean", "block_bound", "day_bound", "years_sign")}}


RES["top_decile_VERIFY"] = {"ALL": top_decile(sA, ve), "ALL + TZ rows": top_decile(sT, ve)}
RES["final"] = {"H1_up_arrows_identify": {"verdict": v1}, "H2_tz_rows_add": {"verdict": v2}}          # the ledger reads only this block
RES["twoway_convergence"] = {"fits": len(TW), "max_sweeps": max(x["sweeps"] for x in TW), "worst_max_abs_day_mean": max(x["max_abs_day_mean"] for x in TW)}
RES["runtime_s"] = round(time.time() - t0)
json.dump(RES, open(f"{H}/RESULT_DRY.json" if DRY else f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
print(json.dumps({k_: RES[k_] for k_ in ("first_test", "H1_up_arrows_identify", "bottom_specific")}, indent=1, ensure_ascii=False))
print(json.dumps({k_: v_ for k_, v_ in RES["H2_tz_rows_add"].items() if k_ != "top_tz_features"}, indent=1, ensure_ascii=False)); log("done")
