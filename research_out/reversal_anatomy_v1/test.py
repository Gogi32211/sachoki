"""REVERSAL_ANATOMY_V1 — the sealed test. usage (repo root):
taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/reversal_anatomy_v1/test.py <seal16>
Label (strictly forward of t): 1 when, in bars t+1 … t+20, a close >= close[t] + 3 x ATR14[t] comes before any close below zl (the lowest
close of t-19 … t); else 0. Money: Book21 market excess M (entry next open, Book exit)."""
import os, sys, json, hashlib, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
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
DRY = os.environ.get("RA_DRY") == "1"       # rehearsal: every outcome is replaced by seeded noise BEFORE any statistic or print → the whole
#                                             script is exercised end to end without reading one real outcome; writes RESULT_DRY.json


def fake(y_, m_, seed):
    r_ = np.random.default_rng(seed)
    return (np.where(np.isfinite(y_), (r_.random(len(y_)) < 0.15).astype(float), np.nan), np.where(np.isfinite(m_), r_.normal(0.0, 10.0, len(m_)), np.nan),
            r_.normal(0.5, 10.0, len(m_)))


SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]; SEED = SPEC["seed"]
for f_, h_ in SPEC["inputs_sha256"].items():                                   # the seal pins the producer and every table it wrote
    assert hashlib.sha256(open(f"{H}/{f_}", "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
TOP, BOT = SPEC["ladder"]["top_min_N"], SPEC["ladder"]["bottom_max_N"]
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; M2 = bk.market_excess(); R2 = bk.R2; D = bk.D.astype(str); tk = bk.tk; c = bk.c
atr = bk.B.atr_14.to_numpy(float); ends_of = bk.ends_of.astype(np.int64)
zl20 = pd.Series(c).rolling(20, min_periods=20).min().to_numpy()
idx_all = np.arange(n)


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


def ladder_eval(y, mny, dcode, cell, win, rung_hi, rung_lo, tkr, tag):
    """identification lift and money contrast of the top vs bottom rung; y = label, mny = M2, per window and pooled decision."""
    out = {}; live = (win != "") & np.isfinite(y) & np.isfinite(mny)
    ry = np.full(len(y), np.nan); rm = np.full(len(y), np.nan)
    _, a = np.unique(dcode[live], return_inverse=True); _, b = np.unique(cell[live], return_inverse=True)
    ry[live] = twoway(y[live], a, b); rm[live] = twoway(mny[live], a, b)
    for w_ in ("MINE", "VERIFY", "DECISION", "HOLDOUT"):
        mw = live & (np.isin(win, ("MINE", "VERIFY")) if w_ == "DECISION" else (win == w_))
        if mw.sum() < 500: out[w_] = {"n": int(mw.sum())}; continue
        pbar = float(y[mw].mean()); t_, b_ = mw & rung_hi, mw & rung_lo
        out[w_] = {"anchors": int(mw.sum()), "base_rate_%": round(100 * pbar, 2), "tickers_top": int(len(np.unique(tkr[t_]))),
                   "raw_rate_top_%": round(100 * float(y[t_].mean()), 2) if t_.sum() else None, "raw_rate_bot_%": round(100 * float(y[b_].mean()), 2) if b_.sum() else None,
                   "lift": contrast(ry, dcode, t_, b_, pbar=pbar), "money": contrast(rm, dcode, t_, b_),
                   "M_top_raw": round(float(mny[t_].mean()), 3) if t_.sum() else None, "M_bot_raw": round(float(mny[b_].mean()), 3) if b_.sum() else None}
    log(tag, {k_: (v_.get("lift", {}).get("est"), v_.get("money", {}).get("est")) for k_, v_ in out.items()})
    return out, ry, rm, live


# ── anchors ─────────────────────────────────────────────────────────────────────────────────────────────────────────────────
A = pd.read_parquet(f"{H}/data/anchors.parquet"); row = A.row.to_numpy(np.int64); nA = len(A)
y = label_of(c, atr, row, zl20[row], ends_of); mny = np.where(bk.ok[row], M2[row], np.nan); raw = R2[row]
if DRY: y, mny, raw = fake(y, mny, 1); log("DRY RUN — outcomes are noise")
win = windows_of(row); dA = D[row]; dcode = pd.factorize(pd.Series(dA), sort=True)[0]; yr = pd.Series(dA).str[:4].astype(int).to_numpy(); tkA = tk[row]
atrq = np.searchsorted(bk.qs, bk.atrp[row]); band = bk.band[row]; j = A.j.to_numpy(); dist = A.dist.to_numpy(float); green = A.g_green.to_numpy().astype(int)
jd = np.where(j == 0, 0, 1 + 3 * (j - 1) + np.where(dist <= 0.5, 0, np.where(dist <= 1.5, 1, 2)))
nlb = np.where(A.nl10.to_numpy() <= 1, 0, np.where(A.nl10.to_numpy() <= 3, 1, 2))
cell = ((((yr - 2000) * 5 + atrq) * 3 + band) * 2 + green) * 7 * 3 + jd * 3 + nlb                # year x ATR q x band x candle x (j, dist) x run
cell_nc = (((yr - 2000) * 5 + atrq) * 3 + band) * 7 * 3 + jd * 3 + nlb                            # the same without the candle
N = A.N.to_numpy(); N5 = A.N5.to_numpy(); typ = A.typ.to_numpy()
log("anchors", nA, "| label known", int(np.isfinite(y).sum()), "| base rate %", round(100 * float(np.nanmean(y)), 2), "| by window", {w_: int((win == w_).sum()) for w_ in ("MINE", "VERIFY", "HOLDOUT")})
RES = {"study": "REVERSAL_ANATOMY_V1", "seal": SEAL, "alpha": ALPHA, "anchors": int(nA), "rungs": {"top": f"N >= {TOP}", "bottom": f"N <= {BOT}"},
       "base": {w_: {"n": int((win == w_).sum()), "label_%": round(100 * float(np.nanmean(y[win == w_])), 2), "M": round(float(np.nanmean(mny[win == w_])), 3),
                     "raw": round(float(np.nanmean(raw[win == w_])), 3)} for w_ in ("MINE", "VERIFY", "HOLDOUT")}}

# market's own next 20 bars (FUTURE — used only in the descriptive oracle block at the end)
g = (idx_all + 20 < ends_of) & bk.ok; f20 = np.full(n, np.nan); f20[g] = c[idx_all[g] + 20] / c[g] - 1
mf20 = pd.Series(dA).map(pd.Series(f20[g]).groupby(D[g]).mean()).to_numpy(float); del f20, g

# ── H1 / H2: the ladder ─────────────────────────────────────────────────────────────────────────────────────────────────────
LAD, ry, rm, live = ladder_eval(y, mny, dcode, cell, win, N >= TOP, N <= BOT, tkA, "ladder N")
RES["ladder"] = LAD
first = LAD["MINE"]["lift"].get("est"); stop = not (first is not None and first >= SPEC["first_test_min_lift"])
RES["first_test"] = {"MINE_lift": first, "min": SPEC["first_test_min_lift"], "STOP": bool(stop)}
dec = LAD["DECISION"]; lf, mn = dec["lift"], dec["money"]
top_dec = live & np.isin(win, ("MINE", "VERIFY")) & (N >= TOP)
vt = verdict_v3(raw[top_dec], mny[top_dec], dA[top_dec], tkA[top_dec], ALPHA)
RES["top_rung_vs_market"] = vt
ok_n = vt.get("days", 0) >= 200 and vt.get("tickers", 0) >= 100       # counted on the top rung itself
same1 = (LAD["MINE"]["lift"].get("est", 0) > 1) and (LAD["VERIFY"]["lift"].get("est", 0) > 1)
same2 = (LAD["MINE"]["money"].get("est", -1) > 0) and (LAD["VERIFY"]["money"].get("est", -1) > 0)
if stop:
    v1 = v2 = "NULL (first-test STOP)"
else:
    v1 = "SUPPORTED" if (lf["est"] >= 1.25 and lf["block_bound"] > 1 and same1 and ok_n) else ("WEAK" if (lf["est"] >= 1.125 and lf["day_bound"] > 1) else "NULL")
    v2 = "SUPPORTED" if (mn["est"] >= 0.19 and mn["block_bound"] > 0 and same2 and ok_n and vt.get("mkt_mean", -1) > 0) else ("WEAK" if (mn["est"] >= 0.095 and mn["day_bound"] > 0) else "NULL")
RES["H1_ladder_identifies"] = {"verdict": v1, "pooled_lift": lf, "MINE": LAD["MINE"]["lift"].get("est"), "VERIFY": LAD["VERIFY"]["lift"].get("est"), "HOLDOUT": LAD["HOLDOUT"].get("lift", {}).get("est")}
RES["H2_ladder_pays"] = {"verdict": v2, "pooled_diff": mn, "MINE": LAD["MINE"]["money"].get("est"), "VERIFY": LAD["VERIFY"]["money"].get("est"), "HOLDOUT": LAD["HOLDOUT"].get("money", {}).get("est"),
                         "top_rung_M_vs_market": vt.get("mkt_mean"), "top_rung_block_bound": vt.get("block_bound")}
log("H1", v1, lf, "| H2", v2, mn)

# descriptive: every rung, per axis, by year, by type, without a2
decm = live & np.isin(win, ("MINE", "VERIFY")); hol = live & (win == "HOLDOUT")


def rung_table(Nv, m):
    pb = float(y[m].mean()); out = []
    for k in sorted(np.unique(Nv[m])):
        q = m & (Nv == k)
        if q.sum() < 200: continue
        out.append({"N": int(k), "n": int(q.sum()), "share_%": round(100 * q.sum() / m.sum(), 1), "label_raw_%": round(100 * float(y[q].mean()), 2),
                    "label_adj_%": round(100 * (pb + float(ry[q].mean())), 2), "M_raw": round(float(mny[q].mean()), 3), "M_adj": round(float(rm[q].mean()), 3),
                    "raw_ret": round(float(raw[q].mean()), 3), "win_%": round(100 * float((raw[q] > 0).mean()), 1)})
    return out


RES["rungs_table"] = {"DECISION": rung_table(N, decm), "MINE": rung_table(N, live & (win == "MINE")), "VERIFY": rung_table(N, live & (win == "VERIFY")), "HOLDOUT": rung_table(N, hol)}
L5, _, _, _ = ladder_eval(y, mny, dcode, cell, win, N5 >= max(TOP - 1, 1), N5 <= max(BOT - 1, 0), tkA, "ladder N5 (no ax2)")
RES["ladder_without_ax2"] = {"rungs": f"N5 >= {max(TOP - 1, 1)} vs N5 <= {max(BOT - 1, 0)}", **{w_: {"lift": v_.get("lift"), "money": v_.get("money")} for w_, v_ in L5.items()}}
AXN = {"ax1": "supply fades", "ax2": "demand appears", "ax3": "thrust shortens", "ax4": "range narrows", "ax5": "closes lift", "ax6": "RSI divergence"}
RES["axes"] = {}
for k_, nm in AXN.items():
    f = A[k_].to_numpy(bool); pb = float(y[decm].mean())
    RES["axes"][k_] = {"name": nm, "true_%": round(100 * float(f[decm].mean()), 1),
                       "lift": contrast(ry, dcode, decm & f, decm & ~f, pbar=pb, nb=2000), "money": contrast(rm, dcode, decm & f, decm & ~f, nb=2000),
                       "HOLDOUT_lift": contrast(ry, dcode, hol & f, hol & ~f, pbar=float(y[hol].mean()), nb=1000).get("est"),
                       "HOLDOUT_money": contrast(rm, dcode, hol & f, hol & ~f, nb=1000).get("est")}
yl = []
for yy in sorted(np.unique(yr[decm | hol])):
    m = live & (yr == yy); t_, b_ = m & (N >= TOP), m & (N <= BOT)
    if t_.sum() < 50 or b_.sum() < 50: continue
    pb = float(y[m].mean())
    yl.append({"year": int(yy), "n_top": int(t_.sum()), "lift": round((pb + float(ry[t_].mean())) / (pb + float(ry[b_].mean())), 3), "money": round(float(rm[t_].mean() - rm[b_].mean()), 3),
               "base_%": round(100 * pb, 1)})
RES["by_year"] = yl
RES["years_lift_gt1"] = f"{sum(r['lift'] > 1 for r in yl if r['year'] <= 2021)}/{sum(r['year'] <= 2021 for r in yl)}"
RES["years_money_gt0"] = f"{sum(r['money'] > 0 for r in yl if r['year'] <= 2021)}/{sum(r['year'] <= 2021 for r in yl)}"
RES["types"] = {}
for t_, nm in ((0, "V (panic)"), (1, "BASE (tested floor)"), (2, "GRIND")):
    m = decm & (typ == t_); pb = float(y[m].mean()) if m.sum() else np.nan
    RES["types"][nm] = {"n": int(m.sum()), "share_%": round(100 * m.sum() / decm.sum(), 1), "label_%": round(100 * pb, 2), "M": round(float(mny[m].mean()), 3), "raw": round(float(raw[m].mean()), 3),
                        "win_%": round(100 * float((raw[m] > 0).mean()), 1), "label_adj_%": round(100 * (float(y[decm].mean()) + float(ry[m].mean())), 2), "M_adj": round(float(rm[m].mean()), 3),
                        "ladder_lift": contrast(ry, dcode, m & (N >= TOP), m & (N <= BOT), pbar=pb, nb=2000), "ladder_money": contrast(rm, dcode, m & (N >= TOP), m & (N <= BOT), nb=2000),
                        "HOLDOUT": {"n": int((hol & (typ == t_)).sum()), "label_%": round(100 * float(y[hol & (typ == t_)].mean()), 2), "M": round(float(mny[hol & (typ == t_)].mean()), 3)}}

# descriptive: the turn bar — 8 descriptor classes and the marks (candle left OUT of the cell)
ry2 = np.full(nA, np.nan); rm2 = np.full(nA, np.nan)
_, a_ = np.unique(dcode[live], return_inverse=True); _, b_ = np.unique(cell_nc[live], return_inverse=True)
ry2[live] = twoway(y[live], a_, b_); rm2[live] = twoway(mny[live], a_, b_)
CLS = ["green · vol↑ · new high", "green · vol↑ · no new high (L34 / L43 class)", "green · vol↓ · new high", "green · vol↓ · no new high",
       "red · vol↑ · new low", "red · vol↑ · no new low", "red · vol↓ · new low", "red · vol↓ · no new low"]
cls = A.cls.to_numpy(); RES["turn_bar_classes"] = []; pbd = float(y[decm].mean())


def vs_rest(f, m, pb, nb=2000):
    return {"n": int((m & f).sum()), "share_%": round(100 * float((m & f).sum()) / max(int(m.sum()), 1), 1), "label_raw_%": round(100 * float(y[m & f].mean()), 2) if (m & f).sum() else None,
            "lift_vs_rest": contrast(ry2, dcode, m & f, m & ~f, pbar=pb, nb=nb), "money_vs_rest": contrast(rm2, dcode, m & f, m & ~f, nb=nb),
            "M_raw": round(float(mny[m & f].mean()), 3) if (m & f).sum() else None, "raw_ret": round(float(raw[m & f].mean()), 3) if (m & f).sum() else None}


for k, nm in enumerate(CLS):
    RES["turn_bar_classes"].append({"class": nm, **vs_rest(cls == k, decm, pbd), "HOLDOUT": {kk: vv for kk, vv in vs_rest(cls == k, hol, float(y[hol].mean()), 500).items() if kk in ("n", "label_raw_%", "M_raw")},
                                    "HOLDOUT_lift": contrast(ry2, dcode, hol & (cls == k), hol & (cls != k), pbar=float(y[hol].mean()), nb=500).get("est"),
                                    "HOLDOUT_money": contrast(rm2, dcode, hol & (cls == k), hol & (cls != k), nb=500).get("est")})
mk = {"L34": A.l34.to_numpy(bool), "L43": A.l43.to_numpy(bool), "T9": A.t9.to_numpy(bool), "T5": A.t5.to_numpy(bool)}
mk.update({"T5·L43": mk["T5"] & mk["L43"], "T9·L34": mk["T9"] & mk["L34"], "L34 or L43": mk["L34"] | mk["L43"]})
RES["marks_on_turn_bar"] = {nm: {**vs_rest(f, decm, pbd), "HOLDOUT_lift": contrast(ry2, dcode, hol & f, hol & ~f, pbar=float(y[hol].mean()), nb=500).get("est"),
                                 "HOLDOUT_money": contrast(rm2, dcode, hol & f, hol & ~f, nb=500).get("est")} for nm, f in mk.items()}
log("descriptive tables done")

# ── placebo: the same ladder on ordinary liquid-500 days ────────────────────────────────────────────────────────────────────
P = pd.read_parquet(f"{H}/data/placebo.parquet"); prow = P.row.to_numpy(np.int64)
py = label_of(c, atr, prow, zl20[prow], ends_of); pm = np.where(bk.ok[prow], M2[prow], np.nan); pwin = windows_of(prow)
if DRY: py, pm, _ = fake(py, pm, 2)
pD = D[prow]; pdc = pd.factorize(pd.Series(pD), sort=True)[0]; pyr = pd.Series(pD).str[:4].astype(int).to_numpy(); pdist = P.dist.to_numpy(float)
pdb = np.where(pdist <= 0.5, 0, np.where(pdist <= 1.5, 1, np.where(pdist <= 3, 2, np.where(pdist <= 5, 3, 4)))); pnl = np.minimum(P.nl10.to_numpy(), 2)
pcell = ((((pyr - 2000) * 5 + np.searchsorted(bk.qs, bk.atrp[prow])) * 3 + bk.band[prow]) * 2 + P.g_green.to_numpy().astype(int)) * 5 * 3 + pdb * 3 + pnl
PL, _, _, _ = ladder_eval(py, pm, pdc, pcell, pwin, P.N.to_numpy() >= TOP, P.N.to_numpy() <= BOT, tk[prow], "PLACEBO ladder")
RES["placebo_ordinary_days"] = {w_: {"rows": v_.get("anchors"), "base_rate_%": v_.get("base_rate_%"), "lift": v_.get("lift"), "money": v_.get("money")} for w_, v_ in PL.items()}
pl_l = PL["DECISION"]["lift"].get("est"); pl_m = PL["DECISION"]["money"].get("est")
RES["bottom_specific"] = {"lift_anchor_minus_placebo": None if pl_l is None else round(lf.get("est", np.nan) - pl_l, 4), "money_anchor_minus_placebo": None if pl_m is None else round(mn.get("est", np.nan) - pl_m, 4),
                          "flag_not_bottom_specific": bool(pl_l is not None and lf.get("est", 0) - pl_l < 0.05)}
del P, py, pm, pwin, pD, pdc, pcell; gc.collect()

# ── atlas: event time around the low bar (j = 0 anchors of the decision window) — real vs failed; k > 0 is hindsight ─────────
Z = np.load(f"{H}/data/bars_cls.npz"); nb_ = int(Z["n"]); a0 = decm & (j == 0); real = a0 & (y == 1); fail = a0 & (y == 0)
ATL = {"real_n": int(real.sum()), "failed_n": int(fail.sum()), "classes": {}}
NMS = {"dem": "demand bar (L34 / L43)", "t9": "T9", "sup": "supply bar (red, vol↑, lower low)", "qred": "quiet red (red, vol↓)", "green": "green bar",
       "nl20": "new 20-day closing low", "wide": "wide bar (TR ≥ 1.5 ATR)", "lwick": "long lower wick (≥ half the range)"}
for k_, nm in NMS.items():
    f = np.unpackbits(Z[k_])[:nb_].astype(bool); rec = {}
    for k in range(-7, 4):
        r_ = row[real] + k; f_ = row[fail] + k
        if k > 0: r_ = r_[r_ < ends_of[row[real]]]; f_ = f_[f_ < ends_of[row[fail]]]
        pr, pf = float(f[r_].mean()), float(f[f_].mean())
        rec[str(k)] = {"real_%": round(100 * pr, 1), "failed_%": round(100 * pf, 1), "ratio": round(pr / pf, 2) if pf > 0 else None}
    ATL["classes"][nm] = rec
RES["atlas_j0"] = ATL; del Z; gc.collect()
log("atlas done")

# ── H3: one model — do all our signals add to location + candle? ────────────────────────────────────────────────────────────
del bk, M2, R2, D, tk, c, atr, zl20, ends_of, idx_all; gc.collect()                 # the frame is not needed any more (16 GB machine)
X = sp.load_npz(f"{H}/data/sig_X.npz").tocsr(); cols = json.load(open(f"{H}/data/sig_cols.json"))
g0 = [x for x in A.columns if x.startswith("g_")]; g1 = [x for x in A.columns if x.startswith("x_")]; ax = ["ax1", "ax2", "ax3", "ax4", "ax5", "ax6", "N"]
F0 = A[g0].to_numpy(np.float32); F0[~np.isfinite(F0)] = np.nan
F1 = np.c_[F0, A[g1].to_numpy(np.float32)]
FA = sp.hstack([sp.csr_matrix(np.nan_to_num(F1, nan=-9.0)), sp.csr_matrix(A[ax].to_numpy(np.float32)), X], format="csr")   # geometry NaN → −9 (a value no real feature takes)
del X; gc.collect()
names_all = g0 + g1 + ax + cols; grp = ["G0"] * len(g0) + ["G1"] * len(g1) + ["AXES"] * len(ax) + ["SIG"] * len(cols)
tr = live & (win == "MINE"); ve = live & (win == "VERIFY"); ho = live & (win == "HOLDOUT")
PRM = dict(SPEC["model"]["params"])


def fit(Xm, colsample):
    m_ = lgb.LGBMClassifier(**PRM, colsample_bytree=colsample, random_state=SEED, n_jobs=4, verbose=-1)
    m_.fit(Xm[tr], y[tr].astype(int)); return m_, m_.predict_proba(Xm)[:, 1]


F0f = np.nan_to_num(F0, nan=-9.0); F1f = np.nan_to_num(F1, nan=-9.0)
_, s0 = fit(F0f, 0.8); log("model G0 fit")
_, s1 = fit(F1f, 0.8); log("model G0+G1 fit")
mA, sA = fit(FA, 0.3); log("model ALL fit", FA.shape)
auc = lambda s_, m: round(float(roc_auc_score(y[m], s_[m])), 4)
RES["H3_model"] = {"features": {"G0": len(g0), "G1": len(g1), "AXES": len(ax), "SIG": len(cols)}, "train_MINE_n": int(tr.sum()),
                   "AUC": {w_: {"G0": auc(s0, m), "G0+G1": auc(s1, m), "ALL": auc(sA, m)} for w_, m in (("MINE(in-sample)", tr), ("VERIFY", ve), ("HOLDOUT", ho))}}


def fam_of(x):
    x = x[4:] if x.startswith("NOT ") else x; x = x.rsplit("@", 1)[0]
    return "T|" + x.split("|")[1] if x.startswith("T|") else x.split(":")[0]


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


d3 = auc_boot(sA, s0, ve); d3h = auc_boot(sA, s0, ho, nb=300); d31 = auc_boot(s1, s0, ve, nb=300); d3s = auc_boot(sA, s1, ve, nb=300)
v3 = "SUPPORTED (pending the causality read of the top features)" if (d3["delta"] >= 0.02 and d3["block_bound"] > 0) else ("WEAK" if (d3["delta"] >= 0.01 and d3["block_bound"] > 0) else "NULL")
gain = mA.booster_.feature_importance(importance_type="gain"); tot = float(gain.sum()) or 1.0; o_ = np.argsort(-gain)[:30]
RES["H3_model"].update({"verdict": v3, "VERIFY_ALL_minus_G0": d3, "HOLDOUT_ALL_minus_G0": d3h, "VERIFY_context_minus_G0": d31, "VERIFY_ALL_minus_context": d3s,
                        "gain_share_%": {g_: round(100 * float(gain[[i for i, x in enumerate(grp) if x == g_]].sum()) / tot, 1) for g_ in ("G0", "G1", "AXES", "SIG")},
                        "top_features": [{"feature": names_all[i], "group": grp[i], "gain_%": round(100 * float(gain[i]) / tot, 2)} for i in o_],
                        "top_signal_features": [{"feature": names_all[i], "gain_%": round(100 * float(gain[i]) / tot, 3)} for i in [q for q in np.argsort(-gain) if grp[q] == "SIG"][:40]],
                        "signal_gain_by_family_%": dict(sorted(pd.Series(gain[len(g0) + len(g1) + len(ax):] / tot * 100).groupby([fam_of(x) for x in cols]).sum().round(2).items(), key=lambda kv: -kv[1])[:40])})
log("H3", v3, d3)


def deciles(s_, m):
    q = pd.qcut(pd.Series(s_[m]).rank(method="first"), 10, labels=False).to_numpy(); out = []
    for k in range(10):
        z = np.flatnonzero(m)[q == k]
        out.append({"decile": k + 1, "n": int(len(z)), "label_%": round(100 * float(y[z].mean()), 2), "raw_ret": round(float(raw[z].mean()), 3), "M": round(float(mny[z].mean()), 3),
                    "win_%": round(100 * float((raw[z] > 0).mean()), 1)})
    z = np.flatnonzero(m)[q == 9]; v_ = verdict_v3(raw[z], mny[z], dA[z], tkA[z], 0.05)
    return {"deciles": out, "top_decile_vs_market": {k_: v_.get(k_) for k_ in ("n", "days", "raw_mean", "raw_median", "up", "mkt_mean", "mkt_median", "block_bound", "day_bound", "years_sign")}}


RES["score_deciles"] = {"VERIFY_ALL": deciles(sA, ve), "VERIFY_G0": deciles(s0, ve), "HOLDOUT_ALL": deciles(sA, ho)}

# ── oracle (descriptive, uses the FUTURE on purpose): how much of the label is the market's next 20 days ─────────────────────
Fo = np.c_[F0f, np.nan_to_num(mf20, nan=0.0)]; _, so = fit(Fo, 0.8)
Fo1 = np.nan_to_num(mf20, nan=0.0).reshape(-1, 1); mo = lgb.LGBMClassifier(**PRM, random_state=SEED, n_jobs=4, verbose=-1).fit(Fo1[tr], y[tr].astype(int)); so1 = mo.predict_proba(Fo1)[:, 1]
qs_ = np.nanquantile(mf20[ve], [0.2, 0.4, 0.6, 0.8]); mq = np.searchsorted(qs_, mf20)
RES["oracle_market_future"] = {
    "note": "mf20 = same-day mean 20-bar forward return of all eligible bars — NOT knowable at t; shown only to size what no bar signal can supply",
    "AUC_VERIFY": {"market future alone": auc(so1, ve), "G0": auc(s0, ve), "ALL signals": auc(sA, ve), "G0 + market future": auc(so, ve)},
    "AUC_HOLDOUT": {"market future alone": auc(so1, ho), "G0": auc(s0, ho), "ALL signals": auc(sA, ho), "G0 + market future": auc(so, ho)},
    "label_by_market_future_quintile_VERIFY": [{"q": int(k + 1), "mf20_mean_%": round(100 * float(np.nanmean(mf20[ve & (mq == k)])), 2), "n": int((ve & (mq == k)).sum()),
                                                "label_%": round(100 * float(y[ve & (mq == k)].mean()), 2), "raw_ret": round(float(raw[ve & (mq == k)].mean()), 3),
                                                "M": round(float(mny[ve & (mq == k)].mean()), 3)} for k in range(5)],
    "label_variance_share_%_VERIFY": {}}
yv = y[ve]; tot_v = float(yv.var())
for nm, s_ in (("day effect (all anchors of the day)", pd.Series(yv).groupby(dcode[ve]).transform("mean").to_numpy()), ("G0 score", s0[ve]), ("ALL score", sA[ve]), ("G0 + market future score", so[ve])):
    RES["oracle_market_future"]["label_variance_share_%_VERIFY"][nm] = round(100 * (1 - float(((yv - s_) ** 2).mean()) / tot_v), 2)
# who is missed: real bottoms (label 1) in VERIFY by ALL-score tercile, type and market-future quintile
thr = np.quantile(sA[ve], 0.7); rb = ve & (y == 1)
RES["missed_real_bottoms_VERIFY"] = {"real_bottoms": int(rb.sum()), "caught_top30%_score_%": round(100 * float((sA[rb] >= thr).mean()), 1),
                                     "by_type_caught_%": {nm: round(100 * float((sA[rb & (typ == t_)] >= thr).mean()), 1) for t_, nm in ((0, "V"), (1, "BASE"), (2, "GRIND"))},
                                     "by_market_future_quintile_caught_%": [round(100 * float((sA[rb & (mq == k)] >= thr).mean()), 1) for k in range(5)],
                                     "precision_top30%_%": round(100 * float(y[ve & (sA >= thr)].mean()), 1), "base_%": round(100 * float(y[ve].mean()), 1)}
RES["twoway_convergence"] = {"fits": len(TW), "max_sweeps": max(x["sweeps"] for x in TW), "worst_max_abs_day_mean": max(x["max_abs_day_mean"] for x in TW)}
RES["final"] = {"H1_ladder_identifies": {"verdict": v1}, "H2_ladder_pays": {"verdict": v2}, "H3_signals_add": {"verdict": v3}}   # the ledger reads only this block
RES["runtime_s"] = round(time.time() - t0)
json.dump(RES, open(f"{H}/RESULT_DRY.json" if DRY else f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
print(json.dumps({k_: RES[k_] for k_ in ("first_test", "H1_ladder_identifies", "H2_ladder_pays", "bottom_specific")}, indent=1, ensure_ascii=False))
print(json.dumps({k_: v_ for k_, v_ in RES["H3_model"].items() if k_ != "top_features"}, indent=1, ensure_ascii=False)); log("done")
