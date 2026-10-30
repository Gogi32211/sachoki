"""CONF_HIST_V1 — the sealed test (SPEC.md, 19b506e). Requires data/conf_hist.parquet (build.py) and a passed parity check (PARITY.json)."""
import os, sys, json, time
import numpy as np, pandas as pd
from scipy.stats import spearmanr
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2                                                          # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
MINE, VER, HOLD = ("2004-01-02", "2012-12-31"), ("2013-01-02", "2021-12-31"), ("2022-01-03", "2026-10-28")
ALPHA = 0.05 / 3
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
assert json.load(open(f"{H}/PARITY.json"))["pass"], "parity check not passed"

bk = Book2(first="2004-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; o, h, l, c = bk.o, bk.h, bk.l, bk.c
X = pd.read_parquet(f"{H}/data/conf_hist.parquet")
TKU, TKC = np.unique(tk, return_inverse=True); DAYS = np.unique(D); DC = np.searchsorted(DAYS, D)
KEYS = TKC.astype(np.int64) * 10000 + DC; ORD = np.argsort(KEYS, kind="stable"); SK = KEYS[ORD]


def rows_of(tick, dd):
    tick = np.asarray(tick); dd = np.asarray(dd).astype(str)
    xt = np.searchsorted(TKU, tick); ok = xt < len(TKU); ok[ok] &= TKU[xt[ok]] == tick[ok]
    xdc = np.searchsorted(DAYS, dd); okd = xdc < len(DAYS); okd[okd] &= DAYS[xdc[okd]] == dd[okd]
    q = xt.astype(np.int64) * 10000 + xdc; pos = np.minimum(np.searchsorted(SK, q), len(SK) - 1); hit = ok & okd & (SK[pos] == q)
    return np.where(hit, ORD[pos], -1)


fi = rows_of(X.ticker.to_numpy(), X.d.to_numpy()); j = np.maximum(fi, 0)
sh = (fi >= 0) & (np.abs(X.close.to_numpy() / X.open.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.high.to_numpy() / X.low.to_numpy() - h[j] / l[j]) < 1e-3)
CONF = np.full(n, np.nan); CONF[fi[sh]] = X.conf.to_numpy()[sh]
log("CONF on frame", int(np.isfinite(CONF).sum()), "shape ok", round(float(sh.mean()), 4)); del X
U = bk.ok & np.isfinite(A2) & np.isfinite(CONF)
idx = np.arange(n); W = {w: bk.in_window(idx, *r) for w, r in (("MINE", MINE), ("VERIFY", VER), ("HOLDOUT", HOLD))}
MV = W["MINE"] | W["VERIFY"]; Y = D.astype("U4")
LO, HI = U & (CONF <= -17), U & (CONF >= 10)
mean = lambda m: float(np.nanmean(A2[m]))


def contrast(xa, da, xb, db_, q, nb=5000, mb=20, seed=20261124, block=True):
    days = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db_)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for b in range(nb):
        if block:
            ix = np.empty(N, np.int64); i = 0
            while i < N:
                s0 = rng.integers(N); L = rng.geometric(1 / mb); kk = min(L, N - i); ix[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
        else:
            ix = rng.integers(0, N, N)
        out[b] = sa[ix].sum() / max(wa[ix].sum(), 1e-9) - sb[ix].sum() / max(wb[ix].sum(), 1e-9)
    return float(np.percentile(out, q))


res = {"spec": "SPEC.md (19b506e)", "dist": {}}
for w in W:
    m = U & W[w]; x = CONF[m]
    res["dist"][w] = {"n": int(m.sum()), "zero": round(float((x == 0).mean()), 4), "le_m17": round(float((x <= -17).mean()), 4), "ge_10": round(float((x >= 10).mean()), 4),
                      "p10_p50_p90": [round(float(v), 2) for v in np.percentile(x, [10, 50, 90])]}
log("dist", res["dist"])
ft = {"LO_minus_U": round(mean(LO & W["MINE"]) - mean(U & W["MINE"]), 3), "HI_minus_U": round(mean(HI & W["MINE"]) - mean(U & W["MINE"]), 3)}
stop = ft["LO_minus_U"] > -0.5 and ft["HI_minus_U"] < 0.5
res["first_test"] = {**ft, "STOP": bool(stop)}; log("first test", res["first_test"])
res["tests"] = {}
for nm, arm, side in (("H1_veto_bottom", LO, -1), ("H2_booster_top", HI, +1)):
    A_, B_ = arm & MV, U & MV
    dl = mean(A_) - mean(B_)
    yy = (pd.Series(A2[A_]).groupby(Y[A_]).mean() - pd.Series(A2[B_]).groupby(Y[B_]).mean()).dropna()
    pos_ = (side * yy).clip(lower=0); share = float(pos_.max() / max(pos_.sum(), 1e-9))
    mi = mean(arm & W["MINE"]) - mean(U & W["MINE"]); ve = mean(arm & W["VERIFY"]) - mean(U & W["VERIFY"])
    qq = 100 * ALPHA if side > 0 else 100 * (1 - ALPHA)
    bound = contrast(A2[A_], D[A_], A2[B_], D[B_], qq); dbound = contrast(A2[A_], D[A_], A2[B_], D[B_], qq, block=False)
    nd = len(np.unique(D[A_])); nt = len(np.unique(tk[A_]))
    ok = (not stop) and side * dl >= 0.5 and side * bound > 0 and side * mi > 0 and side * ve > 0 and int((side * yy > 0).sum()) >= 12 and share <= 0.25 and nd >= 200 and nt >= 100
    r = {"n": int(A_.sum()), "delta": round(dl, 3), "arm_A2": round(mean(A_), 3), "U_A2": round(mean(B_), 3), "MINE": round(mi, 3), "VERIFY": round(ve, 3),
         "HOLDOUT": round(mean(arm & W["HOLDOUT"]) - mean(U & W["HOLDOUT"]), 3), "block_bound": round(bound, 3), "day_bound": round(dbound, 3),
         "years_claimed": f"{int((side * yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3), "days": nd, "tickers": nt,
         "median_arm": round(float(np.nanmedian(A2[A_])), 3), "yearly": {k: round(float(v), 2) for k, v in yy.items()},
         "verdict": "SUPPORTED" if ok else ("WEAK" if (not stop and side * dl >= 0.3 and side * dbound > 0) else "NULL")}
    res["tests"][nm] = r; log(nm, r["verdict"], "Δ", r["delta"], "M/V/H", r["MINE"], r["VERIFY"], r["HOLDOUT"], "bound", r["block_bound"], "yrs", r["years_claimed"], "n", r["n"])
# H3 bins
cuts = np.unique(np.quantile(CONF[U & W["MINE"]], np.arange(1, 10) / 10)); BIN = np.searchsorted(cuts, CONF, side="right")
lad = {}
for w in W:
    m = U & W[w]; s = pd.Series(A2[m]).groupby(BIN[m]).mean(); lad[w] = {int(k): round(float(v), 3) for k, v in s.items()}
nb_ = len(cuts) + 1; top, bot = BIN == nb_ - 1, BIN == 0
rho = {w: round(float(spearmanr(list(lad[w].keys()), list(lad[w].values())).correlation), 3) for w in ("MINE", "VERIFY")}
spread = {w: round(lad[w].get(nb_ - 1, np.nan) - lad[w].get(0, np.nan), 3) for w in W}
A_, B_ = U & MV & top, U & MV & bot
b3 = contrast(A2[A_], D[A_], A2[B_], D[B_], 100 * ALPHA)
ok3 = (not stop) and spread["MINE"] >= 1 and spread["VERIFY"] >= 1 and rho["MINE"] >= 0.6 and rho["VERIFY"] >= 0.6 and b3 > 0
res["tests"]["H3_ranking"] = {"cuts": [round(float(x), 2) for x in cuts], "ladder": lad, "spearman": rho, "top_minus_bottom": spread, "block_bound": round(b3, 3),
                              "verdict": "PASS" if ok3 else "NULL"}
log("H3", res["tests"]["H3_ranking"])
# descriptive: price bands, edge fires
res["price_bands_MV"] = {bl: {"LO": [int((LO & MV & (bk.band == b)).sum()), round(mean(LO & MV & (bk.band == b)) - mean(U & MV & (bk.band == b)), 3)],
                              "HI": [int((HI & MV & (bk.band == b)).sum()), round(mean(HI & MV & (bk.band == b)) - mean(U & MV & (bk.band == b)), 3)]}
                         for b, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}
EF = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); ei = rows_of(EF.ticker.to_numpy(), EF.d.to_numpy()); EF["i"] = ei
EF = EF[EF.i >= 0]; EF = EF[U[EF.i.to_numpy()]].drop_duplicates(["setup", "i"]); ii = EF.i.to_numpy()
EF["A2"] = A2[ii]; EF["conf"] = CONF[ii]; EF["W"] = np.select([W["MINE"][ii], W["VERIFY"][ii]], ["MINE", "VERIFY"], "")
EF = EF[EF.W != ""]; core = EF.setup.str.contains("🏆RS|🕐DR|Coil-Floor")
def efs(F):
    lo_ = F.conf <= -17
    return {"n": int(len(F)), "share_vetoed": round(float(lo_.mean()), 4), "A2_vetoed": round(float(F.A2[lo_].mean()), 3), "A2_kept": round(float(F.A2[~lo_].mean()), 3),
            "A2_all": round(float(F.A2.mean()), 3), "by_window_vetoed_minus_kept": {w: round(float(F.A2[lo_ & (F.W == w)].mean() - F.A2[~lo_ & (F.W == w)].mean()), 3) for w in ("MINE", "VERIFY")}}
res["edge_fires_2004_21"] = {"all_setups": efs(EF), "core_RS_DR_Coil": efs(EF[core])}
log("edge fires", res["edge_fires_2004_21"])
res["verdict_summary"] = {k: v["verdict"] for k, v in res["tests"].items()} | {"first_test": "STOP" if stop else "pass"}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
