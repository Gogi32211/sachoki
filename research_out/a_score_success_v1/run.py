"""A_SCORE_SUCCESS_V1 (descriptive, 2026-11-30, user "ki, daiwye"): how successful is HIGH 🎚 A as a buy signal?
Plan approved: ladder by same-day A decile / top 1 % / A >= 30; h20 (A's exit) + Book60 (live exit, lake path-sim); raw, market-excess M,
win %, median, MFE/MAE; bottom-catch (fire-bar low = min low of t..t+20). Controls: day × band × ATR-q matched (lake A2), and
oversold-matched (day × RSI-q × dd60-q cells, top-A vs the rest). 2004-21 = in-sample (points fitted), 2022-26 = seen OOS.
Pre-registered 'works' (2022-26 top decile, h20 M): >= +0.19 and block bound > 0, >= 4/5 years > 0, median M > 0, >= half survives both matchings.
Scores: research_out/row_score3/data_scores_freeze_v3.npz (live v3 points; el = lake/bars_1d rows)."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{ROOT}/research_out/protocol_v2")
from analytics import paths
from analytics.engine import Store
from book2 import block_bound
st = Store.get(); N = st.N
z = np.load(f"{ROOT}/research_out/row_score3/data_scores_freeze_v3.npz"); el = z["el"]; A = z["A"].astype(float)
O = pd.read_parquet(paths.OUTCOMES, columns=["d", "R_h20", "R_book60", "A_h20", "A_book60", "MFE60", "MAE60", "eligible", "band"])
assert len(O) == N
d_all = O.d.astype(str).to_numpy(); day = np.asarray(st.day).astype(np.int64); elig = O.eligible.to_numpy(bool)
for k in ("R_h20", "R_book60"):
    print(k, "describe", O[k].describe().round(4).to_dict(), flush=True)
SCALE = 100.0 if O.R_h20.abs().median() < 0.5 else 1.0          # fractions → %
nd = len(st.days)
def mkt(r):
    ok = elig & np.isfinite(r); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], r[ok], minlength=nd)
    return r - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
OUT = {}
for k in ("h20", "book60"):
    r = O[f"R_{k}"].to_numpy(float) * SCALE; OUT[k] = {"R": r[el], "M": mkt(r)[el], "A2": O[f"A_{k}"].to_numpy(float)[el] * SCALE}
mfe = O.MFE60.to_numpy(float)[el] * SCALE; mae = O.MAE60.to_numpy(float)[el] * SCALE
dd = d_all[el]; yr = z["yr"]; band = O.band.to_numpy()[el]
rsiq = np.asarray(st.dense_arr("P:rsi"))[el]; ddq = np.asarray(st.dense_arr("P:dd60"))[el]
# bottom catch: low[t] <= min(low[t+1..t+20]) on the same chain
L = pd.read_parquet(paths.BARS, columns=["low"]).low.to_numpy(float); tid = np.asarray(st.tid)
@njit(cache=False)
def bottom(L, tid, idx, H):
    out = np.full(len(idx), -1, np.int8)
    for k in range(len(idx)):
        b = idx[k]
        if b + H >= len(L) or tid[b + H] != tid[b]: continue
        m = 1e300
        for q in range(b + 1, b + H + 1):
            if L[q] < m: m = L[q]
        out[k] = 1 if L[b] <= m else 0
    return out
bot = bottom(L, tid, el, 20)
# same-day deciles / top 1 % (jittered ties, seed 20261124)
rng = np.random.default_rng(20261124); q = pd.Series(A + rng.random(len(A)) * 1e-3).groupby(dd).rank(pct=True).to_numpy()
dec = np.minimum((q * 10).astype(int), 9) + 1; top1 = q >= 0.99; ge30 = A >= 30
del O
def stats(mask, k):
    X = OUT[k]; m = mask & np.isfinite(X["M"])
    if m.sum() < 50: return None
    x = X["M"][m]; dm = pd.Series(x).groupby(dd[m]).mean()
    return {"n": int(m.sum()), "days": int(len(dm)), "raw": round(float(np.mean(X["R"][m])), 3), "raw_med": round(float(np.median(X["R"][m])), 3),
            "win": round(float((X["R"][m] > 0).mean() * 100), 1), "M": round(float(x.mean()), 3), "M_med": round(float(np.median(x)), 3),
            "M_daymean": round(float(dm.mean()), 3), "A2": round(float(np.nanmean(X["A2"][m])), 3)}
res = {"meta": {"scale": SCALE, "rows": int(len(el))}}
for per, pm in (("2004-21", yr <= 2021), ("2022-26", yr >= 2022)):
    R_ = {}
    for k in ("h20", "book60"):
        R_[k] = {f"dec{i}": stats(pm & (dec == i), k) for i in range(1, 11)}
        R_[k]["top1%"] = stats(pm & top1, k); R_[k]["A>=30"] = stats(pm & ge30, k); R_[k]["all"] = stats(pm, k)
    for nm, msk in (("dec10", dec == 10), ("top1%", top1), ("A>=30", ge30), ("dec1", dec == 1), ("all", np.ones(len(A), bool))):
        m = pm & msk & (bot >= 0)
        R_.setdefault("bottom_catch", {})[nm] = round(float(bot[m].mean() * 100), 1) if m.sum() else None
        m2 = pm & msk & np.isfinite(mfe)
        R_.setdefault("mfe_mae_med", {})[nm] = [round(float(np.median(mfe[m2])), 2), round(float(np.median(mae[m2])), 2)] if m2.sum() else None
    # oversold-matched: inside day × RSI-q × dd60-q cells, dec10 vs the rest of the scored bars
    for k in ("h20", "book60"):
        X = OUT[k]; m = pm & np.isfinite(X["R"]) & (rsiq >= 0) & (ddq >= 0)
        cell = pd.Series(dd[m]).astype(str) + "|" + pd.Series(rsiq[m]).astype(str) + "|" + pd.Series(ddq[m]).astype(str)
        r = pd.Series(X["R"][m]); t = pd.Series(dec[m] == 10)
        g = pd.DataFrame({"c": cell.values, "r": r.values, "t": t.values}).groupby(["c", "t"]).r.mean().unstack()
        g = g.dropna(); R_.setdefault("oversold_matched_dec10_minus_rest", {})[k] = {"cells": int(len(g)), "delta": round(float((g[True] - g[False]).mean()), 3)}
        rest = pm & np.isfinite(X["R"]) & (dec != 10)
        R_.setdefault("unmatched_dec10_minus_rest", {})[k] = round(float(np.nanmean(X["R"][pm & (dec == 10)]) - np.nanmean(X["R"][rest])), 3)
    # by year + block bound (h20 M, dec10)
    m = pm & (dec == 10) & np.isfinite(OUT["h20"]["M"])
    R_["years_dec10_h20_M"] = {str(y): round(float(v), 3) for y, v in pd.Series(OUT["h20"]["M"][m]).groupby(yr[m]).mean().items()}
    R_["block_bound_dec10_h20_M"] = round(block_bound(OUT["h20"]["M"][m], dd[m], 0.05, +1), 3)
    R_["bands_dec10_h20_M"] = {nm: round(float(np.nanmean(OUT["h20"]["M"][m & (band == b)])), 3) for b, nm in enumerate(("<$21", "$21-89", ">=$89"))}
    res[per] = R_
    print("\n=====", per, json.dumps({k: R_[k] for k in R_ if k not in ("h20", "book60")}, ensure_ascii=False), flush=True)
    for k in ("h20", "book60"):
        print(f"  [{k}]", {kk: (v["M"], v["M_med"], v["win"], v["A2"]) if v else None for kk, v in R_[k].items()}, flush=True)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); print("wrote RESULT.json")
