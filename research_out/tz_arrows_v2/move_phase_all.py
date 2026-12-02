"""Descriptive, all 25 T/Z codes: does the bar (and its live arrow ↑ / ↓ / none) sit at the START or the END of a move?
2013-26, raw prices, no outcome claim. Writes move_phase_all.json (read by the explainer page).
Same features as move_phase.py: pre20 (20-bar change before), pos60 (place in the 60-bar close range), and after entry at
the next open: r20, best/worst inside 20 bars, peak day, top_soon (peak ≤ day 3 and r20 < 0), run_on (peak ≥ day 15, best ≥ 5 %)."""
import sys, json, numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{ROOT}/backend")
import tz_arrows
from analytics import paths
from analytics.engine import Store
CODES = ["T1G", "T1", "T2G", "T2", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12",
         "Z1G", "Z1", "Z2G", "Z2", "Z3", "Z4", "Z5", "Z6", "Z7", "Z9", "Z10", "Z11", "Z12"]
live = tz_arrows.RULES["codes"]
tz_arrows.RULES = {"codes": {c: live.get(c, {"families": [], "show": []}) for c in CODES}}
st = Store.get(); tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); yr = np.asarray(st.year)[day]
A = tz_arrows.compute(st, paths, "2013-01-01")
ev = A.row.to_numpy(np.int64); arrow = A.arrow.to_numpy(); code = A.code.to_numpy(); del A
B = pd.read_parquet(paths.BARS, columns=["open", "close"]); o = B.open.to_numpy(float); c = B.close.to_numpy(float); del B


@njit(cache=False)
def feats(ev, o, c, tid):
    n = len(ev); out = np.full((n, 6), np.nan)
    for k in range(n):
        i = ev[k]
        if i < 60 or tid[i - 60] != tid[i] or i + 20 >= len(c) or tid[i + 20] != tid[i] or o[i + 1] <= 0 or c[i - 20] <= 0:
            continue
        lo = c[i - 60:i + 1].min(); hi = c[i - 60:i + 1].max()
        out[k, 0] = (c[i] / c[i - 20] - 1) * 100
        out[k, 1] = (c[i] - lo) / (hi - lo) * 100 if hi > lo else np.nan
        mx = -1.0; at = 0
        for j in range(1, 21):
            if c[i + j] > mx:
                mx = c[i + j]; at = j
        out[k, 2] = (mx / o[i + 1] - 1) * 100
        out[k, 3] = at
        out[k, 4] = (c[i + 20] / o[i + 1] - 1) * 100
        out[k, 5] = (c[i + 1:i + 21].min() / o[i + 1] - 1) * 100
    return out


def frame(rows, F, extra):
    ok = np.isfinite(F).all(1)
    d = pd.DataFrame(F[ok], columns=["pre20", "pos60", "best20", "peak_day", "r20", "worst20"])
    for k, v in extra.items():
        d[k] = v[ok]
    d["era"] = np.where(yr[rows[ok]] <= 2021, "2013-21", "2022-26"); d["year"] = yr[rows[ok]]
    d["top_soon"] = (d.peak_day <= 3) & (d.r20 < 0); d["run_on"] = (d.peak_day >= 15) & (d.best20 >= 5)
    d["low"] = d.pos60 < 33.3; d["top"] = d.pos60 >= 80
    d["r20"] = d.r20.clip(-95, 300)                                           # bad prints only; medians unaffected
    return d


def summ(g):
    return {"n": int(len(g)), "pre20": round(float(g.pre20.median()), 2), "pos60": round(float(g.pos60.median()), 1),
            "low": round(float(g.low.mean() * 100), 1), "top": round(float(g.top.mean() * 100), 1),
            "r20_med": round(float(g.r20.median()), 2), "r20_mean": round(float(g.r20.mean()), 2),
            "win": round(float((g.r20 > 0).mean() * 100), 1), "worst": round(float(g.worst20.median()), 2),
            "best": round(float(g.best20.median()), 2), "top_soon": round(float(g.top_soon.mean() * 100), 1),
            "run_on": round(float(g.run_on.mean() * 100), 1)}


F = feats(ev, o, c, tid)
D = frame(ev, F, {"code": code, "arrow": np.where(arrow == "", "none", arrow)}); del F
# market reference: every stock-day 2013-26 (random 3 M sample, fixed seed)
rng = np.random.default_rng(20261202); cand = np.flatnonzero(yr >= 2013); smp = np.sort(rng.choice(cand, 3_000_000, replace=False))
M = frame(smp, feats(smp, o, c, tid), {})
OUT = {"market": {e: summ(g) for e, g in M.groupby("era")} | {"all": summ(M)},
       "market_year_med": {int(y): round(float(g.r20.median()), 2) for y, g in M.groupby("year")}, "codes": {}}
for cd in CODES:
    d = D[D.code == cd]; R = {"rule": {k: live[cd]["status"].get(k) for k in ("up", "dn")} if cd in live else {}}
    R["all"] = {e: summ(g) for e, g in d.groupby("era")} | {"pooled": summ(d)}
    for a in ("up", "dn", "none"):
        g = d[d.arrow == a]
        if len(g) < 30:
            continue
        R[a] = {e: summ(x) for e, x in g.groupby("era")} | {"pooled": summ(g)}
        z = pd.cut(g.pos60, [-1, 33.3, 66.6, 80, 101], labels=["low", "mid", "upper", "top"])
        R[a]["zones"] = {str(k): {"n": int(len(x)), "share": round(len(x) / len(g) * 100, 1), "r20_med": round(float(x.r20.median()), 2)}
                         for k, x in g.groupby(z, observed=True)}
        R[a]["years"] = {int(y): round(float(x.r20.median()), 2) for y, x in g.groupby("year") if len(x) >= 30}
    nz = pd.cut(d.pos60, [-1, 33.3, 66.6, 80, 101], labels=["low", "mid", "upper", "top"])
    R["none_zone_med"] = {str(k): round(float(x.r20[x.arrow == "none"].median()), 2) for k, x in d.groupby(nz, observed=True) if (x.arrow == "none").sum() >= 30}
    OUT["codes"][cd] = R
    p = R["all"]["pooled"]; print(f"{cd:4s} n={p['n']:>8,} pre20 {p['pre20']:+6.2f} pos60 {p['pos60']:5.1f} low {p['low']:4.1f} top {p['top']:4.1f} "
                                  f"r20 {p['r20_med']:+5.2f} win {p['win']:4.1f} | " +
                                  " ".join(f"{a} n={R[a]['pooled']['n']:,} pos {R[a]['pooled']['pos60']:.0f} r {R[a]['pooled']['r20_med']:+.2f}" for a in ("up", "dn") if a in R), flush=True)
json.dump(OUT, open(f"{ROOT}/research_out/tz_arrows_v2/move_phase_all.json", "w"), indent=1)
print("market", OUT["market"]["all"])
