"""TZ_ARROWS_TF move-phase atlas (descriptive, no outcome claim): does a WEEKLY / MONTHLY T/Z bar (and its ↑ / ↓ / none arrow from
run_tf.py) sit at the START or the END of a move? Same measures as tz_arrows_v2/move_phase_all.py, scaled to the timeframe, on daily lake
rows at the period's last day (entry next open):
  1w: pre = change over the previous 20 trading days (4 weeks), pos = place in the previous 60-day close range (12 weeks), after = 20 days
  1m: pre = 63 days (3 months), pos = 252-day range (12 months), after = 63 days
  top_soon = peak within the first 15 % of the horizon and r_h < 0; run_on = peak in the last 25 % and best ≥ 5 % (1w) / 10 % (1m).
usage: phase_tf.py <1w|1m> → <tf>/move_phase.json"""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
TF = sys.argv[1]; ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
HOR, PRE, RNG, RUN = {"1w": (20, 20, 60, 5.0), "1m": (63, 63, 252, 10.0)}[TF]
CODES = ["T1G", "T1", "T2G", "T2", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12",
         "Z1G", "Z1", "Z2G", "Z2", "Z3", "Z4", "Z5", "Z6", "Z7", "Z9", "Z10", "Z11", "Z12"]
st = Store.get(); tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); yr = np.asarray(st.year)[day]
B = pd.read_parquet(paths.BARS, columns=["open", "close"]); o = B.open.to_numpy(float); c = B.close.to_numpy(float); del B
T = pd.read_parquet(f"{H}/data/tf_codes_{TF}.parquet", columns=["row", "code"]); T = T[T.code.isin(CODES)]
DEC = json.load(open(f"{H}/{TF}/decisions.json")) if os.path.exists(f"{H}/{TF}/decisions.json") else {}
arrow = np.full(len(T), "none", dtype=object); rows = T.row.to_numpy(np.int64); codes = T.code.to_numpy()
for cd in CODES:
    f = f"{H}/{TF}/ARROWS_{cd}.parquet"
    if not os.path.exists(f): continue
    A = pd.read_parquet(f); sides = {s for s, v in DEC.get(cd, {}).get("sides", {}).items() if v.get("status") != "none"}
    m = dict(zip(A.row.to_numpy(np.int64), A.arrow.to_numpy()))
    k = np.flatnonzero(codes == cd)
    arrow[k] = [m.get(r, "") if m.get(r, "") in sides else "none" for r in rows[k]]
    arrow[k] = np.where(arrow[k] == "", "none", arrow[k])


@njit(cache=False)
def feats(ev, o, c, tid, HOR, PRE, RNG):
    n = len(ev); out = np.full((n, 6), np.nan)
    for k in range(n):
        i = ev[k]
        if i < RNG or tid[i - RNG] != tid[i] or i + HOR >= len(c) or tid[i + HOR] != tid[i] or o[i + 1] <= 0 or c[i - PRE] <= 0:
            continue
        lo = c[i - RNG:i + 1].min(); hi = c[i - RNG:i + 1].max()
        out[k, 0] = (c[i] / c[i - PRE] - 1) * 100
        out[k, 1] = (c[i] - lo) / (hi - lo) * 100 if hi > lo else np.nan
        mx = -1.0; at = 0
        for j in range(1, HOR + 1):
            if c[i + j] > mx:
                mx = c[i + j]; at = j
        out[k, 2] = (mx / o[i + 1] - 1) * 100
        out[k, 3] = at
        out[k, 4] = (c[i + HOR] / o[i + 1] - 1) * 100
        out[k, 5] = (c[i + 1:i + HOR + 1].min() / o[i + 1] - 1) * 100
    return out


def frame(rr, F, extra):
    ok = np.isfinite(F).all(1)
    d = pd.DataFrame(F[ok], columns=["pre", "pos", "best", "peak_day", "r", "worst"])
    for k, v in extra.items():
        d[k] = v[ok]
    y = yr[rr[ok]]; d["year"] = y; d["era"] = np.where(y <= 2012, "2004-12", np.where(y <= 2021, "2013-21", "2022-26"))
    d["top_soon"] = (d.peak_day <= max(1, round(0.15 * HOR))) & (d.r < 0); d["run_on"] = (d.peak_day >= 0.75 * HOR) & (d.best >= RUN)
    d["low"] = d.pos < 33.3; d["top"] = d.pos >= 80; d["r"] = d.r.clip(-95, 300)
    return d


def summ(g):
    return {"n": int(len(g)), "pre": round(float(g.pre.median()), 2), "pos": round(float(g.pos.median()), 1),
            "low": round(float(g.low.mean() * 100), 1), "top": round(float(g.top.mean() * 100), 1),
            "r_med": round(float(g.r.median()), 2), "r_mean": round(float(g.r.mean()), 2), "win": round(float((g.r > 0).mean() * 100), 1),
            "worst": round(float(g.worst.median()), 2), "best": round(float(g.best.median()), 2),
            "top_soon": round(float(g.top_soon.mean() * 100), 1), "run_on": round(float(g.run_on.mean() * 100), 1)}


D = frame(rows, feats(rows, o, c, tid, HOR, PRE, RNG), {"code": codes, "arrow": arrow})
# market reference = every complete period bar of this TF (all codes incl. NONE) — the TF's own "any bar"
TA = pd.read_parquet(f"{H}/data/tf_codes_{TF}.parquet", columns=["row"]).row.to_numpy(np.int64)
M = frame(TA, feats(TA, o, c, tid, HOR, PRE, RNG), {})
OUT = {"tf": TF, "horizon_days": HOR, "pre_days": PRE, "range_days": RNG, "market": {e: summ(g) for e, g in M.groupby("era")} | {"all": summ(M)},
       "market_year_med": {int(y): round(float(g.r.median()), 2) for y, g in M.groupby("year")}, "codes": {}}
for cd in CODES:
    d = D[D.code == cd]
    if len(d) < 100: continue
    R = {"rule": {s: v.get("status") for s, v in DEC.get(cd, {}).get("sides", {}).items()}}
    R["all"] = {e: summ(g) for e, g in d.groupby("era")} | {"pooled": summ(d)}
    R["years_beat"] = {int(y): round(float(g.r.median() - OUT["market_year_med"][int(y)]), 2) for y, g in d.groupby("year") if len(g) >= 30}
    for a in ("up", "dn", "none"):
        g = d[d.arrow == a]
        if len(g) < 30: continue
        R[a] = {e: summ(x) for e, x in g.groupby("era")} | {"pooled": summ(g)}
        z = pd.cut(g.pos, [-1, 33.3, 66.6, 80, 101], labels=["low", "mid", "upper", "top"])
        R[a]["zones"] = {str(k): {"n": int(len(x)), "share": round(len(x) / len(g) * 100, 1), "r_med": round(float(x.r.median()), 2)} for k, x in g.groupby(z, observed=True)}
    OUT["codes"][cd] = R
    p = R["all"]["pooled"]
    print(f"{TF} {cd:4s} n={p['n']:>8,} pre {p['pre']:+6.2f} pos {p['pos']:5.1f} low {p['low']:4.1f} top {p['top']:4.1f} r {p['r_med']:+5.2f} win {p['win']:4.1f} | "
          + " ".join(f"{a} n={R[a]['pooled']['n']:,} pos {R[a]['pooled']['pos']:.0f} r {R[a]['pooled']['r_med']:+.2f}" for a in ("up", "dn") if a in R), flush=True)
json.dump(OUT, open(f"{H}/{TF}/move_phase.json", "w"), indent=1)
print("market", OUT["market"]["all"])
