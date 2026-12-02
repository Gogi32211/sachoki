"""TZ_ARROWS_INTRA move-phase atlas (descriptive): where a 4H / 1H T/Z bar (and its shown ⚠️ arrow) sits — pre20 (20-bar change before),
pos60 (place in the 60-bar close range), and after entry at the next bar open: r20, best/worst, peak bar (same measures as the 1D atlas,
in bars of the TF). Market reference = every universe bar of the TF. usage: phase_intra.py <4h|1h> → <tf>/move_phase.json"""
import os, sys, json
import numpy as np, pandas as pd
TF = sys.argv[1]; H = os.path.dirname(os.path.abspath(__file__)); ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{ROOT}/backend")
from analytics.engine import Store
yrd = np.asarray(Store.get().year)
CODES = ["T1G", "T1", "T2G", "T2", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12",
         "Z1G", "Z1", "Z2G", "Z2", "Z3", "Z4", "Z5", "Z6", "Z7", "Z9", "Z10", "Z11", "Z12"]
D = pd.read_parquet(f"{H}/data/events_{TF}.parquet", columns=["day", "code", "r20", "pre20", "pos60", "best20", "worst20", "peak20"])
D = D.rename(columns={"r20": "r", "pre20": "pre", "pos60": "pos", "best20": "best", "worst20": "worst", "peak20": "peak_day"})
D["arrow"] = "none"
DEC = json.load(open(f"{H}/{TF}/decisions.json")) if os.path.exists(f"{H}/{TF}/decisions.json") else {}
for cd in CODES:
    f = f"{H}/{TF}/ARROWS_{cd}.parquet"
    if not os.path.exists(f): continue
    A = pd.read_parquet(f); sides = {s for s, v in DEC.get(cd, {}).get("sides", {}).items() if v.get("status") != "none"}
    A = A[A.arrow.isin(sides)]
    D.loc[A.ev_idx.to_numpy(), "arrow"] = A.arrow.to_numpy()
D = D.dropna(subset=["r", "pre", "pos", "best", "worst", "peak_day"])
y = yrd[D.day.to_numpy()]; D["year"] = y; D["era"] = np.where(y <= 2012, "2004-12", np.where(y <= 2021, "2013-21", "2022-26"))
D = D[D.year >= 2004]
D["top_soon"] = (D.peak_day <= 3) & (D.r < 0); D["run_on"] = (D.peak_day >= 15) & (D.best >= 5); D["low"] = D.pos < 33.3; D["top"] = D.pos >= 80


def summ(g):
    return {"n": int(len(g)), "pre": round(float(g.pre.median()), 2), "pos": round(float(g.pos.median()), 1),
            "low": round(float(g.low.mean() * 100), 1), "top": round(float(g.top.mean() * 100), 1),
            "r_med": round(float(g.r.median()), 2), "r_mean": round(float(g.r.mean()), 2), "win": round(float((g.r > 0).mean() * 100), 1),
            "worst": round(float(g.worst.median()), 2), "best": round(float(g.best.median()), 2),
            "top_soon": round(float(g.top_soon.mean() * 100), 1), "run_on": round(float(g.run_on.mean() * 100), 1)}


OUT = {"tf": TF, "horizon_bars": 20, "market": {e: summ(g) for e, g in D.groupby("era")} | {"all": summ(D)},
       "market_year_med": {int(k): round(float(g.r.median()), 2) for k, g in D.groupby("year")}, "codes": {}}
for cd in CODES:
    d = D[D.code == cd]
    if len(d) < 100: continue
    R = {"rule": {s: v.get("status") for s, v in DEC.get(cd, {}).get("sides", {}).items()}}
    R["all"] = {e: summ(g) for e, g in d.groupby("era")} | {"pooled": summ(d)}
    R["years_beat"] = {int(k): round(float(g.r.median() - OUT["market_year_med"][int(k)]), 2) for k, g in d.groupby("year") if len(g) >= 30}
    for a in ("up", "dn", "none"):
        g = d[d.arrow == a]
        if len(g) < 30: continue
        R[a] = {e: summ(x) for e, x in g.groupby("era")} | {"pooled": summ(g)}
    OUT["codes"][cd] = R
    p = R["all"]["pooled"]; yb = R["years_beat"]
    print(f"{TF} {cd:4s} n={p['n']:>9,} pre {p['pre']:+6.2f} pos {p['pos']:5.1f} r {p['r_med']:+5.2f} win {p['win']:4.1f} beat {sum(v > 0 for v in yb.values())}/{len(yb)} | "
          + " ".join(f"{a} n={R[a]['pooled']['n']:,} pos {R[a]['pooled']['pos']:.0f} r {R[a]['pooled']['r_med']:+.2f}" for a in ("up", "dn") if a in R), flush=True)
json.dump(OUT, open(f"{H}/{TF}/move_phase.json", "w"), indent=1)
print("market", OUT["market"]["all"])
