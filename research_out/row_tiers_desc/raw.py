"""ROW_TIERS_DESC raw — user 2026-11-29: "bazartan saertod ar unda shevadarot … tviton tickeris charti unda izrdebodes".
Per token of one Superchart row: the ticker's OWN raw Book60 return (entry next open +15 bp, 15 % stop, ATR trail, 60 bars; lake
outcomes R_book60) and raw h20 — mean, median, win % (> 0) — on lake-eligible bars, by period 2004-12 / 2013-21 / 2022-26.
Context only (not in the rule): the same numbers for ALL eligible bars.
Tier rule (raw, fixed before the run, periods 2004-12 and 2013-21; 2022-26 = check):
  ✓✓ +2: mean ≥ +2 % and win ≥ 55 % in both · ✓ +1: mean > 0 and win ≥ 50 % in both · ✗✗ −2: mean ≤ −2 % in both · ✗ −1: mean < 0 in both · else 0.
usage: python raw.py <family prefix, e.g. bar_line5:>"""
import json, os, sys
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import numpy as np, pandas as pd
from analytics import paths
from analytics.engine import Store
pref = sys.argv[1]
st = Store.get()
O = pd.read_parquet(paths.OUTCOMES, columns=["R_book60", "R_h20"])
R60 = O.R_book60.to_numpy(np.float32); R20 = O.R_h20.to_numpy(np.float32); del O
el = np.asarray(st.elig); yr = st.year[np.asarray(st.day)]
P = {"04-12": (2004, 2012), "13-21": (2013, 2021), "22-26": (2022, 2026)}
def stats(r):
    out = {}
    y = yr[r]
    for p, (lo, hi) in P.items():
        m = (y >= lo) & (y <= hi); x = R60[r[m]]; x = x[np.isfinite(x)]; z = R20[r[m]]; z = z[np.isfinite(z)]
        out[p] = {"n": int(len(x)), "mean": round(float(x.mean()), 2) if len(x) else None, "med": round(float(np.median(x)), 2) if len(x) else None,
                  "win": round(float((x > 0).mean() * 100), 1) if len(x) else None, "h20": round(float(z.mean()), 2) if len(z) else None,
                  "h20win": round(float((z > 0).mean() * 100), 1) if len(z) else None}
    return out
def tier(s):
    a, b = s["04-12"], s["13-21"]
    if not a["n"] or not b["n"] or a["n"] < 100 or b["n"] < 100: return 0
    if a["mean"] >= 2 and b["mean"] >= 2 and a["win"] >= 55 and b["win"] >= 55: return 2
    if a["mean"] > 0 and b["mean"] > 0 and a["win"] >= 50 and b["win"] >= 50: return 1
    if a["mean"] <= -2 and b["mean"] <= -2: return -2
    if a["mean"] < 0 and b["mean"] < 0: return -1
    return 0
res = {"ALL": stats(np.flatnonzero(el))}
names = sorted(n for n in st.idx if n.startswith(pref))
for n in names:
    r = st.atom_rows(n); r = r[el[r]]
    s = stats(r); s["tier"] = tier(s); res[n] = s
    print(n, json.dumps(s, ensure_ascii=False), flush=True)
json.dump(res, open(f"raw_{pref.strip(':|').replace('|', '_')}.json", "w"), indent=1, ensure_ascii=False)
