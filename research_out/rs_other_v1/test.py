"""RS_OTHER_V1 — the sealed test (spec.json / SPEC.md). Needs data/rs_fires.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/rs_other_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
from scipy.stats import binomtest
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound                                             # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2
bk = Book21(first="2004-01-02", last="2026-10-28")
X = pd.read_parquet(f"{H}/data/rs_fires.parquet"); X = X[X.rs_known.fillna(False).astype(bool)]
r = bk.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); X = X[r >= 0].copy(); X["r"] = r[r >= 0]
X = X[bk.ok[X.r] & np.isfinite(bk.A2[X.r])]; X["a"] = bk.A2[X.r]; X["rs"] = X.rs.astype(bool)
log("fires", len(X), "RS share", round(float(X.rs.mean()), 3))
dm = X.groupby(["setup", "d", "rs"]).a.mean().unstack().dropna()
P = (dm[True] - dm[False]).rename("diff").reset_index()
P["y"] = P.d.str[:4]
inw = lambda d, w: (d >= WIN[w][0]) & (d <= WIN[w][1])
P = P[inw(P.d, "MINE") | inw(P.d, "VERIFY")]
log("pairs", len(P), "setups", P.setup.nunique())

mine, ver = P[inw(P.d, "MINE")]["diff"].mean(), P[inw(P.d, "VERIFY")]["diff"].mean()
pooled = P["diff"].mean()
lb = block_bound(P["diff"].to_numpy(), P.d.to_numpy(), ALPHA, side=+1)
lb = lb[0] if isinstance(lb, tuple) else lb
yr = P.groupby("y")["diff"].mean(); v = yr.to_numpy()
ys = P.groupby("y")["diff"].sum(); share = float((ys.clip(lower=0) / ys.clip(lower=0).sum()).max()) if (ys > 0).any() else 1.0
stop = mine < 0.25
sup1 = pooled >= 0.5 and lb > 0 and mine > 0 and ver > 0 and (yr > 0).sum() >= 12 and share <= 0.25
weak1 = pooled >= 0.3 and lb > 0
R = {"seal": SEAL, "pairs": int(len(P)),
     "H1_POOLED": {"MINE": round(float(mine), 3), "VERIFY": round(float(ver), 3), "pooled": round(float(pooled), 3),
                   "block_lb": round(float(lb), 3), "years_pos": f"{int((yr > 0).sum())}/{len(yr)}", "max_year_share": round(share, 3),
                   "years": {k: round(float(x), 2) for k, x in yr.items()},
                   "same_sign_next_year": round(float(np.mean(np.sign(v[:-1]) == np.sign(v[1:]))), 2),
                   "lag1_r": round(float(np.corrcoef(v[:-1], v[1:])[0, 1]), 2),
                   "eras": {e: round(float(P[(P.y >= a) & (P.y <= b)]["diff"].mean()), 3) for e, a, b in
                            (("2004-07", "2004", "2007"), ("2008-14", "2008", "2014"), ("2015-21", "2015", "2021"))},
                   "verdict": "STOP" if stop else ("SUPPORTED" if sup1 else ("WEAK" if weak1 else "NULL"))}}
per = {}
for s, g in P.groupby("setup"):
    per[s] = {"pairs": int(len(g)), "mean": round(float(g["diff"].mean()), 3),
              "MINE": round(float(g[inw(g.d, "MINE")]["diff"].mean()), 3) if inw(g.d, "MINE").any() else None,
              "VERIFY": round(float(g[inw(g.d, "VERIFY")]["diff"].mean()), 3) if inw(g.d, "VERIFY").any() else None,
              "rs_share": round(float(X[X.setup == s].rs.mean()), 3)}
big = {s: x for s, x in per.items() if x["pairs"] >= 100}
npos = sum(1 for x in big.values() if x["mean"] > 0)
p_sign = binomtest(npos, len(big), 0.5, alternative="greater").pvalue if big else 1.0
sh = npos / len(big) if big else np.nan
R["H2_BREADTH"] = {"setups_ge100_pairs": len(big), "positive": npos, "share": round(sh, 3), "sign_p": round(float(p_sign), 4),
                   "verdict": "STOP" if stop else ("SUPPORTED" if (sh >= 0.70 and p_sign < ALPHA) else "NULL")}
R["per_setup"] = dict(sorted(per.items(), key=lambda kv: -kv[1]["mean"]))
log("H1", {k: x for k, x in R["H1_POOLED"].items() if k != "years"})
log("years", R["H1_POOLED"]["years"])
log("H2", R["H2_BREADTH"])
for s, x in R["per_setup"].items():
    log(f"  {s:28s}", x)
R["k_pass"] = int(R["H1_POOLED"]["verdict"] == "SUPPORTED") + int(R["H2_BREADTH"]["verdict"] == "SUPPORTED")
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
log("done", R["H1_POOLED"]["verdict"], R["H2_BREADTH"]["verdict"])
