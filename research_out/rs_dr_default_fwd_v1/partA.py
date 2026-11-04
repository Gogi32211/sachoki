"""RS_DR_DEFAULT_FWD_V1 — part A, descriptive (2004-21 already seen in hindsight by VARIANT_SWITCH_V1): parent fires of each
family split by whether the same (ticker, d) also carries a 🏆RS or 🕐DR variant of that family; same-date contrast, by year."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21
FAM = {k: v for k, v in json.load(open(f"{RO}/variant_switch_v1/spec.json"))["families"].items() if k != "note"}
bk = Book21(first="2004-01-02", last="2026-10-28")
X = pd.read_parquet(f"{RO}/variant_switch_v1/data/fam.parquet")
r = bk.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); X = X[r >= 0].copy(); X["r"] = r[r >= 0]
X = X[bk.ok[X.r] & np.isfinite(bk.A2[X.r])]; X["a"] = bk.A2[X.r]
OUT = {}; PAIRS = []
for fam, opts in FAM.items():
    g = X[X.family == fam]
    gate_opts = [o for o in opts[1:] if "🏆RS" in o or "🕐DR" in o]
    gk = set(zip(*[g[g.setup.isin(gate_opts)][c] for c in ("ticker", "d")]))
    p = g[g.setup == opts[0]].drop_duplicates("r").copy()
    p["gated"] = [(t, d) in gk for t, d in zip(p.ticker, p.d)]
    dm = p.groupby(["d", "gated"]).a.mean().unstack()
    if True not in dm or False not in dm:
        continue
    dm = dm.dropna(); dd = (dm[True] - dm[False]).rename("diff").reset_index(); dd["family"] = fam; PAIRS.append(dd)
    OUT[fam] = {"gate_variants": gate_opts, "gated_share": round(float(p.gated.mean()), 3), "paired_days": int(len(dd)),
                "delta": round(float(dd["diff"].mean()), 3)}
P = pd.concat(PAIRS); P["y"] = P.d.str[:4]
yr = P.groupby("y")["diff"].mean(); v = yr.to_numpy()
era = lambda a, b: round(float(P[(P.y >= a) & (P.y <= b)]["diff"].mean()), 3)
OUT["_pooled"] = {"pairs": int(len(P)), "delta": round(float(P["diff"].mean()), 3),
                  "years": {k: round(float(x), 2) for k, x in yr.items()}, "pos_years": f"{int((v > 0).sum())}/{len(v)}",
                  "same_sign_next_year": round(float(np.mean(np.sign(v[:-1]) == np.sign(v[1:]))), 2),
                  "eras": {"2004-07": era("2004", "2007"), "2008-14": era("2008", "2014"), "2015-21": era("2015", "2021")},
                  "families_positive": f"{sum(1 for k, x in OUT.items() if not k.startswith('_') and x['delta'] > 0)}/{sum(1 for k in OUT if not k.startswith('_'))}"}
json.dump(OUT, open(f"{H}/PARTA.json", "w"), indent=1, ensure_ascii=False)
for k, x in OUT.items():
    print(k, x)
