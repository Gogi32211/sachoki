"""DELIST_V1 step 1c — tune the price-continuity rule against its false-match control (no outcome)."""
import os, json, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
exec(open(f"{H}/renames.py").read().split("def link(shift):")[0])     # reuse loading (S, starts, st_si)
def link(shift, tol, gap, vlo, excl_pinned):
    out = {}
    for t, ei, cl, v20, en, rg in zip(S.ticker, S.ei, S.c_last, S.v20, S.ended, S.range20):
        if not en or not (cl > 0) or (excl_pinned and rg <= 0.03): continue
        lo, hi = np.searchsorted(st_si, ei + 1 + shift), np.searchsorted(st_si, ei + gap + shift, side="right")
        cands = []
        for k in range(lo, hi):
            r = starts.iloc[k]
            if r.ticker == t or not (r.o_first > 0) or not (v20 > 0): continue
            dp = abs(r.o_first / cl - 1); vr = r.v5 / v20
            if dp <= tol and vlo <= vr <= 1 / vlo: cands.append((dp, r.ticker))
        if len(cands) == 1: out[t] = cands[0][1]                       # unique candidate only
    return out
rows = []
for tol in (0.01, 0.02, 0.03):
    for gap in (1, 2):
        for vlo in (1 / 3, 0.5):
            r = link(0, tol, gap, vlo, True); cc = link(40, tol, gap, vlo, True)
            rows.append({"tol": tol, "gap": gap, "vlo": round(vlo, 2), "real": len(r), "ctrl": len(cc), "fb": r.get("FB")})
            print(rows[-1], flush=True)
json.dump(rows, open(f"{H}/RENAMES_TUNE.json", "w"), indent=1)
