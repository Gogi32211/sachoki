"""pre-seal (history is SEEN — power only, no verdict): daily M series of each arm 2004-26 → stats2.power for 250 / 500 forward days."""
import json, os, sys
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H); sys.path.insert(0, os.path.join(os.path.dirname(H), "protocol_v2"))
from arms import ARMS, OVERLAP, Store, fires, outcome_M
from stats2 import power
st = Store.get(); r, M, sym, d, mat = outcome_M(st); last = len(st.days) - 1; out = {}
F = {a: fires(st, t, "2004-01-01", "2026-12-31") for a, t in {**ARMS, **OVERLAP}.items()}
for a in ARMS:
    R = F[a]; ok = np.isfinite(M[R]) & (mat[R] >= 0) & (mat[R] <= last); R = R[ok]
    x = pd.Series(-M[R]).groupby(d[R]).mean()                     # sign flipped: veto effect as a positive number
    dup = pd.Series(list(zip(sym[R], d[R]))).duplicated().sum()
    p = power(x.to_numpy(), 500, alpha=0.025, bar_mean=0.19, true_effects=(0.19, 0.5, 1.0))
    out[a] = {"events": int(len(R)), "days": int(len(x)), "fires_per_day_median": float(pd.Series(d[R]).value_counts().median()),
              "dup_sym_d": int(dup), "M_event_mean": round(float(M[R].mean()), 3), "power_500d": p}
    print(a, json.dumps(out[a]), flush=True)
c1, c3, s2d = (set(F[k].tolist()) for k in ("C1", "C3", "S2D_gate_atom"))
out["overlap"] = {"C1∩C3 / C1": round(len(c1 & c3) / len(c1), 3), "C1∩C3 / C3": round(len(c1 & c3) / len(c3), 3),
                  "C3∩S2D / C3": round(len(c3 & s2d) / len(c3), 3)}
print(out["overlap"]); json.dump(out, open(f"{H}/POWER.json", "w"), indent=1, ensure_ascii=False)
