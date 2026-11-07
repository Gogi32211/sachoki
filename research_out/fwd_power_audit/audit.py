"""FWD power audit, step 2: per forward study — design size (window, events) from its spec, SE from the empirical real-signal curve
(curve.json: SE = c_L · n^b, b ≈ −0.25 because fires cluster in time), minimal detectable effect (80 % power) and the chance the
sealed bar is met if the true effect equals the bar (×1) or twice the bar (×2). Daily-contrast designs use their own variance
(RS_AGE from stats2, MOM60 / TUG from their dry runs). Order-of-magnitude, assumptions listed per row; no forward data read."""
import os, json
from math import erf, sqrt
H = os.path.dirname(os.path.abspath(__file__))
C = json.load(open(os.path.join(H, "curve.json")))["fit"]
ncdf = lambda x: 0.5 * (1 + erf(x / sqrt(2)))
def nppf(p):
    lo, hi = -10.0, 10.0
    for _ in range(80):
        m = (lo + hi) / 2; lo, hi = (m, hi) if ncdf(m) < p else (lo, m)
    return (lo + hi) / 2
def se_events(L, n):
    k = min(C, key=lambda x: abs(int(x) - L)); return C[k]["c"] * n ** C[k]["b"]
# name, window trading days, events assumed (spec minimum unless noted), |bar|, one-sided alpha, se override, note
S = [
 ("ACCTR_FWD_V1", 110, 150, 1.0, 0.05, None, "veto, n min 150"),
 ("BASECOMP_FWD_V1", 110, 300, 0.5, 0.05, None, "n min 300"),
 ("BL_U4_FWD_V1", 450, 300, 0.5, 0.10, None, "h10 delta; 300 events assumed"),
 ("CONF20_FWD_V1", 110, 20000, 0.5, 0.05, None, "bottom-decile bars, n large"),
 ("CYCLE_Z2T1_FWD_V1", 110, 100, 1.0, 0.05, None, "n min 100"),
 ("EXPLOSION_FWD_V1", 110, 300, 0.0, 0.05, None, "CI below 0 only; 300 assumed"),
 ("GEX_FWD_V1", 115, 300, 1.0, 0.0125, None, "alpha 0.05/4, n min 300"),
 ("LAYER_SCORE_FWD_V1/V2, LSG_FWD_V1", 115, 100000, 0.0, 0.05, None, "every liquid bar; decile contrast"),
 ("LL_RS_FWD_V1", 115, 1000, 0.0, 0.025, None, "two-sided 0.05/2, n min 1000"),
 ("MOM60_FWD_V1", 500, None, 0.5, 0.05, 0.60, "daily spread; dry run 2023-26 SE ≈ 0.44 over ~900 d → 0.60 over 500 d"),
 ("NORSS_TURN_TRAP_FWD_V1", 235, 1500, 0.0, 0.05, None, "veto, TRAP2 n min 1500"),
 ("PBRC_FWD_V1", 110, 300, 0.3, 0.05, None, "n min 300"),
 ("PINNED_FWD_V1", 110, 150, 1.0, 0.05, None, "veto, n min 150"),
 ("RECENT_CTX_FWD_V1", 250, 500, 0.5, 0.05, None, "per context ~500 fires assumed; BH over 95 makes it harder"),
 ("RS_AGE_FWD_V1", 250, None, 0.3, 0.05, 0.546, "daily contrast LRV (stats2)"),
 ("RS_DR_DEFAULT_FWD_V1", 125, 5000, 0.5, 0.05, None, "RS/DR-gated Edge fires, ~5000 assumed"),
 ("RTB_EXT_FWD_V1", 250, 3000, 1.0, 0.05, None, "veto, ~3000 RTB fires assumed"),
 ("S2D_RALLY_FWD_V1", 125, 500, 0.5, 0.05, None, "veto, ~500 fires assumed"),
 ("SHAKEOUT_IGNITION_FWD_V1", 250, 300, 0.0, 0.05, None, "CI excl. 0, n min 300"),
 ("TUG_FWD_V1", 500, None, 0.25, 0.10, 0.24, "daily; dry 2016-17 −0.66 p 0.003 → SE ≈ 0.24"),
]
out = []
for nm, L, n, thr, a, se_o, note in S:
    se = se_o if se_o is not None else se_events(L, n)
    za, zb = nppf(1 - a), nppf(0.8); mde = (za + zb) * se; need = max(thr, za * se)
    p1 = 1 - ncdf((need - thr) / se) if thr > 0 else None
    p2 = 1 - ncdf((need - 2 * thr) / se) if thr > 0 else None
    out.append({"study": nm, "window_days": L, "events": n, "bar": thr, "alpha": a, "SE": round(se, 2), "MDE": round(mde, 2),
                "P_if_true_eq_bar": None if p1 is None else round(p1, 2), "P_if_true_2x_bar": None if p2 is None else round(p2, 2),
                "verdict": ("OK" if mde <= max(thr, 0.5) * 1.0 else "WEAK" if mde <= 2 * max(thr, 0.5) else "UNDERPOWERED"), "note": note})
json.dump({"curve": C, "rows": out}, open(os.path.join(H, "RESULT.json"), "w"), indent=1)
for r in out:
    print(f"{r['study'][:34]:34s} L{r['window_days']:4d} n {str(r['events']):>6s} bar {r['bar']:.2f} SE {r['SE']:.2f} MDE {r['MDE']:.2f} P1 {r['P_if_true_eq_bar']} P2 {r['P_if_true_2x_bar']} {r['verdict']}")
