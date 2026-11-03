"""VOL7_SPIKE_VETO_V1 post-hoc audit (descriptive): is the 'fewer +15 % hits' after a spike just LESS MOVEMENT both ways?
(the spike bar inflates ATR14 → the event is matched to a more volatile ATR-quintile cell, then volatility decays).
Per arm, 2022-26: P(+15 % first), P(−15 % first), P(neither in 60 bars), each minus the cell mean; realised 60-bar range / ATR at t."""
import os, sys
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, H)
import json, numpy as np, pandas as pd  # noqa: E401,E402
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402


@njit(cache=False)
def first15(o, h, l, idx, ends_of):
    out = np.zeros(len(idx), np.int8)            # 1 up first, -1 down first, 0 neither
    for k in range(len(idx)):
        i = idx[k]; end = min(i + 61, ends_of[i])
        if i + 1 >= end:
            continue
        e = o[i + 1]; dn = 0.85 * e; up = 1.15 * e
        for q in range(i + 1, end):
            if (q > i + 1 and o[q] <= dn) or l[q] <= dn:
                out[k] = -1; break
            if (q > i + 1 and o[q] >= up) or h[q] >= up:
                out[k] = 1; break
    return out


bk = Book21(first="2022-01-03", last="2026-10-28")
V = pd.read_parquet(f"{ROOT}/data/vol7_signals.parquet", columns=["ticker", "date", "mr", "sg"])
r = bk.rows_of("sym", V.ticker.to_numpy(), V.date.to_numpy()); k = r >= 0
mr = np.full(bk.n, -1, np.int16); sg = np.full(bk.n, -1, np.int16); mr[r[k]] = V.mr.to_numpy()[k]; sg[r[k]] = V.sg.to_numpy()[k]
U = bk.ok & np.isfinite(bk.A2) & (bk.atrp <= 0.10) & (mr >= 0) & (sg >= 0)
el = np.flatnonzero(U); el = el[bk.in_window(el, "2022-01-03", "2026-07-31")]
f = first15(bk.o, bk.h, bk.l, el.astype(np.int64), bk.ends_of)
cell = pd.MultiIndex.from_arrays([bk.D[el], bk.band[el], bk.aq(el)])
out = {}
atr_prev = np.r_[np.nan, bk.atrp[:-1]]
for nm, arm in (("M6", mr[el] == 6), ("MR+", (mr[el] - sg[el]) >= 2), ("M5", mr[el] == 5), ("M1-M2", (mr[el] == 1) | (mr[el] == 2))):
    rec = {}
    for lab, v in (("up_first", f == 1), ("down_first", f == -1), ("neither", f == 0)):
        cm = pd.Series(v.astype(float)).groupby(cell).transform("mean").to_numpy()
        rec[lab] = {"rate": round(float(v[arm].mean()), 3), "minus_cell_pp": round(float((v[arm] - cm[arm]).mean() * 100), 2)}
    rec["atr_t_over_atr_t-1_median"] = round(float(np.nanmedian(bk.atrp[el][arm] / atr_prev[el][arm])), 3)
    rec["n"] = int(arm.sum())
    out[nm] = rec
json.dump(out, open(f"{H}/AUDIT_TWOSIDE.json", "w"), indent=1)
print(json.dumps(out, indent=1))
