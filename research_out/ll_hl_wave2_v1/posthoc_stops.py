"""POST-HOC, descriptive (not sealed): the same first-candidate events with wider stops. Same-stop control for each variant."""
import os, sys
RO = "/Users/sachoki/Desktop/sachoki-desktop/research_out"
for p in ("protocol_v2", "hist_1d_v1", "udn_confirm_v1"): sys.path.insert(0, os.path.join(RO, p))
import numpy as np, pandas as pd
from numba import njit
from book2 import Book2, S_
src = open(f"{RO}/ll_hl_wave2_v1/run.py").read()
exec(src[src.index("@njit(cache=False)\ndef sim_one"):src.index("el = np.flatnonzero")])      # sim_one / sim_events / ctrl_mean, unchanged
Bk = Book2(seed=20261207, first="2004-01-02", last="2020-12-31")
E = pd.read_parquet(f"{RO}/ll_hl_wave2_v1/events.parquet"); E = E[E["first"] == 1].reset_index(drop=True); ii = E.ii.to_numpy().astype(np.int64)
el = np.flatnonzero(Bk.ok); cell = pd.MultiIndex.from_arrays([Bk.D[el], Bk.band[el], Bk.aq(el)]); cid, _ = pd.factorize(cell)
members = el[np.argsort(cid, kind="stable")].astype(np.int64); offs = np.r_[0, np.cumsum(np.bincount(cid))].astype(np.int64)
cell_of = np.full(Bk.n, -1, np.int64); cell_of[el] = cid
ent = Bk.o[ii + 1] * (1 + S_); LL = Bk.l[E.ia.to_numpy()]; atr = Bk.atrp[ii] * Bk.c[ii]
V = {"LL (sealed)": 1 - LL / ent, "LL - 1 ATR": 1 - (LL - atr) / ent, "LL - 2 ATR": 1 - (LL - 2 * atr) / ent, "fixed 10 %": np.full(len(E), 0.10), "fixed 15 % (Book)": np.full(len(E), 0.15),
     "fixed 25 %": np.full(len(E), 0.25)}
rows = []
for nm, rk in V.items():
    rk = np.clip(rk, 0.005, 0.40)
    r, s = sim_events(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, ii, Bk.ends_of, rk, S_)
    cm = ctrl_mean(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, Bk.ends_of, members, offs, cell_of[ii], rk, S_)
    for w, lab in (("M", "MINE"), ("V", "VERIFY")):
        m = (E.win == w).to_numpy()
        rows.append({"stop": nm, "win": lab, "risk_med_%": round(np.median(rk[m]) * 100, 1), "stop_hit_%": round(s[m].mean() * 100, 1), "win_%": round((r[m] > 0).mean() * 100, 1),
                     "ret_mean": round(r[m].mean() * 100, 2), "ret_med": round(np.median(r[m]) * 100, 2), "ctrl": round(cm[m].mean() * 100, 2), "A_s": round((r[m] - cm[m]).mean() * 100, 2)})
print(pd.DataFrame(rows).to_string(index=False))
