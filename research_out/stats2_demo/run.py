"""stats2 demo (2026-11-07, descriptive re-analysis — no new edge claim):
A. Fama-MacBeth for RS_AGE_V1: held RS (AGE >= 21) vs fresh (1-20) among RS-intact rows, controls = dummies of P:ret60, P:e200, P:rsi,
   C:atrq, C:band (all at t). B. same for LEADER_BASE_V1's state with RS as a control. C. power of RS_AGE_FWD_V1 (250 forward days)."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(RO, "protocol_v2"))
import numpy as np, pandas as pd
from analytics.engine import Store
from stats2 import fmb, power, dummies
st = Store.get(); N = st.N; days = np.asarray(st.days)
day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid); A = np.asarray(st.Akind["book60"], np.float64)
ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
dn = lambda k: np.asarray(st.dense_arr(k)).astype(np.int64)
q60, e200, rsi, atrq, band, rs = dn("P:ret60"), dn("P:e200"), dn("P:rsi"), dn("C:atrq"), dn("C:band"), dn("C:rs")
CTRL = np.hstack([dummies(q60), dummies(e200), dummies(rsi), dummies(atrq), dummies(band)]).astype(np.float32)
di = lambda d: int(np.searchsorted(days, d))
WIN = {"MINE": (di("2004-01-02"), di("2012-12-31") - 61), "VERIFY": (di("2013-01-02"), di("2021-12-31") - 61), "HOLDOUT": (di("2022-01-03"), di("2026-10-28") - 61)}
on = rs == 1; cs = np.r_[True, tid[1:] != tid[:-1]]; s0 = on & (cs | ~np.r_[False, on[:-1]])
idx = np.arange(N); AGE = np.where(on, idx - np.maximum.accumulate(np.where(s0, idx, 0)) + 1, 0)
R = {}
held = (AGE >= 21).astype(np.float32)
R["A_RS_AGE_held_vs_fresh"], B1, D1 = fmb(A, day, held, CTRL, ok & on & (q60 >= 0), windows=WIN, day_labels=days)
print("A", json.dumps({k: v for k, v in R["A_RS_AGE_held_vs_fresh"].items() if k != "by_year"}))
F = pd.read_parquet(os.path.join(RO, "leader_base_v1", "data", "feat.parquet"))
STATE = ((F.rs == 1) & (F.e200ok == 1) & (F.hibase == 1) & (F.rsiok == 1) & (F.r60top == 0)).to_numpy().astype(np.float32); del F
CTRL2 = np.hstack([CTRL, (rs == 1).astype(np.float32)[:, None]])
R["B_LEADER_state_beyond_RS"], _, _ = fmb(A, day, STATE, CTRL2, ok & (q60 >= 0) & (rs >= 0), windows=WIN, day_labels=days)
print("B", json.dumps({k: v for k, v in R["B_LEADER_state_beyond_RS"].items() if k != "by_year"}))
# C. power of RS_AGE_FWD_V1: the daily contrast it reads (X2 day means), history 2013-26
U = ok & on & (q60 >= 0); key = day * 5 + q60
Y = U & (AGE <= 20); O = U & (AGE >= 21)
cm = pd.Series(A[Y]).groupby(key[Y]).mean(); X2 = np.full(N, np.nan); X2[O] = A[O] - cm.reindex(key[O]).to_numpy()
m = O & np.isfinite(X2) & (day >= di("2013-01-02"))
daily = pd.Series(X2[m]).groupby(day[m]).mean().to_numpy()
R["C_power_RS_AGE_FWD"] = power(daily, 250, alpha=0.05, bar_mean=0.3, true_effects=(0.2, 0.3, 0.38, 0.48, 0.58))
print("C", json.dumps(R["C_power_RS_AGE_FWD"]))
json.dump(R, open(os.path.join(H, "RESULT.json"), "w"), indent=1, default=float)
