"""ROW_SCORE3_RAW audit of score A (2022-26 spread +2.37 > in-sample +0.9 → audit before believing it).
1) which rows carry it: each row's token-only vote alone, and the token-only score without that row (equal deciles, raw A20)
2) is it a known state: spread of simple rankers (P:ret60, P:dd60, P:rsi, C:atrq, C:band, C:junk) and the score's spread INSIDE
   atr-quintile × price-band cells and inside junk cells."""
import json, os, sys
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/research_out/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from analytics import paths
from analytics.engine import Store
H = os.path.dirname(os.path.abspath(__file__)); S = 0.0015
z = np.load(f"{H}/data_scores_raw.npz"); el = z["el"]; yr = z["yr"]; NE = len(el)
st = Store.get(); T = json.load(open(f"{H}/tiers_raw.json"))["tiers"]["A"]
R = pd.read_parquet(paths.OUTCOMES, columns=["R_h20"]).R_h20.to_numpy(np.float64)[el]     # lake R_h20 = same A20 definition
pos = np.full(st.N, -1, np.int64); pos[el] = np.arange(NE)
rng = np.random.default_rng(20261124); jit = rng.random(NE) * 1e-3
OOS = yr >= 2022; INS = yr <= 2021
def spread(sc, msk, cells=None):
    if cells is None:
        q = pd.Series(sc[msk] + jit[msk]).rank(pct=True).to_numpy()
    else:
        q = pd.Series(sc[msk] + jit[msk]).groupby(cells[msk]).rank(pct=True).to_numpy()
    b = np.minimum((q * 10).astype(int), 9); v = R[msk]
    return round(float(np.nanmean(v[b == 9]) - np.nanmean(v[b == 0])), 2)
votes = {}
for f, tt in T.items():
    v = np.zeros(NE, np.int8)
    for n, d in tt.items():
        if d["tier"]:
            ix = pos[st.atom_rows(n)]; v[ix[ix >= 0]] += d["tier"]
    if v.any(): votes[f] = np.clip(v, -2, 2)
tok = sum(v.astype(np.float32) for v in votes.values())
print("token-only score A: OOS", spread(tok, OOS), "INS", spread(tok, INS), "| full score A: OOS", spread(z["A"].astype(float), OOS), flush=True)
rows = []
for f, v in votes.items():
    rows.append((f, spread(v.astype(float), OOS), spread(v.astype(float), INS), spread(tok - v, OOS), int((v != 0).sum())))
rows.sort(key=lambda r: r[3])
print("row | alone OOS | alone INS | score WITHOUT it OOS | bars with a vote")
for r in rows[:15]: print(r)
print("…"); 
for r in rows[-5:]: print(r)
dense = {k: np.asarray(st.dense_arr(k))[el].astype(float) for k in ("P:ret60", "P:dd60", "P:rsi", "P:ret20", "C:atrq", "C:band", "C:junk", "P:volr")}
for k, x in dense.items(): print("simple ranker", k, "OOS", spread(x, OOS), "| −", k, spread(-x, OOS), "| INS", spread(x, INS))
cells = (dense["C:atrq"] * 10 + dense["C:band"]).astype(int)
print("score A inside atrq×band cells: OOS", spread(z["A"].astype(float), OOS, cells), "INS", spread(z["A"].astype(float), INS, cells))
cj = dense["C:junk"].astype(int); print("inside junk cells: OOS", spread(z["A"].astype(float), OOS, cj))
c2 = (cells * 10 + dense["P:ret60"]).astype(int); print("inside atrq×band×ret60: OOS", spread(z["A"].astype(float), OOS, c2), "INS", spread(z["A"].astype(float), INS, c2))
print("corr(score A, dense) OOS:", {k: round(float(np.corrcoef(z['A'][OOS], x[OOS])[0, 1]), 3) for k, x in dense.items()})
