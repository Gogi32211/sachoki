"""V4 / V4-U100 / V4-UF for every stored bar (data/v4_signals.parquet fired keys, 2021-05..2026-10) — the same arithmetic as
frontend src/lib/v4Score.js (v4FromKeys over the catalogue, v4Unique with src/lib/v4UniqueMap.json), on the weights snapshot
v4_weights_snapshot.json (exported from the app bundle). No returns are read.
Writes data/scores.parquet (ticker, date, v4, u100, uf, n_fired).
usage: backend/.venv/bin/python research_out/v4u_v1/scores.py [TICKER]   (a ticker → print its last 300 bars for the parity check)"""
import json
import os
import sys

import numpy as np
import pandas as pd

H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
W = json.load(open(f"{H}/v4_weights_snapshot.json"))
MAP = json.load(open(f"{ROOT}/frontend/src/lib/v4UniqueMap.json"))
TW, IMP, FAM = MAP["twin"], {k: set(v) for k, v in MAP["implied_by"].items()}, MAP["family"]


def score_keys(keys: str):
    ks = [k for k in (keys or "").split() if k in W]
    v4 = sum(W[k] for k in ks)
    fired = {k for k in ks if W[k] != 0}
    keep = [k for k in fired if not (IMP.get(k) and IMP[k] & fired)]

    def vote(gf):
        g = {}
        for k in keep:
            gid = gf(k); w = W[k]; p, n = g.get(gid, (0.0, 0.0))
            g[gid] = (max(p, w), min(n, w))
        return sum(p + n for p, n in g.values())
    u100 = vote(lambda k: TW.get(k, k))
    uf = vote(lambda k: FAM.get(TW.get(k, k), TW.get(k, k)))
    return v4, u100, uf, len(fired)


if __name__ == "__main__":
    flt = [("ticker", "=", sys.argv[1])] if len(sys.argv) > 1 else None
    S = pd.read_parquet(f"{ROOT}/data/v4_signals.parquet", columns=["ticker", "date", "v4_keys"], filters=flt)
    R = np.array([score_keys(k) for k in S.v4_keys.to_numpy()], dtype=float)
    S = S.drop(columns="v4_keys").assign(v4=R[:, 0], u100=R[:, 1], uf=R[:, 2], n_fired=R[:, 3].astype(int))
    if flt:
        print(S.tail(300)[["date", "v4", "u100"]].tail(12).to_string(index=False))
        print(json.dumps({"last300_v4": S.v4.tail(300).astype(int).tolist(), "last300_u": S.u100.tail(300).astype(int).tolist()}))
    else:
        os.makedirs(f"{H}/data", exist_ok=True)
        S.to_parquet(f"{H}/data/scores.parquet", index=False)
        print("rows", len(S), S[["v4", "u100", "uf"]].describe().round(2).to_string())
