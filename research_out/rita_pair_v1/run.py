"""RITA_PAIR_V1 — same-logic RITA code as a booster / filter inside an Edge family (k=5). See spec.json.
usage: backend/.venv/bin/python research_out/rita_pair_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); R = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd
from common import Book, edge_fires, ci_diff, window, MINE, VERIFY, log

SP = json.load(open(f"{H}/spec.json"))
Bk = Book(seed=20261025); rng = Bk.rng; tk = Bk.tk; D = Bk.D
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i").reset_index(drop=True)
F["adj"] = Bk.adj(F.i.to_numpy()); F = F[np.isfinite(F.adj.to_numpy())].reset_index(drop=True)
F["band"] = Bk.band[F.i.to_numpy()]
S = pd.read_parquet(os.path.join(R, "data", "rita_signals.parquet"))
RM = {(t, d): set(c.split()) for t, d, c in zip(S.ticker, S.date, S.rita)}


def rita_near(i, codes, back=2):
    out = set()
    for k in range(0, back + 1):
        j = i - k
        if j < 0 or tk[j] != tk[i]:
            break
        out |= RM.get((tk[j], D[j]), set())
    return bool(out & codes)


RES = {"seal": SEAL}
for pid, p in SP["pairs"].items():
    ec, rc = set(p["edge_codes"]), set(p["rita"])
    G = F[F.codes.str.split().apply(lambda z: bool(ec & set(z)))].reset_index(drop=True)
    w = np.array([rita_near(i, rc) for i in G.i.to_numpy()]); w0 = np.array([rita_near(i, rc, 0) for i in G.i.to_numpy()])
    d = G.d.to_numpy(); x = G.adj.to_numpy(); out = {"n_family": int(len(G)), "share_with": round(float(w.mean()), 4)}
    for nm, win in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, win)
        out[nm] = ci_diff(rng, x[m & w], d[m & w], x[m & ~w], d[m & ~w], 98 if nm == "VERIFY" else 95) + [int((m & w).sum()), int((m & ~w).sum())]
        out[nm + "_means"] = [round(float(np.nanmean(x[m & w])), 3) if (m & w).any() else None, round(float(np.nanmean(x[m & ~w])), 3)]
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["years"] = {y: round(float(np.nanmean(x[mv & w & (y4 == y)]) - np.nanmean(x[mv & ~w & (y4 == y)])), 3)
                    for y in ("2024", "2025", "2026") if (mv & w & (y4 == y)).any()}
    out["same_day_only_verify"] = ci_diff(rng, x[mv & w0], d[mv & w0], x[mv & ~w0], d[mv & ~w0]) + [int((mv & w0).sum())] if (mv & w0).sum() > 30 else None
    out["bands_verify"] = {lab: [round(float(np.nanmean(x[mv & w & (G.band.to_numpy() == b)]) - np.nanmean(x[mv & ~w & (G.band.to_numpy() == b)])), 3),
                                 int((mv & w & (G.band.to_numpy() == b)).sum())]
                           for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+")) if (mv & w & (G.band.to_numpy() == b)).sum() > 0}
    v, mi = out["VERIFY"], out["MINE"]
    out["PASS"] = bool(v[0] >= 1.0 and v[1] > 0 and mi[0] > 0 and sum(z > 0 for z in out["years"].values()) >= 2 and v[3] >= 300)
    RES[pid] = out
    log(pid, p["edge_codes"], "+", p["rita"], json.dumps({k: out[k] for k in ("n_family", "share_with", "VERIFY", "VERIFY_means", "MINE", "MINE_means", "years", "PASS")}))
RES["verdict"] = "BOOSTER_CANDIDATE" if any(RES[k]["PASS"] for k in SP["pairs"]) else "NULL"
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(RES["verdict"])
for k in SP["pairs"]: print(k, "same-day", RES[k]["same_day_only_verify"], "bands", RES[k]["bands_verify"])
