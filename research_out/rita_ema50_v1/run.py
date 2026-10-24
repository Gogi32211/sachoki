"""RITA_EMA50_V1 — are RITA entry signals near EMA50 better? (k=2). See spec.json. Research only.
usage: backend/.venv/bin/python research_out/rita_ema50_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); R = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd
from common import Book, edge_fires, ci_mean, ci_diff, window, MINE, VERIFY, log

ENTRY = ["LBR", "BRK", "BCONT", "TCE", "TCBR", "PCONT", "BR"]
SETUP = ["BASE", "TEST", "TCPB", "TCR", "PB", "RC", "CMP", "DCL", "4BR"]
BUCKETS = [(0, 0.5), (0.5, 1.0), (1.0, 2.0), (2.0, 4.0), (4.0, 1e9)]
Bk = Book(seed=20261025); rng = Bk.rng
ema50 = pd.Series(Bk.c).groupby(Bk.tk).transform(lambda s: s.ewm(span=50, adjust=False).mean()).to_numpy()
dist = (Bk.c - ema50) / (Bk.atrp * Bk.c)

S = pd.read_parquet(os.path.join(R, "data", "rita_signals.parquet"))
S["i"] = Bk.index_of(S.ticker, S.date); S = S[S.i.notna()].copy(); S["i"] = S.i.astype(np.int64)
S = S[Bk.ok[S.i.to_numpy()]].reset_index(drop=True)
S["adj"] = Bk.adj(S.i.to_numpy()); S = S[np.isfinite(S.adj.to_numpy())].reset_index(drop=True)
S["d"] = Bk.D[S.i.to_numpy()]; S["dist"] = dist[S.i.to_numpy()]; S["ad"] = S.dist.abs()
cs = S.rita.str.split()
S["entry"] = cs.apply(lambda z: next((c for c in ENTRY if c in z), ""))
E = S[(S.entry != "") & np.isfinite(S.dist.to_numpy())].reset_index(drop=True)
log("entry bars", len(E), "near share", round(float((E.ad <= 1).mean()), 3), "far share", round(float((E.ad > 2).mean()), 3))


def mstat(g, lvl=95):
    d = g.d.to_numpy(); x = g.adj.to_numpy(); out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w); out[nm] = ci_mean(rng, x[m], d[m], lvl) + [int(m.sum())]
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["years"] = {y: round(float(np.nanmean(x[mv & (y4 == y)])), 3) for y in ("2024", "2025", "2026") if (mv & (y4 == y)).any()}
    return out


def ladder(g):
    mv = window(g.d.to_numpy(), VERIFY)
    return [[f"{a}-{b if b < 1e8 else '+'}", round(float(g.adj[mv & (g.ad > a - 1e-12) & (g.ad <= b)].mean()), 3) if a == 0 else
             round(float(g.adj[mv & (g.ad > a) & (g.ad <= b)].mean()), 3), int((mv & (g.ad > a) & (g.ad <= b)).sum())]
            for a, b in BUCKETS]


def monotone(lad):
    v = [x[1] for x in lad]; viol = sum(1 for k in range(len(v) - 1) if v[k + 1] > v[k])
    return viol <= 1


RES = {"seal": SEAL}
near = E[E.ad <= 1.0]
RES["T1"] = mstat(near, 95)
RES["ladder_entry"] = ladder(E)
mono = monotone(RES["ladder_entry"])
RES["T1"]["PASS"] = bool(RES["T1"]["VERIFY"][0] >= 1 and RES["T1"]["VERIFY"][1] > 0 and RES["T1"]["MINE"][0] > 0
                         and sum(z > 0 for z in RES["T1"]["years"].values()) >= 2 and mono)
t2 = {}
for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
    g = E[window(E.d.to_numpy(), w) & ((E.ad <= 1) | (E.ad > 2)).to_numpy()]
    y = g.adj.to_numpy() - g.groupby("entry").adj.transform("mean").to_numpy(); f = (g.ad <= 1).to_numpy(); d = g.d.to_numpy()
    t2[nm] = ci_diff(rng, y[f], d[f], y[~f], d[~f]) + [int(f.sum()), int((~f).sum())]
    if nm == "VERIFY":
        y4 = d.astype("U4")
        t2["years"] = {yy: round(float(y[f & (y4 == yy)].mean() - y[~f & (y4 == yy)].mean()), 3) for yy in ("2024", "2025", "2026")}
t2["PASS"] = bool(t2["VERIFY"][0] >= 1 and t2["VERIFY"][1] > 0 and t2["MINE"][0] > 0 and sum(z > 0 for z in t2["years"].values()) >= 2 and mono)
RES["T2"] = t2
RES["ladder_monotone"] = mono
log("T1", RES["T1"]); log("T2", t2); log("ladder", RES["ladder_entry"], "monotone", mono)
desc = {"per_code": {c: ladder(E[E.entry == c]) for c in ENTRY}}
mv = window(E.d.to_numpy(), VERIFY)
desc["above_vs_below_near"] = {"above": round(float(E.adj[mv & (E.ad <= 1) & (E.dist > 0)].mean()), 3),
                               "below": round(float(E.adj[mv & (E.ad <= 1) & (E.dist <= 0)].mean()), 3)}
Ssetup = S[np.isfinite(S.dist.to_numpy())]
desc["setup_codes"] = {c: ladder(Ssetup[cs.loc[Ssetup.index].apply(lambda z: c in z)]) for c in SETUP}
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i"); F["adj"] = Bk.adj(F.i.to_numpy()); F["d"] = Bk.D[F.i.to_numpy()]
F["ad"] = np.abs(dist[F.i.to_numpy()]); F = F[np.isfinite(F.adj.to_numpy()) & np.isfinite(F.ad.to_numpy())]
desc["edge_fires_ladder"] = ladder(F)
RES["descriptive"] = desc
RES["verdict"] = "FORWARD_CANDIDATE" if (RES["T1"]["PASS"] or t2["PASS"]) else "NULL"
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(RES["verdict"]); print("near/far shares logged above")
for c, l in desc["per_code"].items(): print(c, l)
print("above/below near", desc["above_vs_below_near"])
for c, l in desc["setup_codes"].items(): print(c, l)
print("EDGE", desc["edge_fires_ladder"])
