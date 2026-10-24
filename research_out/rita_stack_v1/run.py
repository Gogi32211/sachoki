"""RITA_STACK_V1 — several RITA signals on one bar (k=2). See spec.json. Research only.
usage: backend/.venv/bin/python research_out/rita_stack_v1/run.py <seal16>"""
import os, sys, json, hashlib
from collections import Counter
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); R = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd
from common import Book, edge_fires, ci_mean, ci_diff, window, MINE, VERIFY, log

SP = json.load(open(f"{H}/spec.json"))["codes"]
ENTRY = set(SP["entry"]); A, B, C = set(SP["script_A"]), set(SP["script_B"]), set(SP["script_C"])
Bk = Book(seed=20261025); rng = Bk.rng
S = pd.read_parquet(os.path.join(R, "data", "rita_signals.parquet"))
S["i"] = Bk.index_of(S.ticker, S.date); S = S[S.i.notna()].copy(); S["i"] = S.i.astype(np.int64)
S = S[Bk.ok[S.i.to_numpy()]].reset_index(drop=True)
ix = S.i.to_numpy(); S["adj"] = Bk.adj(ix); S["d"] = Bk.D[ix]; S["band"] = Bk.band[ix]
S = S[np.isfinite(S.adj.to_numpy())].reset_index(drop=True)
cs = S.rita.str.split()
S["n_entry"] = cs.apply(lambda z: len(ENTRY & set(z)))
S["n_scripts"] = cs.apply(lambda z: int(bool(A & set(z))) + int(bool(B & set(z))) + int(bool(C & set(z))))
EF = edge_fires(); EK = set(zip(EF.ticker, EF.d)); S["edge"] = [(t, d) in EK for t, d in zip(S.ticker, S.d)]
log("RITA bars", len(S))


def stat(g):
    d = g.d.to_numpy(); x = g.adj.to_numpy(); out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w); out[nm] = ci_mean(rng, x[m], d[m]) + [int(m.sum())]
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["years"] = {y: round(float(np.nanmean(x[mv & (y4 == y)])), 3) for y in ("2024", "2025", "2026") if (mv & (y4 == y)).any()}
    return out


def passed(o):
    v, mi = o["VERIFY"], o["MINE"]
    return bool(v[0] >= 1.0 and v[1] > 0 and mi[0] > 0 and sum(z > 0 for z in o["years"].values()) >= 2)


RES = {"seal": SEAL}
RES["T1"] = stat(S[S.n_entry >= 2]); RES["T1"]["PASS"] = passed(RES["T1"])
RES["T2"] = stat(S[S.n_scripts >= 2]); RES["T2"]["PASS"] = passed(RES["T2"])
log("T1", RES["T1"]); log("T2", RES["T2"])
desc = {}
desc["ladder_entry"] = {k: stat(S[(S.n_entry == k) if k < 3 else (S.n_entry >= 3)]) for k in (1, 2, 3)}
desc["ladder_scripts"] = {k: stat(S[S.n_scripts == k]) for k in (1, 2, 3)}


def diff(f, g_):
    d = S.d.to_numpy(); x = S.adj.to_numpy(); m = window(d, VERIFY)
    return ci_diff(rng, x[m & f], d[m & f], x[m & g_], d[m & g_])


desc["entry2_vs_1_verify"] = diff((S.n_entry >= 2).to_numpy(), (S.n_entry == 1).to_numpy())
desc["scripts2_vs_1_verify"] = diff((S.n_scripts >= 2).to_numpy(), (S.n_scripts == 1).to_numpy())
multi = S[S.rita.str.split().str.len() >= 2]
top = Counter(multi.rita).most_common(10)
desc["top_combos"] = {k: {**stat(S[S.rita == k]), "count": v} for k, v in top}
for nm, msk in (("T1", S.n_entry >= 2), ("T2", S.n_scripts >= 2)):
    desc[f"{nm}_with_edge"] = stat(S[msk & S.edge]); desc[f"{nm}_no_edge"] = stat(S[msk & ~S.edge])
    g = S[msk & window(S.d.to_numpy(), VERIFY)]
    desc[f"{nm}_bands_verify"] = {lab: [round(float(g.adj[g.band == b].mean()), 3), int((g.band == b).sum())]
                                  for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
RES["descriptive"] = desc
RES["verdict"] = "FORWARD_CANDIDATE" if (RES["T1"]["PASS"] or RES["T2"]["PASS"]) else "NULL"
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(RES["verdict"]); print("T1", RES["T1"]); print("T2", RES["T2"])
for k, v in desc["ladder_entry"].items(): print("entry", k, v["VERIFY"], "MINE", v["MINE"][0])
for k, v in desc["ladder_scripts"].items(): print("scripts", k, v["VERIFY"], "MINE", v["MINE"][0])
print("2v1 entry", desc["entry2_vs_1_verify"], "2v1 scripts", desc["scripts2_vs_1_verify"])
for k, v in desc["top_combos"].items(): print(f"{k:28s}", v["count"], v["VERIFY"][:1], v["VERIFY"][3:], "MINE", v["MINE"][0])
for nm in ("T1", "T2"): print(nm, "edge", desc[f"{nm}_with_edge"]["VERIFY"][:1], "no edge", desc[f"{nm}_no_edge"]["VERIFY"][:1], desc[f"{nm}_bands_verify"])
