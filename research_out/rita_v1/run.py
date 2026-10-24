"""RITA_V1 — do the RITA entry codes pay? (k=7). See spec.json. Research only.
usage: backend/.venv/bin/python research_out/rita_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); R = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd
from common import Book, edge_fires, ci_mean, window, MINE, VERIFY, log

ENTRY = ["LBR", "BRK", "BCONT", "TCE", "TCBR", "PCONT", "BR"]
SETUP = ["BASE", "COMP", "TEST", "TCPB", "TCR", "PB", "RC", "CMP", "DCL", "4BR"]
LVL = 100 - 2 * 100 * 0.05 / 7            # one-sided 0.714th percentile lower bound

Bk = Book(seed=20261025); rng = Bk.rng
S = pd.read_parquet(os.path.join(R, "data", "rita_signals.parquet"))
S["i"] = Bk.index_of(S.ticker, S.date); S = S[S.i.notna()].copy(); S["i"] = S.i.astype(np.int64)
S = S[Bk.ok[S.i.to_numpy()]].reset_index(drop=True)
ix = S.i.to_numpy(); S["adj"] = Bk.adj(ix); S["ret"] = Bk.ret(ix); S["d"] = Bk.D[ix]; S["band"] = Bk.band[ix]
S = S[np.isfinite(S.adj.to_numpy())].reset_index(drop=True)
EF = edge_fires(); EK = set(zip(EF.ticker, EF.d))
S["edge"] = [(t, d) in EK for t, d in zip(S.ticker, S.d)]
log("RITA signal rows in Book.ok", len(S))


def stats(g, level=95):
    d = g.d.to_numpy(); x = g.adj.to_numpy(); out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w)
        out[nm] = ci_mean(rng, x[m], d[m], level if nm == "VERIFY" else 95) + [int(m.sum())]
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["years"] = {y: [round(float(np.nanmean(x[mv & (y4 == y)])), 3), int((mv & (y4 == y)).sum())]
                    for y in ("2024", "2025", "2026") if (mv & (y4 == y)).any()}
    out["raw_mean_verify"] = round(float(np.nanmean(g.ret.to_numpy()[mv])), 3) if mv.any() else None
    out["stop_share_verify"] = round(float((g.ret.to_numpy()[mv] <= -15.149).mean()), 3) if mv.any() else None
    return out


RES = {"seal": SEAL, "n_rows": int(len(S)), "entry": {}, "setup": {}}
for code in ENTRY + SETUP:
    g = S[S.rita.str.split().apply(lambda z: code in z)]
    st = stats(g, LVL if code in ENTRY else 95)
    st["no_edge"] = stats(g[~g.edge]) if (~g.edge).sum() > 50 else None
    st["with_edge"] = stats(g[g.edge]) if g.edge.sum() > 50 else None
    st["edge_share"] = round(float(g.edge.mean()), 3)
    st["bands_verify"] = {lab: [round(float(np.nanmean(g.adj[(g.band == b) & window(g.d.to_numpy(), VERIFY)])), 3),
                                int(((g.band == b) & window(g.d.to_numpy(), VERIFY)).sum())]
                          for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
    if code in ENTRY:
        v, mi = st["VERIFY"], st["MINE"]
        st["PASS"] = bool(v[0] >= 1.0 and v[1] > 0 and mi[0] > 0 and sum(z[0] > 0 for z in st["years"].values()) >= 2)
        st["verdict"] = "BUILD-candidate" if st["PASS"] else ("WATCH" if v[0] >= 1.0 else "NULL")
        RES["entry"][code] = st
    else:
        RES["setup"][code] = st
    log(code, "VERIFY", st["VERIFY"], "MINE", st["MINE"], "years", st["years"], "edge share", st["edge_share"],
        "| PASS" if st.get("PASS") else "")
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps({c: RES["entry"][c]["verdict"] for c in ENTRY}, indent=1))
