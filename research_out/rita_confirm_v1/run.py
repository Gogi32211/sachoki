"""RITA_CONFIRM_V1 — does a same-day RITA entry code confirm an Edge fire? (k=2). See spec.json. Research only.
usage: backend/.venv/bin/python research_out/rita_confirm_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); R = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from common import Book, edge_fires, ci_diff, window, MINE, VERIFY, log
from studio.db import tf_db_path

ENTRY = ["LBR", "BRK", "BCONT", "TCE", "TCBR", "PCONT", "BR"]
Bk = Book(seed=20261025); rng = Bk.rng
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i").reset_index(drop=True)
ix = F.i.to_numpy(); F["adj"] = Bk.adj(ix); F = F[np.isfinite(F.adj.to_numpy())].reset_index(drop=True)
F["setup"] = F.codes.str.split().str[0]; F["band"] = Bk.band[F.i.to_numpy()]
S = pd.read_parquet(os.path.join(R, "data", "rita_signals.parquet"))
RM = {(t, d): set(c.split()) for t, d, c in zip(S.ticker, S.date, S.rita)}
codes_on = [RM.get((t, d), set()) for t, d in zip(F.ticker, F.d)]
# t-2..t (descriptive): same ticker, previous two trading rows
prev_codes = []
pos = {(t, d): k for k, (t, d) in enumerate(zip(Bk.tk, Bk.D))}
for t, d, i in zip(F.ticker, F.d, F.i):
    s = set(RM.get((t, d), set()))
    for k in (1, 2):
        j = i - k
        if j >= 0 and Bk.tk[j] == t:
            s |= RM.get((t, Bk.D[j]), set())
    prev_codes.append(s)
c4 = duckdb.connect(tf_db_path("4h"), read_only=True)
has4h = set(r[0] for r in c4.execute("SELECT DISTINCT ticker FROM bars").fetchall()); c4.close()
F["has4h"] = F.ticker.isin(has4h).to_numpy()
log("Edge fires in Book.ok", len(F), "| any RITA entry code same day", int(sum(bool(c & set(ENTRY)) for c in codes_on)))


def contrast(sub, flag, lvl=95):
    out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(sub.d.to_numpy(), w)
        g = sub[m]; f = flag[m]
        y = g.adj.to_numpy() - g.groupby("setup").adj.transform("mean").to_numpy()
        d = g.d.to_numpy()
        out[nm] = ci_diff(rng, y[f], d[f], y[~f], d[~f], lvl) + [int(f.sum()), int((~f).sum())]
        if nm == "VERIFY":
            out["raw_means"] = [round(float(g.adj[f].mean()), 3), round(float(g.adj[~f].mean()), 3)]
            y4 = d.astype("U4")
            out["years"] = {yy: round(float(y[f & (y4 == yy)].mean() - y[~f & (y4 == yy)].mean()), 3)
                            for yy in ("2024", "2025", "2026") if (f & (y4 == yy)).any()}
            out["bands"] = {lab: round(float(y[f & (g.band.to_numpy() == b)].mean() - y[~f & (g.band.to_numpy() == b)].mean()), 3)
                            for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+")) if (f & (g.band.to_numpy() == b)).any()}
            out["share_confirmed"] = round(float(f.mean()), 4)
    v, mi = out["VERIFY"], out["MINE"]
    out["PASS"] = bool(v[0] >= 1.0 and v[1] > 0 and mi[0] > 0 and sum(z > 0 for z in out["years"].values()) >= 2)
    return out


RES = {"seal": SEAL, "n_fires": int(len(F))}
f1 = np.array([bool(c & set(ENTRY)) for c in codes_on])
RES["T1"] = contrast(F, f1); log("T1", RES["T1"]["VERIFY"], RES["T1"]["MINE"], RES["T1"]["years"], RES["T1"]["PASS"])
F2 = F[F.has4h].reset_index(drop=True); f2 = np.array([("BR" in c) for c, h in zip(codes_on, F.has4h) if h])
RES["T2"] = contrast(F2, f2); log("T2", RES["T2"]["VERIFY"], RES["T2"]["MINE"], RES["T2"]["years"], RES["T2"]["PASS"])
RES["each_code"] = {}
for code in ENTRY:
    fc = np.array([code in c for c in codes_on])
    if fc.sum() > 100:
        r_ = contrast(F, fc); RES["each_code"][code] = {k: r_[k] for k in ("VERIFY", "MINE", "years", "raw_means", "share_confirmed")}
fp = np.array([bool(c & set(ENTRY)) for c in prev_codes])
r_ = contrast(F, fp); RES["any_t2_t"] = {k: r_[k] for k in ("VERIFY", "MINE", "years", "share_confirmed")}
RES["verdict"] = "FORWARD_CANDIDATE" if (RES["T1"]["PASS"] or RES["T2"]["PASS"]) else "NULL"
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps({"verdict": RES["verdict"], "T1": RES["T1"], "T2": RES["T2"]}, indent=1, default=str))
for k, v in RES["each_code"].items(): print(k, v["VERIFY"], "MINE", v["MINE"][0], v["years"], "raw", v["raw_means"])
print("t-2..t", RES["any_t2_t"])
