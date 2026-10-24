"""EMA50_DIST_GATE_V1 — are Edge fires extended above EMA50 worse? (k=2). See spec.json. Research only.
usage: backend/.venv/bin/python research_out/ema50_dist_gate_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); R = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd
from common import Book, edge_fires, ci_diff, window, MINE, VERIFY, log

Bk = Book(seed=20261025); rng = Bk.rng
ema50 = pd.Series(Bk.c).groupby(Bk.tk).transform(lambda s: s.ewm(span=50, adjust=False).mean()).to_numpy()
dist_all = (Bk.c - ema50) / (Bk.atrp * Bk.c)
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i").reset_index(drop=True)
F["adj"] = Bk.adj(F.i.to_numpy()); F["ret"] = Bk.ret(F.i.to_numpy()); F["d"] = Bk.D[F.i.to_numpy()]
F["dist"] = dist_all[F.i.to_numpy()]; F["setup"] = F.codes.str.split().str[0]; F["band"] = Bk.band[F.i.to_numpy()]
F = F[np.isfinite(F.adj.to_numpy()) & np.isfinite(F.dist.to_numpy())].reset_index(drop=True)
near = (F.dist.abs() <= 2).to_numpy(); ext2 = (F.dist > 2).to_numpy(); ext4 = (F.dist > 4).to_numpy(); deep = (F.dist < -2).to_numpy()
log("fires", len(F), "shares near/ext2/ext4/deep", [round(float(x.mean()), 3) for x in (near, ext2, ext4, deep)])


def contrast(grp, base=near, sub=None):
    G = F if sub is None else F[sub]
    g_, b_ = (grp if sub is None else grp[sub]), (base if sub is None else base[sub])
    out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(G.d.to_numpy(), w) & (g_ | b_)
        H_ = G[m]; y = H_.adj.to_numpy() - H_.groupby("setup").adj.transform("mean").to_numpy()
        f = g_[m]; d = H_.d.to_numpy()
        out[nm] = ci_diff(rng, y[f], d[f], y[~f], d[~f]) + [int(f.sum()), int((~f).sum())]
        out[nm + "_raw"] = [round(float(H_.adj[f].mean()), 3), round(float(H_.adj[~f].mean()), 3)]
        if nm == "VERIFY":
            y4 = d.astype("U4")
            out["years"] = {yy: round(float(y[f & (y4 == yy)].mean() - y[~f & (y4 == yy)].mean()), 3) for yy in ("2024", "2025", "2026")}
    return out


def passed(o):
    mi, v = o["MINE"], o["VERIFY"]
    return bool(mi[0] <= -1.0 and mi[2] < 0 and v[0] < 0 and sum(z < 0 for z in o["years"].values()) >= 2)


RES = {"seal": SEAL, "n": int(len(F)), "shares": {"near": round(float(near.mean()), 3), "ext2": round(float(ext2.mean()), 3),
                                                   "ext4": round(float(ext4.mean()), 3), "deep": round(float(deep.mean()), 3)}}
RES["G1"] = contrast(ext2); RES["G1"]["PASS"] = passed(RES["G1"])
RES["G2"] = contrast(ext4); RES["G2"]["PASS"] = passed(RES["G2"])
log("G1", RES["G1"]); log("G2", RES["G2"])
desc = {"DEEP_vs_near": contrast(deep)}
cnt = F.setup.value_counts()
desc["per_setup_EXT2_vs_near"] = {}
for s in cnt.index[cnt >= 2000]:
    sm = (F.setup == s).to_numpy()
    if (ext2 & sm).sum() > 100:
        o = contrast(ext2, sub=sm); desc["per_setup_EXT2_vs_near"][s] = {"MINE": o["MINE"][:1] + o["MINE"][3:], "VERIFY": o["VERIFY"][:1] + o["VERIFY"][3:]}
mv = window(F.d.to_numpy(), VERIFY); mm = window(F.d.to_numpy(), MINE)
desc["bands"] = {lab: {"MINE": round(float(F.adj[mm & ext2 & (F.band == b)].mean() - F.adj[mm & near & (F.band == b)].mean()), 3),
                       "VERIFY": round(float(F.adj[mv & ext2 & (F.band == b)].mean() - F.adj[mv & near & (F.band == b)].mean()), 3)}
                 for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
RES["descriptive"] = desc
RES["verdict"] = "GATE_CANDIDATE" if (RES["G1"]["PASS"] or RES["G2"]["PASS"]) else "NULL"
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(RES["verdict"], RES["shares"])
print("DEEP vs near", desc["DEEP_vs_near"])
for s, v in desc["per_setup_EXT2_vs_near"].items(): print(f"{s:10s}", v)
print("bands", desc["bands"])
