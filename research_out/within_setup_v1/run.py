"""WITHIN_SETUP_V1 — 🏅 RANK vs ⚖️ ev_n as the order inside one setup on one day (k=2). See spec.json."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd
from common import Book, window, MINE, VERIFY, R, log

LVL = 97.5; MINE = ("2022-01-01", MINE[1])
Bk = Book(); rng = Bk.rng; D = Bk.D
P = pd.read_parquet("/Users/sachoki/MASSIVE_DATA/RANK_V1/runs/OUT_20260907T174837Z/predictions.parquet",
                    columns=["ticker", "sig_date", "setup", "pred_A"])
P["sig_date"] = P.sig_date.astype(str).str[:10]
P = P.drop_duplicates(["ticker", "sig_date", "setup"])
P["i"] = Bk.index_of(P.ticker, P.sig_date); P = P[P.i.notna()].copy(); P["i"] = P.i.astype(np.int64)
P = P[Bk.ok[P.i.to_numpy()]].reset_index(drop=True)
P["adj"] = Bk.adj(P.i.to_numpy()); P = P[np.isfinite(P.adj)]
EV = pd.read_parquet(f"{R}/data/evidence.parquet", columns=["ticker", "date", "ev_n"]); EV["sig_date"] = EV.date.astype(str).str[:10]
P = P.merge(EV[["ticker", "sig_date", "ev_n"]], on=["ticker", "sig_date"], how="left")
P["n_grp"] = P.groupby(["sig_date", "setup"]).adj.transform("size")
P = P[P.n_grp >= 4].reset_index(drop=True)
log("fires in groups >=4:", len(P), "groups:", P.groupby(["sig_date", "setup"]).ngroups)


def group_diffs(df, col):
    med = df.groupby(["sig_date", "setup"])[col].transform("median")
    top = df[df[col] > med].groupby(["sig_date", "setup"]).adj.mean()
    bot = df[df[col] < med].groupby(["sig_date", "setup"]).adj.mean()
    g = (top - bot).dropna().rename("diff").reset_index()
    return g


def boot(g, lvl):
    if len(g) < 5:
        return [np.nan, np.nan, np.nan]
    days, ix = np.unique(g.sig_date.to_numpy(), return_inverse=True)
    s = np.bincount(ix, g["diff"].to_numpy()); w = np.bincount(ix)
    I = rng.integers(0, len(days), (2000, len(days))); a = (100 - lvl) / 2
    return [round(float(g["diff"].mean()), 3), *np.round(np.percentile(s[I].sum(1) / w[I].sum(1), [a, 100 - a]), 3)]


res = {"seal": SEAL}
G = {}
for name, col in (("R", "pred_A"), ("E", "ev_n")):
    g = group_diffs(P[P[col].notna()], col); G[name] = g
    out = {"n_groups": len(g)}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(g.sig_date.to_numpy(), w); out[nm] = boot(g[m], LVL if nm == "VERIFY" else 95) + [int(m.sum())]
    y4 = g.sig_date.str[:4]; mv = window(g.sig_date.to_numpy(), VERIFY)
    out["VERIFY_years"] = {y: round(float(g["diff"][mv & (y4 == y)].mean()), 3) for y in ("2024", "2025", "2026")}
    v = out["VERIFY"]
    out["verdict"] = dict(PASS=bool(v[1] > 0 and out["MINE"][0] > 0 and sum(z > 0 for z in out["VERIFY_years"].values()) >= 2))
    res[name] = out
J = G["R"].merge(G["E"], on=["sig_date", "setup"], suffixes=("_R", "_E")); J["diff"] = J.diff_R - J.diff_E
res["R_minus_E_verify"] = boot(J[window(J.sig_date.to_numpy(), VERIFY)], 95)
res["R_minus_E_mine"] = boot(J[window(J.sig_date.to_numpy(), MINE)], 95)
V = P[window(P.sig_date.to_numpy(), VERIFY)].copy()
mr = V.groupby(["sig_date", "setup"]).pred_A.transform("median"); me = V.groupby(["sig_date", "setup"]).ev_n.transform("median")
res["verify_both_top_vs_both_bottom"] = {"both_top": round(float(V.adj[(V.pred_A > mr) & (V.ev_n > me)].mean()), 2),
                                         "both_bottom": round(float(V.adj[(V.pred_A < mr) & (V.ev_n < me)].mean()), 2),
                                         "all": round(float(V.adj.mean()), 2)}
per = {}
for st, gg in G["R"][window(G["R"].sig_date.to_numpy(), VERIFY)].groupby("setup"):
    ge = G["E"][(G["E"].setup == st) & window(G["E"].sig_date.to_numpy(), VERIFY)]
    if len(gg) >= 300:
        per[st] = dict(groups=len(gg), R=round(float(gg["diff"].mean()), 2), E=round(float(ge["diff"].mean()), 2) if len(ge) else None)
res["per_setup_verify"] = per
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps(res, indent=1, default=str))
