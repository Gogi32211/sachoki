"""EVIDENCE_EDGE_V1 — is ⚖️ ev_n ≤ 1 a veto on EDGE fires? (k=1) See spec.json. Harness: ../udn_confirm_v1/common.py."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(os.path.dirname(H), "udn_confirm_v1"))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd
from scipy.stats import spearmanr
from common import Book, edge_fires, ci_mean, ci_diff, window, MINE, VERIFY, R, log

Bk = Book(); rng = Bk.rng; D = Bk.D
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i").reset_index(drop=True)
EV = pd.read_parquet(f"{R}/data/evidence.parquet", columns=["ticker", "date", "ev_n", "ev_ax"])
EV["i"] = Bk.index_of(EV.ticker, EV.date.astype(str).str[:10]); EV = EV[EV.i.notna()]; EV["i"] = EV.i.astype(np.int64)
F = F.merge(EV[["i", "ev_n", "ev_ax"]], on="i", how="left")
log("fires", len(F), "· with ev_n", int(F.ev_n.notna().sum()))
F = F[F.ev_n.notna()].reset_index(drop=True)
ix = F.i.to_numpy(); F["adj"] = Bk.adj(ix); F["d"] = D[ix]; F["band"] = Bk.band[ix]
F["bk"] = pd.cut(F.ev_n, [-1, 1, 3, 4, 99], labels=["0-1", "2-3", "4", "5+"]).astype(str)
F["veto"] = F.ev_n <= 1
d, adj, veto = F.d.to_numpy(), F.adj.to_numpy(), F.veto.to_numpy()
res = {"seal": SEAL, "n": len(F), "ev_n_has_E_share": round(float(F.ev_ax.fillna("").str.contains("E").mean()), 4)}
for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
    m = window(d, w)
    res[nm] = dict(veto_diff=ci_diff(rng, adj[m & veto], d[m & veto], adj[m & ~veto], d[m & ~veto]),
                   ladder={b: ci_mean(rng, adj[m & (F.bk.to_numpy() == b)], d[m & (F.bk.to_numpy() == b)]) + [int((m & (F.bk.to_numpy() == b)).sum())]
                           for b in ("0-1", "2-3", "4", "5+")})
    pts = [res[nm]["ladder"][b][0] for b in ("0-1", "2-3", "4", "5+")]
    res[nm]["spearman"] = round(float(spearmanr([0, 1, 2, 3], pts).correlation), 2)
mv = window(d, VERIFY); y4 = d.astype("U4")
res["VERIFY_years"] = {y: round(float(np.nanmean(adj[mv & veto & (y4 == y)]) - np.nanmean(adj[mv & ~veto & (y4 == y)])), 3) for y in ("2024", "2025", "2026")}
res["VERIFY_bands"] = {lab: ci_diff(rng, adj[mv & veto & (F.band.to_numpy() == b)], d[mv & veto & (F.band.to_numpy() == b)],
                                    adj[mv & ~veto & (F.band.to_numpy() == b)], d[mv & ~veto & (F.band.to_numpy() == b)])
                       for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
# axis present vs absent on fires (VERIFY)
ax = F.ev_ax.fillna("")
res["VERIFY_axes"] = {a: ci_diff(rng, adj[mv & ax.str.contains(a).to_numpy()], d[mv & ax.str.contains(a).to_numpy()],
                                 adj[mv & ~ax.str.contains(a).to_numpy()], d[mv & ~ax.str.contains(a).to_numpy()])
                      for a in "CAMTVSQ"}
# per family (10 largest), VERIFY
fam = F.assign(code=F.codes.str.split()).explode("code")
top = fam.code.value_counts().head(10).index
res["VERIFY_family"] = {}
for c_ in top:
    s = fam[(fam.code == c_) & (fam.d >= VERIFY[0])]
    v = s.veto.to_numpy()
    res["VERIFY_family"][c_] = dict(n=len(s), veto_share=round(float(v.mean()), 3),
                                    diff=ci_diff(rng, s.adj.to_numpy()[v], s.d.to_numpy()[v], s.adj.to_numpy()[~v], s.d.to_numpy()[~v]))
vd = res["VERIFY"]["veto_diff"]
checks = dict(verify_ci_below_0=bool(vd[2] < 0), mine_point_below_0=bool(res["MINE"]["veto_diff"][0] < 0),
              years_negative=sum(1 for v in res["VERIFY_years"].values() if v < 0))
res["checks"] = checks; res["verdict"] = "PASS" if checks["verify_ci_below_0"] and checks["mine_point_below_0"] and checks["years_negative"] >= 2 else "FAIL"
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for k, v in res.items():
    if isinstance(v, dict):
        print(f"## {k}")
        for k2, v2 in v.items(): print(f"   {k2}: {v2}")
    else: print(f"{k}: {v}")
