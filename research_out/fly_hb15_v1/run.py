"""FLY_HB15_V1 — does a FLY on the same bar add to an HB15 fire? (k=2) See spec.json. Research only."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd, duckdb
from common import Book, edge_fires, ci_mean, ci_diff, window, MINE, VERIFY, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

LVL = 97.5
Bk = Book(); rng = Bk.rng; D = Bk.D; n = Bk.n; tk = Bk.tk
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
FL = a.execute(f"""SELECT ticker, coalesce(fly_abcd,0)::INT a, coalesce(fly_cd,0)::INT c, coalesce(fly_bd,0)::INT b, coalesce(fly_ad,0)::INT d
    FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
assert len(FL) == n and (FL.ticker.to_numpy() == tk).all()
fly = (FL[["a", "c", "b", "d"]].to_numpy().sum(1) > 0)
ftype = np.select([FL.a.to_numpy() > 0, FL.c.to_numpy() > 0, FL.b.to_numpy() > 0, FL.d.to_numpy() > 0], ["FLY", "FLY-CD", "FLY-BD", "FLY-AD"], "")
start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]
pos_in = np.arange(n) - np.repeat(start, np.diff(np.r_[start, n]))
prev15 = np.zeros(n, bool)
for k in range(1, 16):
    sh = np.r_[np.zeros(k, bool), fly[:-k]]; sh[pos_in < k] = False; prev15 |= sh
fresh = fly & ~prev15
el = np.flatnonzero(Bk.ok)
log("FLY share of eligible bars", round(float(fly[el].mean()), 3), "fresh", round(float(fresh[el].mean()), 4))

F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i").reset_index(drop=True)
ix = F.i.to_numpy(); F["adj"] = Bk.adj(ix); F["d"] = D[ix]; F["fly"] = fly[ix]; F["fresh"] = fresh[ix]; F["ftype"] = ftype[ix]
F["zrt"] = F.codes.str.split().apply(lambda z: "HB15" in z)   # column name kept from FLY_ZRT_V1; it is HB15 here


def contrast(sub, flag):
    d, x = sub.d.to_numpy(), sub.adj.to_numpy(); out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w)
        out[nm] = dict(diff_ci=ci_diff(rng, x[m & flag], d[m & flag], x[m & ~flag], d[m & ~flag], LVL if nm == "VERIFY" else 95),
                       with_=ci_mean(rng, x[m & flag], d[m & flag]) + [int((m & flag).sum())],
                       without=ci_mean(rng, x[m & ~flag], d[m & ~flag]) + [int((m & ~flag).sum())])
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["VERIFY_years"] = {y: round(float(np.nanmean(x[mv & flag & (y4 == y)]) - np.nanmean(x[mv & ~flag & (y4 == y)])), 3) for y in ("2024", "2025", "2026")}
    v = out["VERIFY"]["diff_ci"]
    out["verdict"] = dict(PASS=bool(v[1] > 0 and out["MINE"]["diff_ci"][0] > 0 and sum(z > 0 for z in out["VERIFY_years"].values()) >= 2))
    return out


Z = F[F.zrt].reset_index(drop=True)
res = {"seal": SEAL, "fly_share_all_bars": round(float(fly[el].mean()), 3), "fly_share_zrt": round(float(Z.fly.mean()), 3),
       "fresh_share_zrt": round(float(Z.fresh.mean()), 4), "n_zrt": len(Z)}
res["A"] = contrast(Z, Z.fly.to_numpy())
res["B"] = contrast(Z, Z.fresh.to_numpy())
V = F[F.d >= VERIFY[0]]
fam = V.assign(code=V.codes.str.split()).explode("code")
res["by_family_verify"] = {c_: dict(n=len(s), fly_share=round(float(s.fly.mean()), 3),
                                    diff=ci_diff(rng, s.adj[s.fly].to_numpy(), s.d[s.fly].to_numpy(), s.adj[~s.fly].to_numpy(), s.d[~s.fly].to_numpy()))
                           for c_, s in fam.groupby("code") if len(s) >= 2000}
ZV = Z[Z.d >= VERIFY[0]]
res["ZRT_by_fly_type_verify"] = {t_: [round(float(ZV[ZV.ftype == t_].adj.mean()), 2), int((ZV.ftype == t_).sum())] for t_ in ("", "FLY", "FLY-CD", "FLY-BD", "FLY-AD")}
res["ZRT_bands_verify"] = {lab: ci_diff(rng, ZV[(Bk.band[ZV.i] == b) & ZV.fly].adj.to_numpy(), ZV[(Bk.band[ZV.i] == b) & ZV.fly].d.to_numpy(),
                                        ZV[(Bk.band[ZV.i] == b) & ~ZV.fly].adj.to_numpy(), ZV[(Bk.band[ZV.i] == b) & ~ZV.fly].d.to_numpy())
                           for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps({k: v for k, v in res.items() if k not in ("by_family_verify",)}, indent=1, default=str))
print("## by family (VERIFY): fly share, diff FLY - no FLY")
for c_, v in sorted(res["by_family_verify"].items(), key=lambda kv: kv[1]["diff"][0]): print(f"   {c_:8s} n {v['n']:>7}  fly {v['fly_share']:.2f}  {v['diff']}")
