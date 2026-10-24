"""FLY_BD_V1 — the FLY-BD chip alone and on Edge fires (k=2). See spec.json. Research only."""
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
fa, fc, fb, fd = (FL[k].to_numpy() > 0 for k in ("a", "c", "b", "d"))
chip = np.select([fa, fc, fb, fd], ["FLY", "FLY-CD", "FLY-BD", "FLY-AD"], "")
anyfly = fa | fc | fb | fd
start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]
pos_in = np.arange(n) - np.repeat(start, np.diff(np.r_[start, n]))
prev15 = np.zeros(n, bool)
for k in range(1, 16):
    sh = np.r_[np.zeros(k, bool), anyfly[:-k]]; sh[pos_in < k] = False; prev15 |= sh
bd = chip == "FLY-BD"
el = np.flatnonzero(Bk.ok)
adj = np.full(n, np.nan); adj[el] = Bk.adj(el)
log("eligible", len(el), "FLY-BD chip", int(bd[el].sum()))


def one(mask, name, lvl_v=LVL):
    ix = el[mask[el] & np.isfinite(adj[el])]; d = D[ix]; x = adj[ix]; out = {"n": int(len(ix))}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w); out[nm] = ci_mean(rng, x[m], d[m], lvl_v if nm == "VERIFY" else 95) + [int(m.sum())]
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["VERIFY_years"] = {y: round(float(np.nanmean(x[mv & (y4 == y)])), 3) for y in ("2024", "2025", "2026")}
    return out


res = {"seal": SEAL}
res["A"] = one(bd, "A")
v = res["A"]["VERIFY"]
res["A"]["verdict"] = dict(PASS=bool(v[1] > 0 and res["A"]["MINE"][0] > 0 and sum(z > 0 for z in res["A"]["VERIFY_years"].values()) >= 2))
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i").reset_index(drop=True)
ix = F.i.to_numpy(); F["adj"] = adj[ix]; F["d"] = D[ix]; F["bd"] = bd[ix]; F["nofly"] = ~anyfly[ix]
S = F[F.bd | F.nofly].reset_index(drop=True); d, x, f = S.d.to_numpy(), S.adj.to_numpy(), S.bd.to_numpy()
out = {}
for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
    m = window(d, w)
    out[nm] = dict(diff_ci=ci_diff(rng, x[m & f], d[m & f], x[m & ~f], d[m & ~f], LVL if nm == "VERIFY" else 95),
                   bd=ci_mean(rng, x[m & f], d[m & f]) + [int((m & f).sum())], nofly=ci_mean(rng, x[m & ~f], d[m & ~f]) + [int((m & ~f).sum())])
mv = window(d, VERIFY); y4 = d.astype("U4")
out["VERIFY_years"] = {y: round(float(np.nanmean(x[mv & f & (y4 == y)]) - np.nanmean(x[mv & ~f & (y4 == y)])), 3) for y in ("2024", "2025", "2026")}
vv = out["VERIFY"]["diff_ci"]
out["verdict"] = dict(PASS=bool(vv[1] > 0 and out["MINE"]["diff_ci"][0] > 0 and sum(z > 0 for z in out["VERIFY_years"].values()) >= 2))
res["B"] = out
res["standalone_by_chip"] = {t_: one(chip == t_, t_, 95) for t_ in ("FLY", "FLY-CD", "FLY-BD", "FLY-AD")}
res["standalone_raw_fly_bd"] = one(fb, "raw", 95)
res["standalone_bd_fresh"] = one(bd & ~prev15, "fresh", 95)
res["all_eligible_mean_verify"] = round(float(np.nanmean(adj[el][window(D[el], VERIFY)])), 3)
V = F[F.d >= VERIFY[0]]; fam = V.assign(code=V.codes.str.split()).explode("code")
res["family_verify"] = {c_: dict(n_bd=int(s.bd.sum()), diff=ci_diff(rng, s.adj[s.bd].to_numpy(), s.d[s.bd].to_numpy(), s.adj[s.nofly].to_numpy(), s.d[s.nofly].to_numpy()))
                        for c_, s in fam.groupby("code") if s.bd.sum() >= 200}
b_ = Bk.band
res["A_bands_verify"] = {lab: one(bd & (b_ == k), lab, 95)["VERIFY"] for k, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps(res, indent=1, default=str))
