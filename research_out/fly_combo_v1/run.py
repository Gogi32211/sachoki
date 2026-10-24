"""FLY_COMBO_V1 — FLY+PAR, FLY+G3² on one bar, HB15 then FLY next bar (k=3). See spec.json. Research only."""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd, duckdb
from common import Book, edge_fires, ci_mean, ci_diff, window, MINE, VERIFY, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

LVL = 100 - 5 / 3
Bk = Book(); rng = Bk.rng; D = Bk.D; n = Bk.n; tk = Bk.tk
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
FL = a.execute(f"""SELECT ticker, coalesce(fly_abcd,0)::INT a, coalesce(fly_cd,0)::INT c, coalesce(fly_bd,0)::INT b, coalesce(fly_ad,0)::INT d
    FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
assert len(FL) == n and (FL.ticker.to_numpy() == tk).all()
fa, fc, fb, fd = (FL[k].to_numpy() > 0 for k in ("a", "c", "b", "d"))
fly = fa | fc | fb | fd
ftype = np.select([fa, fc, fb, fd], ["FLY", "FLY-CD", "FLY-BD", "FLY-AD"], "")
same_next = np.r_[tk[1:] == tk[:-1], False]
el = np.flatnonzero(Bk.ok)
adj = np.full(n, np.nan); adj[el] = Bk.adj(el)
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i").reset_index(drop=True)
F["codes_l"] = F.codes.str.split()


def contrast(ix_eval, flag):
    d, x = D[ix_eval], adj[ix_eval]; out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w) & np.isfinite(x)
        out[nm] = dict(diff_ci=ci_diff(rng, x[m & flag], d[m & flag], x[m & ~flag], d[m & ~flag], LVL if nm == "VERIFY" else 95),
                       with_=ci_mean(rng, x[m & flag], d[m & flag]) + [int((m & flag).sum())],
                       without=ci_mean(rng, x[m & ~flag], d[m & ~flag]) + [int((m & ~flag).sum())])
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["VERIFY_years"] = {y: round(float(np.nanmean(x[mv & flag & (y4 == y)]) - np.nanmean(x[mv & ~flag & (y4 == y)])), 3) for y in ("2024", "2025", "2026")}
    b = Bk.band[ix_eval]
    out["VERIFY_bands"] = {lab: ci_diff(rng, x[mv & flag & (b == k)], d[mv & flag & (b == k)], x[mv & ~flag & (b == k)], d[mv & ~flag & (b == k)])
                           for k, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
    v = out["VERIFY"]["diff_ci"]
    out["verdict"] = dict(PASS=bool(v[1] > 0 and out["MINE"]["diff_ci"][0] > 0 and sum(z > 0 for z in out["VERIFY_years"].values()) >= 2))
    return out


res = {"seal": SEAL}
for name, code in (("T1_PAR", "PAR"), ("T2_G3sq", "G3²")):
    ix = F.i.to_numpy()[F.codes_l.apply(lambda z: code in z).to_numpy()]
    res[name] = contrast(ix, fly[ix])
    mv = window(D[ix], VERIFY)
    res[name]["by_fly_type_verify"] = {t_: [round(float(np.nanmean(adj[ix][mv & (ftype[ix] == t_)])), 2), int((mv & (ftype[ix] == t_)).sum())]
                                       for t_ in ("", "FLY", "FLY-CD", "FLY-BD", "FLY-AD")}
ixh = F.i.to_numpy()[F.codes_l.apply(lambda z: "HB15" in z).to_numpy()]
ixh = ixh[same_next[ixh]]; nx = ixh + 1; ok = Bk.ok[nx]; ixh, nx = ixh[ok], nx[ok]
res["T3_HB15_then_FLY"] = contrast(nx, fly[nx])
mv = window(D[nx], VERIFY)
res["T3_HB15_then_FLY"]["entry_at_t_same_rows_verify"] = dict(
    fly_next=ci_mean(rng, adj[ixh][mv & fly[nx]], D[ixh][mv & fly[nx]]), no_fly_next=ci_mean(rng, adj[ixh][mv & ~fly[nx]], D[ixh][mv & ~fly[nx]]))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps(res, indent=1, default=str))
