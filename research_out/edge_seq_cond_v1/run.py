"""EDGE_SEQ_COND_V1 — does the code sequence ending on an Edge fire bar separate better/worse fires of the SAME setup?
See spec.json. Research only.  usage: backend/.venv/bin/python research_out/edge_seq_cond_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from numba import njit
from scipy.stats import spearmanr
from common import Book, edge_fires, ci_diff, window, MINE, VERIFY, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

SEED = 20261030; rng = np.random.default_rng(SEED)
Bk = Book(seed=SEED); n = Bk.n; tk = Bk.tk; D = Bk.D
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
X = a.execute(f"""SELECT ticker, t_sig, z_sig, l_sig, vol_bucket, bar_gap_range, bar_body_wick, composite_full_suffix
    FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
assert len(X) == n and (X.ticker.to_numpy() == tk).all()
s = lambda c: X[c].fillna("").astype(str).to_numpy()
t_, z_ = s("t_sig"), s("z_sig")
TOK = {"TZ": np.where(t_ != "", t_, z_), "L": s("l_sig"), "VOL": s("vol_bucket"), "GAP": s("bar_gap_range"),
       "BODY": s("bar_body_wick"), "SFX": s("composite_full_suffix")}
CODE, LABELS = {}, {}
for k, v in TOK.items():
    c, u = pd.factorize(v); CODE[k] = c.astype(np.int64); LABELS[k] = np.asarray(u, dtype=object)
same1 = np.r_[False, tk[1:] == tk[:-1]]; same2 = np.r_[False, False, tk[2:] == tk[:-2]]
lag = lambda x, k: np.r_[np.full(k, -1, np.int64), x[:-k]]

el = np.flatnonzero(Bk.ok); A = np.full(n, np.nan); A[el] = Bk.adj(el); log("book adj done")


@njit(cache=False)
def barrier(o, h, l, atrp, idx, ends_of):
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 21 > jend: continue
        e = o[b + 1]; w = 3.0 * atrp[b]
        if not (e > 0) or not (w == w): continue
        up = e * (1 + w); dn = e * (1 - w); r = 0.0
        for q in range(b + 1, b + 21):
            if l[q] <= dn: r = 0.0; break
            if h[q] >= up: r = 100.0; break
        out[k] = r
    return out


BR = np.full(n, np.nan); BR[el] = barrier(Bk.o, Bk.h, Bk.l, Bk.atrp, el.astype(np.int64), Bk.ends_of)
cellq = pd.DataFrame({"d": D[el], "b": Bk.band[el], "q": Bk.aq(el), "r": BR[el]})
BA = np.full(n, np.nan); BA[el] = BR[el] - cellq.groupby(["d", "b", "q"]).r.transform("mean").to_numpy()


def combine(parts):
    key = np.zeros(n, np.int64); ok = np.ones(n, bool)
    for c, v in parts:
        key = key * 10000 + np.where(c >= 0, c, 0); ok &= v & (c >= 0)
    return np.where(ok, key, -1)


T0 = CODE["TZ"]; T1 = lag(CODE["TZ"], 1); T2 = lag(CODE["TZ"], 2)
TL0 = CODE["TZ"] * 100 + CODE["L"]; TL1 = lag(TL0, 1); ALL = np.ones(n, bool)
FAM = {"TZ2": [(T1, same1), (T0, ALL)], "TZ3": [(T2, same2), (T1, same1), (T0, ALL)],
       "TZ2_VOL": [(T1, same1), (T0, ALL), (CODE["VOL"], ALL)], "TZ2_L": [(T1, same1), (T0, ALL), (CODE["L"], ALL)],
       "TZL2": [(TL1, same1), (TL0, ALL)], "TZ2_GAP": [(T1, same1), (T0, ALL), (CODE["GAP"], ALL)],
       "TZ2_BODY": [(T1, same1), (T0, ALL), (CODE["BODY"], ALL)], "TZ2_SFX": [(T1, same1), (T0, ALL), (CODE["SFX"], ALL)]}


def label(fam, i):
    t = lambda j: LABELS["TZ"][CODE["TZ"][j]]; L = lambda k, j: LABELS[k][CODE[k][j]]
    return {"TZ2": f"{t(i-1)} > {t(i)}", "TZ3": f"{t(i-2)} > {t(i-1)} > {t(i)}",
            "TZ2_VOL": f"{t(i-1)} > {t(i)} vol={L('VOL', i)}", "TZ2_L": f"{t(i-1)} > {t(i)} {L('L', i)}",
            "TZL2": f"{t(i-1)}{L('L', i-1)} > {t(i)}{L('L', i)}", "TZ2_GAP": f"{t(i-1)} > {t(i)} gap={L('GAP', i)}",
            "TZ2_BODY": f"{t(i-1)} > {t(i)} body={L('BODY', i)}", "TZ2_SFX": f"{t(i-1)} > {t(i)} sfx={L('SFX', i)}"}[fam]


F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i").reset_index(drop=True)
F = F[np.isfinite(A[F.i.to_numpy()])]
E = F.assign(setup=F.codes.str.split()).explode("setup").reset_index(drop=True)
E["x"] = A[E.i.to_numpy()]; E["ba"] = BA[E.i.to_numpy()]; E["M"] = window(E.d.to_numpy(), MINE); E["V"] = window(E.d.to_numpy(), VERIFY)
log("fires", len(F), "exploded", len(E), "setups", E.setup.nunique())

# setup totals per window
tot = {w: E[E[w]].groupby("setup").agg(S=("x", "sum"), W=("x", "size"), SB=("ba", "sum"), WB=("ba", "count")) for w in ("M", "V")}
CELLS = []; MEMB = {}
for fam, parts in FAM.items():
    key = combine(parts); E["k"] = key[E.i.to_numpy()]; Ek = E[E.k >= 0]
    m = Ek[Ek.M]
    dd = m.groupby(["setup", "k", "d"]).x.agg(["sum", "size"]).reset_index()
    g = dd.groupby(["setup", "k"]).agg(S=("sum", "sum"), W=("size", "sum"), days=("d", "size"))
    g["mean"] = g.S / g.W
    dd = dd.join(g["mean"], on=["setup", "k"]); dd["r2"] = (dd["sum"] - dd["mean"] * dd["size"]) ** 2
    g["se"] = np.sqrt(dd.groupby(["setup", "k"]).r2.sum()) / g.W
    T = tot["M"].reindex(g.index.get_level_values(0))
    g["n_out"] = T.W.to_numpy() - g.W.to_numpy(); g["mean_out"] = (T.S.to_numpy() - g.S.to_numpy()) / g.n_out
    g["score"] = (g["mean"] - g.mean_out) / g.se
    elig = g[(g.W >= 100) & (g.days >= 50) & (g.n_out >= 100)]
    v = Ek[Ek.V].groupby(["setup", "k"]).agg(S=("x", "sum"), W=("x", "size"), SB=("ba", "sum"), WB=("ba", "count"))
    v = v.reindex(elig.index).fillna(0)
    TV = tot["V"].reindex(elig.index.get_level_values(0))
    nV = v.W.to_numpy(); diffV = np.where(nV > 0, v.S / np.maximum(nV, 1) - (TV.S.to_numpy() - v.S) / np.maximum(TV.W.to_numpy() - nV, 1), np.nan)
    first = m.groupby(["setup", "k"]).i.first()
    for (st, k), r, nv, dv in zip(elig.index, elig.itertuples(), nV, diffV):
        CELLS.append({"fam": fam, "setup": st, "key": int(k), "label": label(fam, int(first[(st, k)])), "n_M": int(r.W), "days_M": int(r.days),
                      "diff_M": float(r.mean - r.mean_out), "score": float(r.score), "n_V": int(nv), "diff_V": float(dv)})
    MEMB[fam] = key
    log(f"{fam:9s} eligible cells {len(elig)}")
C = pd.DataFrame(CELLS).sort_values("score", ascending=False).reset_index(drop=True); NE = len(C); kset = max(10, int(round(0.01 * NE)))
top, bot = C.head(kset), C.tail(kset)


def stat(rows):
    w = np.where(rows.n_V >= 10, rows.n_V, 0).astype(float); dv = np.nan_to_num(rows.diff_V.to_numpy())
    return float((w * dv).sum() / w.sum()) if w.sum() > 0 else np.nan


tv, bv = stat(top), stat(bot)
P = np.array([stat(C.iloc[rng.choice(NE, kset, replace=False)]) for _ in range(1000)]); p5, p95 = np.nanpercentile(P, [5, 95])
up_go = bool(tv > p95 and tv > 0); dn_go = bool(bv < p5 and bv < 0)
log(f"cells {NE} set {kset} | DECIDING top {tv:+.3f} bottom {bv:+.3f} placebo p5 {p5:+.3f} p50 {np.nanmedian(P):+.3f} p95 {p95:+.3f} → booster {up_go} damper {dn_go}")
m_ = kset * (up_go + dn_go); LVL = 100 - 2 * 100 * 0.05 / max(m_, 1)


def judge(rows, side):
    out = []; sg = 1 if side == "booster" else -1
    for _, r in rows.iterrows():
        key = MEMB[r.fam]; ins = E.V & (E.setup == r.setup); kin = key[E.i.to_numpy()] == r.key
        a_, b_ = E[ins & kin], E[ins & ~kin]
        rec = {"fam": r.fam, "setup": r.setup, "label": r.label, "n_M": r.n_M, "diff_M": round(r.diff_M, 3), "n_V": int(len(a_)),
               "days_V": int(a_.d.nunique())}
        if len(a_) < 2:
            rec["verdict"] = "NOT_CONFIRMED"; out.append(rec); continue
        dci = ci_diff(rng, a_.x, a_.d, b_.x, b_.d, lvl=LVL, nb=5000); rec["diff_V"] = dci
        y = a_.d.str[:4]; yb = b_.d.str[:4]
        rec["years"] = {yy: round(float(a_.x[y == yy].mean() - b_.x[yb == yy].mean()), 3) for yy in ("2024", "2025", "2026") if (y == yy).any()}
        rec["barrier_diff_V"] = round(float(a_.ba.mean() - b_.ba.mean()), 2)
        ok = (rec["n_V"] >= 50 and rec["days_V"] >= 30 and sg * dci[0] >= 1.0 and (dci[1] > 0 if sg > 0 else dci[2] < 0)
              and sum(sg * v > 0 for v in rec["years"].values()) >= 2 and sg * rec["barrier_diff_V"] > 0)
        rec["verdict"] = "CELL_CANDIDATE" if ok else "NOT_CONFIRMED"; out.append(rec)
    return out


g20 = C[C.n_V >= 20]
R = {"seal": SEAL, "n_cells": NE, "set_size": kset,
     "deciding": {"top_V": round(tv, 3), "bottom_V": round(bv, 3), "top_M": round(float(np.average(top.diff_M, weights=top.n_M)), 3),
                  "bottom_M": round(float(np.average(bot.diff_M, weights=bot.n_M)), 3),
                  "placebo_p5": round(float(p5), 3), "placebo_p50": round(float(np.nanmedian(P)), 3), "placebo_p95": round(float(p95), 3),
                  "booster_side": "CONTINUE" if up_go else "MINING_NULL", "damper_side": "CONTINUE" if dn_go else "MINING_NULL"},
     "rank_ic_all": round(float(spearmanr(g20.score, g20.diff_V).correlation), 3),
     "rank_ic_by_family": {f: round(float(spearmanr(g.score, g.diff_V).correlation), 3) for f, g in g20.groupby("fam") if len(g) >= 10},
     "cells_per_setup": C.setup.value_counts().head(20).to_dict(),
     "booster": judge(top, "booster") if up_go else [], "damper": judge(bot, "damper") if dn_go else [],
     "top_set_descriptive": top[["fam", "setup", "label", "n_M", "diff_M", "score", "n_V", "diff_V"]].round(3).to_dict("records"),
     "bottom_set_descriptive": bot[["fam", "setup", "label", "n_M", "diff_M", "score", "n_V", "diff_V"]].round(3).to_dict("records")}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); C.to_parquet(f"{H}/cells.parquet")
print(json.dumps({k: R[k] for k in ("n_cells", "set_size", "deciding", "rank_ic_all", "rank_ic_by_family")}, indent=1))
for side in ("booster", "damper"):
    for r in R[side]:
        print(side, r["verdict"], r["setup"], r["label"], r.get("diff_V"), r.get("years"), r.get("barrier_diff_V"))
