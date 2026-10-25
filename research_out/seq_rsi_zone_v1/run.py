"""SEQ_RSI_ZONE_V1 — do sequences flip sign by RSI zone (cancelling when pooled)? Test 1 = interaction replication
(deciding), test 2 = sequence x zone cells mined on MINE, read on VERIFY. See spec.json. Research only.
usage: backend/.venv/bin/python research_out/seq_rsi_zone_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from numba import njit
from scipy.stats import spearmanr
from common import Book, ci_diff, window, MINE, VERIFY, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

SEED = 20261101; rng = np.random.default_rng(SEED)
Bk = Book(seed=SEED); n = Bk.n; tk = Bk.tk; D = Bk.D
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
X = a.execute(f"""SELECT ticker, t_sig, z_sig, l_sig, rsi_14 FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
assert len(X) == n and (X.ticker.to_numpy() == tk).all()
t_ = X.t_sig.fillna("").astype(str).to_numpy(); z_ = X.z_sig.fillna("").astype(str).to_numpy(); L_ = X.l_sig.fillna("").astype(str).to_numpy()
tz = np.where(t_ != "", t_, z_); tzl = np.char.add(tz.astype(str), L_.astype(str))
c_tz, u_tz = pd.factorize(tz); c_tzl, u_tzl = pd.factorize(tzl); c_tz = c_tz.astype(np.int64); c_tzl = c_tzl.astype(np.int64)
KZ, KT = len(u_tz), len(u_tzl)
rsi = X.rsi_14.to_numpy(float)
ZONE = np.select([rsi < 35, rsi < 50, rsi < 65, rsi >= 65], [0, 1, 2, 3], -1)
ZN = ["Z0 <35", "Z1 35-50", "Z2 50-65", "Z3 >=65"]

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
cq = pd.DataFrame({"d": D[el], "b": Bk.band[el], "q": Bk.aq(el), "r": BR[el]})
BA = np.full(n, np.nan); BA[el] = BR[el] - cq.groupby(["d", "b", "q"]).r.transform("mean").to_numpy()
inM, inV = window(D, MINE), window(D, VERIFY)
WIN = np.where(inM, 0, np.where(inV, 1, -1))
# zone x window baselines over ALL eligible bars
ZA = np.full(n, np.nan); ZB = np.full(n, np.nan); BASE = {}
for w in (0, 1):
    for z in range(4):
        m = Bk.ok & (WIN == w) & (ZONE == z) & np.isfinite(A)
        ma, mb = float(np.nanmean(A[m])), float(np.nanmean(BA[m])); BASE[f"{['MINE','VERIFY'][w]} {ZN[z]}"] = [round(ma, 3), round(mb, 2), int(m.sum())]
        ZA[m] = A[m] - ma; ZB[m] = BA[m] - mb
log("zone baselines", BASE)

base = np.flatnonzero(Bk.liq)
SAME = {k: np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]] for k in range(1, 5)}
lagc = lambda c, k: np.r_[np.full(k, -1, np.int64), c[:-k]]


def pairs_seq(c, K, length):
    key = np.zeros(n, np.int64); ok = np.ones(n, bool)
    for k in range(length - 1, 0, -1):
        key = key * K + np.maximum(lagc(c, k), 0); ok &= SAME[k]
    key = key * K + c; i = base[ok[base]]; return i, key[i]


def pairs_C2():
    I, Kk = [], []
    for i in range(1, 5):
        m = base[SAME[i][base]]; I.append(m); Kk.append(c_tzl[m - i] * KT + c_tzl[m])
    z = np.unique(np.stack([np.concatenate(I), np.concatenate(Kk)], 1), axis=0); return z[:, 0], z[:, 1]


def label(fam, key):
    if fam == "TZ2": return f"{u_tz[key // KZ]} > {u_tz[key % KZ]}"
    if fam == "TZ3": return f"{u_tz[key // (KZ * KZ)]} > {u_tz[(key // KZ) % KZ]} > {u_tz[key % KZ]}"
    if fam == "TZL2": return f"{u_tzl[key // KT]} > {u_tzl[key % KT]}"
    return f"{u_tzl[key // KT]} … {u_tzl[key % KT]}"


FAMS = {"TZ2": lambda: pairs_seq(c_tz, KZ, 2), "TZ3": lambda: pairs_seq(c_tz, KZ, 3),
        "TZL2": lambda: pairs_seq(c_tzl, KT, 2), "C2": pairs_C2}


def events_norep(i, k):
    o = np.lexsort((i, k)); i, k = i[o], k[o]
    rep = np.r_[False, (k[1:] == k[:-1]) & (tk[i[1:]] == tk[i[:-1]]) & (i[1:] - i[:-1] <= 5)]
    keep = ~rep & Bk.ok[i] & np.isfinite(ZA[i]) & (ZONE[i] >= 0); return i[keep], k[keep]


def day_t(keys, x, d):
    df = pd.DataFrame({"k": keys, "d": d, "x": x}).groupby(["k", "d"]).x.agg(["sum", "size"]).reset_index()
    g = df.groupby("k").agg(S=("sum", "sum"), W=("size", "sum"), days=("d", "size")); g["mean"] = g.S / g.W
    df = df.join(g["mean"], on="k"); df["r2"] = (df["sum"] - df["mean"] * df["size"]) ** 2
    g["se"] = np.sqrt(df.groupby("k").r2.sum()) / g.W; g["t"] = g["mean"] / g.se; return g


EV = {}
for fam, f in FAMS.items():
    EV[fam] = events_norep(*f()); log(f"{fam}: events {len(EV[fam][0])}")

# ═════════ TEST 1 — interaction replication (deciding) ═════════
U1 = []
for fam, (i, k) in EV.items():
    df = pd.DataFrame({"k": k, "z": ZONE[i], "w": WIN[i], "x": ZA[i], "d": D[i]})
    df = df[df.z.isin([0, 3]) & (df.w >= 0)]
    g = df.groupby(["k", "w", "z"]).agg(m=("x", "mean"), n=("x", "size"), days=("d", "nunique")).unstack(["w", "z"])
    need = ((g[("n", 0, 0)] >= 150) & (g[("n", 0, 3)] >= 150) & (g[("days", 0, 0)] >= 50) & (g[("days", 0, 3)] >= 50)
            & (g[("n", 1, 0)] >= 30) & (g[("n", 1, 3)] >= 30))
    g = g[need.fillna(False)]
    for key, r in g.iterrows():
        U1.append({"fam": fam, "label": label(fam, int(key)), "dM": float(r[("m", 0, 0)] - r[("m", 0, 3)]), "dV": float(r[("m", 1, 0)] - r[("m", 1, 3)]),
                   "nM0": int(r[("n", 0, 0)]), "nM3": int(r[("n", 0, 3)]), "nV0": int(r[("n", 1, 0)]), "nV3": int(r[("n", 1, 3)])})
U1 = pd.DataFrame(U1)
rho = float(spearmanr(U1.dM, U1.dV).correlation)
perm = np.array([spearmanr(U1.dM, rng.permutation(U1.dV.to_numpy())).correlation for _ in range(1000)])
p = float((np.sum(perm >= rho) + 1) / (len(perm) + 1))
t1_pass = bool(rho >= 0.10 and p < 0.05)
by_fam = {f: {"units": int(len(g)), "rho": round(float(spearmanr(g.dM, g.dV).correlation), 3)} for f, g in U1.groupby("fam") if len(g) >= 10}
# descriptive: how often the MINE sign of delta holds in VERIFY, among large MINE deltas
big = U1[U1.dM.abs() >= U1.dM.abs().quantile(0.8)]
R = {"seal": SEAL, "zone_baselines": BASE,
     "test_1": {"units": int(len(U1)), "rho": round(rho, 3), "perm_p": round(p, 4), "perm_p95": round(float(np.percentile(perm, 95)), 3),
                "by_family": by_fam, "mean_abs_delta_MINE": round(float(U1.dM.abs().mean()), 3), "mean_abs_delta_VERIFY": round(float(U1.dV.abs().mean()), 3),
                "top20pct_|dM|_sign_kept": round(float((np.sign(big.dM) == np.sign(big.dV)).mean()), 3), "top20pct_n": int(len(big)),
                "top20pct_mean_dM": round(float((big.dM * np.sign(big.dM)).mean()), 3), "top20pct_mean_dV_signed": round(float((big.dV * np.sign(big.dM)).mean()), 3),
                "verdict": "PASS" if t1_pass else "INTERACTION_NULL"}}
log("TEST 1", R["test_1"])
U1.to_parquet(f"{H}/test1_units.parquet")

# ═════════ TEST 2 — zone cells (only if test 1 passed) ═════════
if t1_pass:
    CELLS = []; EVK = {}; OTHER = {}
    for fam, (i, k) in EV.items():
        ck = k * 4 + ZONE[i]; mM = inM[i]
        g = day_t(ck[mM], ZA[i[mM]], D[i[mM]]); elig = g[(g.W >= 200) & (g.days >= 80)]
        mv = inV[i]; iv, kv, zv = i[mv], k[mv], ZONE[i[mv]]
        o = np.argsort(kv * 4 + zv, kind="stable"); cv = (kv * 4 + zv)[o]; ivs = iv[o]
        cut = np.flatnonzero(np.r_[True, cv[1:] != cv[:-1]]); vmap = dict(zip(cv[cut].tolist(), np.split(ivs, cut[1:])))
        o2 = np.argsort(kv, kind="stable"); kv2 = kv[o2]; iv2 = iv[o2]
        c2 = np.flatnonzero(np.r_[True, kv2[1:] != kv2[:-1]]); smap = dict(zip(kv2[c2].tolist(), np.split(iv2, c2[1:])))
        for c, r in elig.iterrows():
            c = int(c); key, z = c // 4, c % 4; vi = vmap.get(c, np.empty(0, np.int64))
            CELLS.append({"fam": fam, "key": key, "zone": ZN[z], "label": label(fam, key), "n_M": int(r.W), "mean_M": float(r["mean"]), "t_M": float(r.t),
                          "n_V": int(len(vi)), "mean_V": float(ZA[vi].mean()) if len(vi) else np.nan})
            EVK[(fam, c)] = vi; OTHER[(fam, c)] = np.setdiff1d(smap.get(key, np.empty(0, np.int64)), vi)
        log(f"T2 {fam}: eligible cells {len(elig)}")
    C = pd.DataFrame(CELLS); C["c"] = C.key * 4 + C.zone.map({z: j for j, z in enumerate(ZN)})
    C = C.sort_values("t_M", ascending=False).reset_index(drop=True); NC = len(C); kc = max(10, int(round(0.01 * NC)))
    top, bot = C.head(kc), C.tail(kc)

    def pooled(rows):
        ix = np.unique(np.concatenate([EVK[(f, c)] for f, c in zip(rows.fam, rows.c)] + [np.empty(0, np.int64)]))
        return float(ZA[ix].mean()) if len(ix) else np.nan

    tv, bv = pooled(top), pooled(bot)
    P = np.array([pooled(C.iloc[rng.choice(NC, kc, replace=False)]) for _ in range(1000)]); p5, p95 = np.nanpercentile(P, [5, 95])
    go = {"buy": bool(tv > p95 and tv > 0), "veto": bool(bv < p5 and bv < 0)}
    m_ = kc * sum(go.values()); LV = 100 * 0.05 / max(m_, 1)

    def judge(rows, side):
        out, sg = [], (1 if side == "buy" else -1)
        for _, r in rows.iterrows():
            vi = EVK[(r.fam, r.c)]; x, d = ZA[vi], D[vi]
            rec = {"fam": r.fam, "zone": r.zone, "label": r.label, "n_M": r.n_M, "mean_M": round(r.mean_M, 3), "n_V": int(len(vi)), "days_V": int(len(np.unique(d)))}
            if len(vi) < 2:
                rec["verdict"] = "NOT_CONFIRMED"; out.append(rec); continue
            days, ix = np.unique(d, return_inverse=True); s_ = np.bincount(ix, x); w = np.bincount(ix)
            I = rng.integers(0, len(days), (5000, len(days))); bb = s_[I].sum(1) / w[I].sum(1)
            rec["mean_V"] = round(float(x.mean()), 3); rec["bound_V"] = round(float(np.percentile(bb, LV if sg > 0 else 100 - LV)), 3)
            y4 = d.astype("U4"); rec["years"] = {y: round(float(x[y4 == y].mean()), 3) for y in ("2024", "2025", "2026") if (y4 == y).any()}
            ov = OTHER[(r.fam, r.c)]; rec["vs_other_zones"] = ci_diff(rng, x, d, ZA[ov], D[ov], lvl=90) + [int(len(ov))] if len(ov) >= 2 else None
            rec["zbar_V"] = round(float(np.nanmean(ZB[vi])), 2); dz = rec["vs_other_zones"]
            ok = (rec["n_V"] >= 80 and rec["days_V"] >= 40 and sg * rec["mean_V"] >= 1.0 and sg * rec["bound_V"] > 0
                  and sum(sg * v > 0 for v in rec["years"].values()) >= 2 and dz is not None and sg * dz[0] >= 0.5
                  and (dz[1] > 0 if sg > 0 else dz[2] < 0) and sg * rec["zbar_V"] > 0)
            rec["verdict"] = "CANDIDATE" if ok else "NOT_CONFIRMED"; out.append(rec)
        return out

    gz = C[C.n_V >= 30]
    R["test_2"] = {"n_cells": NC, "set_size": kc, "cells_per_zone": C.zone.value_counts().to_dict(),
                   "deciding": {"top_V": round(tv, 3), "bottom_V": round(bv, 3), "top_M": round(float(np.average(top.mean_M, weights=top.n_M)), 3),
                                "bottom_M": round(float(np.average(bot.mean_M, weights=bot.n_M)), 3), "placebo_p5": round(float(p5), 3),
                                "placebo_p50": round(float(np.nanmedian(P)), 3), "placebo_p95": round(float(p95), 3),
                                "buy_side": "CONTINUE" if go["buy"] else "MINING_NULL", "veto_side": "CONTINUE" if go["veto"] else "MINING_NULL"},
                   "rank_ic_by_zone": {z: round(float(spearmanr(g.t_M, g.mean_V).correlation), 3) for z, g in gz.groupby("zone") if len(g) >= 10},
                   "top_share_by_zone": top.zone.value_counts().to_dict(),
                   "buy": judge(top, "buy") if go["buy"] else [], "veto": judge(bot, "veto") if go["veto"] else [],
                   "top_set": top[["fam", "zone", "label", "n_M", "mean_M", "t_M", "n_V", "mean_V"]].round(3).to_dict("records"),
                   "bottom_set": bot[["fam", "zone", "label", "n_M", "mean_M", "t_M", "n_V", "mean_V"]].round(3).to_dict("records")}
    C.to_parquet(f"{H}/test2_cells.parquet")
    log("TEST 2", R["test_2"]["deciding"])
else:
    R["test_2"] = "NOT RUN — test 1 INTERACTION_NULL (spec)"
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps({k: R[k] for k in ("zone_baselines", "test_1")}, indent=1, default=str))
if isinstance(R["test_2"], dict):
    print(json.dumps({k: R["test_2"][k] for k in ("n_cells", "set_size", "deciding", "rank_ic_by_zone", "top_share_by_zone")}, indent=1))
    for side in ("buy", "veto"):
        for r in R["test_2"][side]:
            print(side, r["verdict"], r["zone"], r["label"], r.get("mean_V"), r.get("bound_V"), r.get("years"), r.get("vs_other_zones"))
