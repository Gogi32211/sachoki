"""SEQ_LONG_V1 — 3-5 bar TZ+L patterns (A: direction+L exact order; C: exact TZL tokens with gaps in a 5-bar window),
standalone and inside Edge fires (within setup), MINE → VERIFY. See spec.json. Research only.
usage: backend/.venv/bin/python research_out/seq_long_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from numba import njit
from scipy.stats import spearmanr
from common import Book, edge_fires, ci_diff, window, MINE, VERIFY, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

SEED = 20261031; rng = np.random.default_rng(SEED)
Bk = Book(seed=SEED); n = Bk.n; tk = Bk.tk; D = Bk.D
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
X = a.execute(f"""SELECT ticker, t_sig, z_sig, l_sig FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
assert len(X) == n and (X.ticker.to_numpy() == tk).all()
t_ = X.t_sig.fillna("").astype(str).to_numpy(); z_ = X.z_sig.fillna("").astype(str).to_numpy(); L_ = X.l_sig.fillna("").astype(str).to_numpy()
tz = np.where(t_ != "", t_, z_)
tzl = np.char.add(tz.astype(str), L_.astype(str)); dl = np.char.add(np.where(t_ != "", "T|", "Z|"), L_.astype(str))
c_tzl, u_tzl = pd.factorize(tzl); c_dl, u_dl = pd.factorize(dl)
c_tzl = c_tzl.astype(np.int64); c_dl = c_dl.astype(np.int64); KT, KD = len(u_tzl), len(u_dl)
log("alphabets TZL", KT, "DL", KD)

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

base = np.flatnonzero(Bk.liq)                     # pattern END bars considered (liquid); lags may be any bar of the ticker
same = lambda k: np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
SAME = {k: same(k) for k in range(1, 5)}


def lagc(c, k): return np.r_[np.full(k, -1, np.int64), c[:-k]]


def pairs_A(length, c=c_dl, K=KD):
    key = np.zeros(n, np.int64); ok = np.ones(n, bool)
    for k in range(length - 1, 0, -1):
        key = key * K + np.maximum(lagc(c, k), 0); ok &= SAME[k]
    key = key * K + c
    i = base[ok[base]]; return i, key[i]


def pairs_C2():
    I, Kk = [], []
    for i in range(1, 5):
        m = base[SAME[i][base]]; I.append(m); Kk.append(c_tzl[m - i] * KT + c_tzl[m])
    return dedup(np.concatenate(I), np.concatenate(Kk))


def pairs_C3():
    I, Kk = [], []
    for i in range(2, 5):
        for j in range(1, i):
            m = base[SAME[i][base]]; I.append(m); Kk.append((c_tzl[m - i] * KT + c_tzl[m - j]) * KT + c_tzl[m])
    return dedup(np.concatenate(I), np.concatenate(Kk))


def dedup(i, k):
    z = np.unique(np.stack([i, k], 1), axis=0); return z[:, 0], z[:, 1]


def single_tzl():
    return base, c_tzl[base]


def label(fam, key):
    if fam.startswith("A"):
        ln = int(fam[1]); parts = []
        for _ in range(ln):
            parts.append(u_dl[key % KD]); key //= KD
        return " > ".join(reversed(parts))
    if fam == "C2":
        return f"{u_tzl[key // KT]} … {u_tzl[key % KT]}"
    if fam == "C3":
        return f"{u_tzl[key // (KT * KT)]} … {u_tzl[(key // KT) % KT]} … {u_tzl[key % KT]}"
    return str(key)


FAMS = {"A3": (lambda: pairs_A(3), "A2", lambda k: k % (KD * KD)),
        "A4": (lambda: pairs_A(4), "A2", lambda k: k % (KD * KD)),
        "A5": (lambda: pairs_A(5), "A2", lambda k: k % (KD * KD)),
        "C2": (pairs_C2, "T1", lambda k: k % KT),
        "C3": (pairs_C3, "C2", lambda k: k % (KT * KT))}
CTRL_BUILD = {"A2": lambda: pairs_A(2), "T1": single_tzl, "C2": pairs_C2}


def events_norep(i, k):
    """drop a repeat: same key on the same ticker within the previous 5 bars."""
    o = np.lexsort((i, k)); i, k = i[o], k[o]
    rep = np.r_[False, (k[1:] == k[:-1]) & (tk[i[1:]] == tk[i[:-1]]) & (i[1:] - i[:-1] <= 5)]
    keep = ~rep & Bk.ok[i] & np.isfinite(A[i]); return i[keep], k[keep]


def keymap(i, k, mask):
    i, k = i[mask], k[mask]; o = np.argsort(k, kind="stable"); i, k = i[o], k[o]
    cut = np.flatnonzero(np.r_[True, k[1:] != k[:-1]]); return dict(zip(k[cut].tolist(), np.split(i, cut[1:])))


def day_t(keys, x, d):
    df = pd.DataFrame({"k": keys, "d": d, "x": x}).groupby(["k", "d"]).x.agg(["sum", "size"]).reset_index()
    g = df.groupby("k").agg(S=("sum", "sum"), W=("size", "sum"), days=("d", "size")); g["mean"] = g.S / g.W
    df = df.join(g["mean"], on="k"); df["r2"] = (df["sum"] - df["mean"] * df["size"]) ** 2
    g["se"] = np.sqrt(df.groupby("k").r2.sum()) / g.W; return g


def bound(x, d, lvl_lo):
    days, ix = np.unique(d, return_inverse=True); s_ = np.bincount(ix, x); w = np.bincount(ix)
    I = rng.integers(0, len(days), (5000, len(days))); return np.percentile(s_[I].sum(1) / w[I].sum(1), [lvl_lo, 100 - lvl_lo])


# ═════════ PART 1 — standalone ═════════
CTRL_EV = {}
for nm, f in CTRL_BUILD.items():
    i, k = events_norep(*f()); CTRL_EV[nm] = keymap(i, k, inV[i])
SEQ = []; EVK = {}; PAIRS = {}
for fam, (build, cfam, cmap) in FAMS.items():
    pi, pk = build(); PAIRS[fam] = (pi, pk)
    i, k = events_norep(pi, pk); mM = inM[i]
    g = day_t(k[mM], A[i[mM]], D[i[mM]]); g["t"] = g["mean"] / g.se
    elig = g[(g.W >= 300) & (g.days >= 100)]
    vm = keymap(i, k, inV[i])
    for key, r in elig.iterrows():
        vi = vm.get(int(key), np.empty(0, np.int64))
        SEQ.append({"fam": fam, "key": int(key), "label": label(fam, int(key)), "n_M": int(r.W), "days_M": int(r.days),
                    "mean_M": float(r["mean"]), "t_M": float(r.t), "n_V": int(len(vi)), "mean_V": float(A[vi].mean()) if len(vi) else np.nan})
        EVK[(fam, int(key))] = vi
    log(f"P1 {fam}: events {len(i)}, eligible keys {len(elig)}")
S = pd.DataFrame(SEQ).sort_values("t_M", ascending=False).reset_index(drop=True); NE = len(S); kset = max(10, int(round(0.01 * NE)))
top, bot = S.head(kset), S.tail(kset)


def pooled(rows):
    ix = np.unique(np.concatenate([EVK[(f, k)] for f, k in zip(rows.fam, rows.key)] + [np.empty(0, np.int64)]))
    return float(A[ix].mean()) if len(ix) else np.nan, int(len(ix))


tv, tn = pooled(top); bv, bn = pooled(bot)
P = np.array([pooled(S.iloc[rng.choice(NE, kset, replace=False)])[0] for _ in range(1000)]); p5, p95 = np.nanpercentile(P, [5, 95])
go1 = {"buy": bool(tv > p95 and tv > 0), "veto": bool(bv < p5 and bv < 0)}
log(f"P1 keys {NE} set {kset} | top {tv:+.3f} bottom {bv:+.3f} placebo p5 {p5:+.3f} p50 {np.nanmedian(P):+.3f} p95 {p95:+.3f} → {go1}")
m1 = kset * sum(go1.values()); LV1 = 100 * 0.05 / max(m1, 1)


def judge1(rows, side):
    out, sg = [], (1 if side == "buy" else -1)
    for _, r in rows.iterrows():
        vi = EVK[(r.fam, r.key)]; x, d = A[vi], D[vi]
        rec = {"fam": r.fam, "label": r.label, "n_M": r.n_M, "mean_M": round(r.mean_M, 3), "n_V": int(len(vi)), "days_V": int(len(np.unique(d)))}
        if len(vi) < 2:
            rec["verdict"] = "NOT_CONFIRMED"; out.append(rec); continue
        lo, hi = bound(x, d, LV1); rec["mean_V"] = round(float(x.mean()), 3); rec["bound_V"] = round(float(lo if sg > 0 else hi), 3)
        y4 = d.astype("U4"); rec["years"] = {y: round(float(x[y4 == y].mean()), 3) for y in ("2024", "2025", "2026") if (y4 == y).any()}
        cfam, cmap = FAMS[r.fam][1], FAMS[r.fam][2]
        cv = np.setdiff1d(CTRL_EV[cfam].get(int(cmap(r.key)), np.empty(0, np.int64)), vi)
        dl_ = ci_diff(rng, x, d, A[cv], D[cv], lvl=90) + [int(len(cv))]; rec["vs_last2"] = dl_
        rec["barrier_adj_V"] = round(float(np.nanmean(BA[vi])), 2)
        ok = (rec["n_V"] >= 100 and rec["days_V"] >= 50 and sg * rec["mean_V"] >= 1.0 and sg * rec["bound_V"] > 0
              and sum(sg * v > 0 for v in rec["years"].values()) >= 2 and sg * dl_[0] >= 0.5
              and (dl_[1] > 0 if sg > 0 else dl_[2] < 0) and sg * rec["barrier_adj_V"] > 0)
        rec["verdict"] = "CANDIDATE" if ok else "NOT_CONFIRMED"; out.append(rec)
    return out


def ric(df, sc, vv, nmin):
    g = df[df.n_V >= nmin]; res = {"all": round(float(spearmanr(g[sc], g[vv]).correlation), 3)}
    for f, gg in g.groupby("fam"):
        if len(gg) >= 10: res[f] = round(float(spearmanr(gg[sc], gg[vv]).correlation), 3)
    return res


fam_top = {f: round(pooled(g.head(max(3, int(round(0.01 * len(g))))))[0], 3) for f, g in S.groupby("fam", sort=False)}
R1 = {"n_keys": NE, "set_size": kset, "keys_per_family": S.fam.value_counts().to_dict(),
      "deciding": {"top_V": round(tv, 3), "top_bars": tn, "bottom_V": round(bv, 3), "bottom_bars": bn,
                   "top_M": round(float(np.average(top.mean_M, weights=top.n_M)), 3), "bottom_M": round(float(np.average(bot.mean_M, weights=bot.n_M)), 3),
                   "placebo_p5": round(float(p5), 3), "placebo_p50": round(float(np.nanmedian(P)), 3), "placebo_p95": round(float(p95), 3),
                   "buy_side": "CONTINUE" if go1["buy"] else "MINING_NULL", "veto_side": "CONTINUE" if go1["veto"] else "MINING_NULL"},
      "rank_ic": ric(S, "t_M", "mean_V", 30), "family_own_top1pct_V": fam_top,
      "set_share_by_family": top.fam.value_counts().to_dict(),
      "buy": judge1(top, "buy") if go1["buy"] else [], "veto": judge1(bot, "veto") if go1["veto"] else [],
      "top_set": top[["fam", "label", "n_M", "mean_M", "t_M", "n_V", "mean_V"]].round(3).to_dict("records"),
      "bottom_set": bot[["fam", "label", "n_M", "mean_M", "t_M", "n_V", "mean_V"]].round(3).to_dict("records")}
S.to_parquet(f"{H}/part1_keys.parquet")

# ═════════ PART 2 — inside Edge fires, within setup ═════════
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i"); F = F[np.isfinite(A[F.i.to_numpy()])].reset_index(drop=True)
E = F.assign(setup=F.codes.str.split()).explode("setup")[["i", "setup", "d"]].reset_index(drop=True)
E["x"] = A[E.i.to_numpy()]; E["ba"] = BA[E.i.to_numpy()]; E["M"] = inM[E.i.to_numpy()]; E["V"] = inV[E.i.to_numpy()]
fire_set = np.unique(F.i.to_numpy()); log("P2 fires", len(F), "exploded", len(E))
tot = {w: E[E[w]].groupby("setup").agg(S=("x", "sum"), W=("x", "size")) for w in ("M", "V")}


def fire_pairs(pi, pk):
    m = np.isin(pi, fire_set); return pd.DataFrame({"i": pi[m], "k": pk[m]})


CTRL_FP = {nm: fire_pairs(*f()) for nm, f in CTRL_BUILD.items()}
CELLS = []; FP = {}
for fam, (build, cfam, cmap) in FAMS.items():
    fp = fire_pairs(*PAIRS[fam]); FP[fam] = fp
    J = E.merge(fp, on="i")
    m = J[J.M]
    dd = m.groupby(["setup", "k", "d"]).x.agg(["sum", "size"]).reset_index()
    g = dd.groupby(["setup", "k"]).agg(S=("sum", "sum"), W=("size", "sum"), days=("d", "size")); g["mean"] = g.S / g.W
    dd = dd.join(g["mean"], on=["setup", "k"]); dd["r2"] = (dd["sum"] - dd["mean"] * dd["size"]) ** 2
    g["se"] = np.sqrt(dd.groupby(["setup", "k"]).r2.sum()) / g.W
    T = tot["M"].reindex(g.index.get_level_values(0))
    g["n_out"] = T.W.to_numpy() - g.W.to_numpy(); g["mean_out"] = (T.S.to_numpy() - g.S.to_numpy()) / g.n_out
    g["score"] = (g["mean"] - g.mean_out) / g.se
    elig = g[(g.W >= 100) & (g.days >= 50) & (g.n_out >= 100)]
    v = J[J.V].groupby(["setup", "k"]).agg(S=("x", "sum"), W=("x", "size")).reindex(elig.index).fillna(0)
    TV = tot["V"].reindex(elig.index.get_level_values(0))
    nV = v.W.to_numpy(); dV = np.where(nV > 0, v.S.to_numpy() / np.maximum(nV, 1) - (TV.S.to_numpy() - v.S.to_numpy()) / np.maximum(TV.W.to_numpy() - nV, 1), np.nan)
    for (st, k), r, nv, dv in zip(elig.index, elig.itertuples(), nV, dV):
        CELLS.append({"fam": fam, "setup": st, "key": int(k), "label": label(fam, int(k)), "n_M": int(r.W), "days_M": int(r.days),
                      "diff_M": float(r.mean - r.mean_out), "score": float(r.score), "n_V": int(nv), "diff_V": float(dv)})
    log(f"P2 {fam}: eligible cells {len(elig)}")
C = pd.DataFrame(CELLS).sort_values("score", ascending=False).reset_index(drop=True); NC = len(C); kc = max(10, int(round(0.01 * NC)))
top2, bot2 = C.head(kc), C.tail(kc)


def stat2(rows):
    w = np.where(rows.n_V >= 10, rows.n_V, 0).astype(float); dv = np.nan_to_num(rows.diff_V.to_numpy())
    return float((w * dv).sum() / w.sum()) if w.sum() > 0 else np.nan


tv2, bv2 = stat2(top2), stat2(bot2)
P2 = np.array([stat2(C.iloc[rng.choice(NC, kc, replace=False)]) for _ in range(1000)]); q5, q95 = np.nanpercentile(P2, [5, 95])
go2 = {"booster": bool(tv2 > q95 and tv2 > 0), "damper": bool(bv2 < q5 and bv2 < 0)}
log(f"P2 cells {NC} set {kc} | top {tv2:+.3f} bottom {bv2:+.3f} placebo p5 {q5:+.3f} p50 {np.nanmedian(P2):+.3f} p95 {q95:+.3f} → {go2}")
m2 = kc * sum(go2.values()); LVL2 = 100 - 2 * 100 * 0.05 / max(m2, 1)


def judge2(rows, side):
    out, sg = [], (1 if side == "booster" else -1)
    for _, r in rows.iterrows():
        cfam, cmap = FAMS[r.fam][1], FAMS[r.fam][2]
        fp = FP[r.fam]; pin = set(fp.i[fp.k == r.key].tolist())
        cf = CTRL_FP[cfam]; cin = set(cf.i[cf.k == int(cmap(r.key))].tolist())
        sub = E[E.V & (E.setup == r.setup)]; has = sub.i.isin(pin).to_numpy(); hasc = sub.i.isin(cin).to_numpy()
        a_, b_, c_ = sub[has], sub[~has], sub[hasc & ~has]
        rec = {"fam": r.fam, "setup": r.setup, "label": r.label, "n_M": r.n_M, "diff_M": round(r.diff_M, 3), "n_V": int(len(a_)), "days_V": int(a_.d.nunique())}
        if len(a_) < 2 or len(b_) < 2:
            rec["verdict"] = "NOT_CONFIRMED"; out.append(rec); continue
        dci = ci_diff(rng, a_.x, a_.d, b_.x, b_.d, lvl=LVL2, nb=5000); rec["diff_V"] = dci
        y, yb = a_.d.str[:4], b_.d.str[:4]
        rec["years"] = {yy: round(float(a_.x[y == yy].mean() - b_.x[yb == yy].mean()), 3) for yy in ("2024", "2025", "2026") if (y == yy).any()}
        rec["vs_last2"] = ci_diff(rng, a_.x, a_.d, c_.x, c_.d, lvl=90) + [int(len(c_))] if len(c_) >= 2 else None
        rec["barrier_diff_V"] = round(float(a_.ba.mean() - b_.ba.mean()), 2)
        l2 = rec["vs_last2"]
        ok = (rec["n_V"] >= 50 and rec["days_V"] >= 30 and sg * dci[0] >= 1.0 and (dci[1] > 0 if sg > 0 else dci[2] < 0)
              and sum(sg * v > 0 for v in rec["years"].values()) >= 2 and l2 is not None and sg * l2[0] >= 0.5
              and (l2[1] > 0 if sg > 0 else l2[2] < 0) and sg * rec["barrier_diff_V"] > 0)
        rec["verdict"] = "CANDIDATE" if ok else "NOT_CONFIRMED"; out.append(rec)
    return out


R2 = {"n_cells": NC, "set_size": kc, "cells_per_family": C.fam.value_counts().to_dict(),
      "deciding": {"top_V": round(tv2, 3), "bottom_V": round(bv2, 3),
                   "top_M": round(float(np.average(top2.diff_M, weights=top2.n_M)), 3), "bottom_M": round(float(np.average(bot2.diff_M, weights=bot2.n_M)), 3),
                   "placebo_p5": round(float(q5), 3), "placebo_p50": round(float(np.nanmedian(P2)), 3), "placebo_p95": round(float(q95), 3),
                   "booster_side": "CONTINUE" if go2["booster"] else "MINING_NULL", "damper_side": "CONTINUE" if go2["damper"] else "MINING_NULL"},
      "rank_ic": ric(C.rename(columns={"diff_V": "mean_V"}), "score", "mean_V", 20),
      "set_share_by_family": top2.fam.value_counts().to_dict(),
      "booster": judge2(top2, "booster") if go2["booster"] else [], "damper": judge2(bot2, "damper") if go2["damper"] else [],
      "top_set": top2[["fam", "setup", "label", "n_M", "diff_M", "score", "n_V", "diff_V"]].round(3).to_dict("records"),
      "bottom_set": bot2[["fam", "setup", "label", "n_M", "diff_M", "score", "n_V", "diff_V"]].round(3).to_dict("records")}
C.to_parquet(f"{H}/part2_cells.parquet")
json.dump({"seal": SEAL, "part1_standalone": R1, "part2_edge": R2}, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for nm, R in (("P1", R1), ("P2", R2)):
    print(nm, json.dumps({k: R[k] for k in R if k in ("deciding", "rank_ic", "family_own_top1pct_V", "set_share_by_family")}, default=str))
    for side in ("buy", "veto", "booster", "damper"):
        for r in R.get(side, []):
            print(" ", side, r["verdict"], r.get("setup", ""), r["label"], r.get("mean_V", r.get("diff_V")), r.get("years"), r.get("vs_last2"))
