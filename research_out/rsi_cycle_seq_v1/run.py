"""RSI_CYCLE_SEQ_V1 — sequences at the three RSI-cycle decision points (W1 oversold exit, W2 phase-1 reclaim, W3 phase-2
hold), each with its own forward target. See spec.json. Research only.
usage: backend/.venv/bin/python research_out/rsi_cycle_seq_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from numba import njit
from scipy.stats import spearmanr
from common import Book, window, MINE, VERIFY, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

SEED = 20261102; rng = np.random.default_rng(SEED)
Bk = Book(seed=SEED); n = Bk.n; tk = Bk.tk; D = Bk.D
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
X = a.execute(f"""SELECT ticker, t_sig, z_sig, l_sig, rsi_14 FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
assert len(X) == n and (X.ticker.to_numpy() == tk).all()
rsi = X.rsi_14.to_numpy(float)
t_ = X.t_sig.fillna("").astype(str).to_numpy(); z_ = X.z_sig.fillna("").astype(str).to_numpy(); L_ = X.l_sig.fillna("").astype(str).to_numpy()
tz = np.where(t_ != "", t_, z_); tzl = np.char.add(tz.astype(str), L_.astype(str))
c_tz, u_tz = pd.factorize(tz); c_tzl, u_tzl = pd.factorize(tzl); c_tz = c_tz.astype(np.int64); c_tzl = c_tzl.astype(np.int64)
KZ, KT = len(u_tz), len(u_tzl)
same1 = np.r_[False, tk[1:] == tk[:-1]]
ok_start = Bk.liq & (D >= "2021-10-04") & (D <= "2026-07-20") & (np.arange(n) + 61 < Bk.ends_of)
prev = np.r_[np.nan, rsi[:-1]]


@njit(cache=False)
def phase1_points(rsi, lo, hi, cl, starts, ends_of):
    o1 = np.full((len(starts), 3), -1.0); o2 = np.full((len(starts), 3), -1.0)
    for q in range(len(starts)):
        s = starts[q]; end = ends_of[s]; e = -1; lowA = lo[s]; minR = rsi[s]
        for j in range(s, min(s + 31, end)):
            if rsi[j] >= 30: e = j; break
            lowA = min(lowA, lo[j]); minR = min(minR, rsi[j])
        if e < 0 or e + 41 >= end: continue
        if rsi[e] < 50:                                   # W1
            y = 0.0
            for j in range(e + 1, e + 41):
                if rsi[j] >= 50: y = 100.0; break
                if rsi[j] < 30: break
            o1[q, 0] = e; o1[q, 1] = y; o1[q, 2] = 0 if minR < 20 else (1 if minR < 25 else 2)
        f = -1                                            # chain (history only) → W2
        for j in range(e, min(e + 41, end)):
            if rsi[j] >= 50: f = j; break
            if rsi[j] < 30: break
        if f < 0: continue
        p = -1; h1 = hi[f]
        for k in range(f + 1, min(f + 21, end)):
            if rsi[k] < 50: p = k; break
            h1 = max(h1, hi[k])
        if p < 0: continue
        r = -1; mn = rsi[p]; ml = lo[p]
        for k in range(p, min(p + 41, end)):
            mn = min(mn, rsi[k]); ml = min(ml, lo[k])
            if rsi[k] >= 50: r = k; break
            if rsi[k] < 30: break
        if r < 0 or r + 21 >= end: continue
        y = 0.0
        for k in range(r + 1, r + 21):
            if cl[k] > h1: y = 100.0; break
            if rsi[k] < 40: break
        dep = 0 if mn >= 45 else (1 if mn >= 40 else 2)
        o2[q, 0] = r; o2[q, 1] = y; o2[q, 2] = dep * 2 + (1 if ml > lowA else 0)
    return o1, o2


@njit(cache=False)
def phase2_points(rsi, hi, cl, starts, ends_of):
    o = np.full((len(starts), 3), -1.0)
    for q in range(len(starts)):
        u = starts[q]; end = ends_of[u]; p = -1; h = hi[u]
        for j in range(u, min(u + 41, end)):
            if rsi[j] < 50: p = j; break
            h = max(h, hi[j])
        if p < 0: continue
        r = -1; mn = rsi[p]
        for k in range(p, min(p + 31, end)):
            mn = min(mn, rsi[k])
            if rsi[k] >= 50: r = k; break
            if rsi[k] < 40: break
        if r < 0 or r + 21 >= end: continue
        y = 0.0
        for k in range(r + 1, r + 21):
            if cl[k] > h: y = 100.0; break
            if rsi[k] < 40: break
        o[q, 0] = r; o[q, 1] = y; o[q, 2] = 0 if mn < 45 else 1
    return o


s1 = np.flatnonzero(ok_start & same1 & (rsi < 30) & (prev >= 30)).astype(np.int64)
s2 = np.flatnonzero(ok_start & same1 & (rsi >= 60) & (prev < 60)).astype(np.int64)
o1, o2 = phase1_points(rsi, Bk.l, Bk.h, Bk.c, s1, Bk.ends_of); o3 = phase2_points(rsi, Bk.h, Bk.c, s2, Bk.ends_of)
el = np.flatnonzero(Bk.ok); A = np.full(n, np.nan); A[el] = Bk.adj(el); log("book adj done")
inM, inV = window(D, MINE), window(D, VERIFY)

PTS = {}
for nm, o in (("W1", o1), ("W2", o2), ("W3", o3)):
    o = o[o[:, 0] >= 0]; i = o[:, 0].astype(np.int64)
    df = pd.DataFrame({"i": i, "y": o[:, 1], "st": o[:, 2].astype(int)}).drop_duplicates("i")
    df = df[Bk.ok[df.i.to_numpy()] & np.isfinite(A[df.i.to_numpy()])].reset_index(drop=True)
    df["d"] = D[df.i.to_numpy()]; df["w"] = np.where(inM[df.i.to_numpy()], 0, np.where(inV[df.i.to_numpy()], 1, -1)); df = df[df.w >= 0].reset_index(drop=True)
    df["b"] = A[df.i.to_numpy()]
    for w in (0, 1):
        m = df.w == w; df.loc[m, "y_adj"] = df.y[m] - df.y[m].mean(); df.loc[m, "b_adj"] = df.b[m] - df.b[m].mean()
    PTS[nm] = df
    log(nm, "points", len(df), "base y MINE/VERIFY", round(df.y[df.w == 0].mean(), 1), round(df.y[df.w == 1].mean(), 1))


def keys_for(i):
    """(row-position, family, key) for the point bars i."""
    out = []
    ok1 = same1[i]; p = np.flatnonzero(ok1)
    out.append(pd.DataFrame({"pos": p, "fam": "TZ2", "k": c_tz[i[p] - 1] * KZ + c_tz[i[p]]}))
    out.append(pd.DataFrame({"pos": p, "fam": "TZL2", "k": c_tzl[i[p] - 1] * KT + c_tzl[i[p]]}))
    for lag in range(1, 5):
        okl = np.r_[np.zeros(lag, bool), tk[lag:] == tk[:-lag]][i]; p = np.flatnonzero(okl)
        out.append(pd.DataFrame({"pos": p, "fam": "C2", "k": c_tzl[i[p] - lag] * KT + c_tzl[i[p]]}))
    return pd.concat(out).drop_duplicates()


def label(fam, k):
    if fam == "TZ2": return f"{u_tz[k // KZ]} > {u_tz[k % KZ]}"
    if fam == "TZL2": return f"{u_tzl[k // KT]} > {u_tzl[k % KT]}"
    return f"{u_tzl[k // KT]} … {u_tzl[k % KT]}"


R = {"seal": SEAL, "points": {}}
SETS = {}
for nm, df in PTS.items():
    KK = keys_for(df.i.to_numpy()); KK = KK.join(df[["d", "w", "y_adj", "b_adj"]], on="pos")
    M = KK[KK.w == 0]
    dd = M.groupby(["fam", "k", "d"]).y_adj.agg(["sum", "size"]).reset_index()
    g = dd.groupby(["fam", "k"]).agg(S=("sum", "sum"), W=("size", "sum"), days=("d", "size")); g["mean"] = g.S / g.W
    dd = dd.join(g["mean"], on=["fam", "k"]); dd["r2"] = (dd["sum"] - dd["mean"] * dd["size"]) ** 2
    g["se"] = np.sqrt(dd.groupby(["fam", "k"]).r2.sum()) / g.W; g["t"] = g["mean"] / g.se
    elig = g[(g.W >= 100) & (g.days >= 50)].sort_values("t", ascending=False)
    V = KK[KK.w == 1]; vpos = V.groupby(["fam", "k"]).pos.apply(np.array)
    base = {"MINE": round(float(df.y[df.w == 0].mean()), 2), "VERIFY": round(float(df.y[df.w == 1].mean()), 2),
            "n_MINE": int((df.w == 0).sum()), "n_VERIFY": int((df.w == 1).sum()),
            "strata_VERIFY": df[df.w == 1].groupby("st").y.agg(["mean", "size"]).round(2).to_dict("index")}
    rec = {"base": base, "eligible_keys": int(len(elig)), "keys_per_family": elig.reset_index().fam.value_counts().to_dict()}
    if len(elig) < 30:
        rec["verdict"] = "UNDERPOWERED"; R["points"][nm] = rec; log(nm, rec); continue
    rows = []
    for (fam, k), r in elig.iterrows():
        vp = vpos.get((fam, k), np.empty(0, np.int64))
        rows.append({"fam": fam, "k": int(k), "label": label(fam, int(k)), "n_M": int(r.W), "y_M": float(r["mean"]), "t_M": float(r.t),
                     "n_V": int(len(vp)), "y_V": float(df.y_adj.to_numpy()[vp].mean()) if len(vp) else np.nan, "vpos": vp})
    S = pd.DataFrame(rows); kset = max(10, int(round(0.01 * len(S)))); top = S.head(kset)

    def pooled(rr):
        ix = np.unique(np.concatenate(list(rr.vpos) + [np.empty(0, np.int64)]))
        return float(df.y_adj.to_numpy()[ix].mean()) if len(ix) else np.nan

    tv = pooled(top); P = np.array([pooled(S.iloc[rng.choice(len(S), kset, replace=False)]) for _ in range(1000)])
    p95 = float(np.nanpercentile(P, 95)); go = bool(tv > p95 and tv > 0)
    g30 = S[S.n_V >= 20]
    rec.update({"set_size": kset, "top_y_M": round(float(np.average(top.y_M, weights=top.n_M)), 2), "top_y_V": round(tv, 2),
                "placebo_p50": round(float(np.nanmedian(P)), 2), "placebo_p95": round(p95, 2),
                "rank_ic": round(float(spearmanr(g30.t_M, g30.y_V).correlation), 3) if len(g30) >= 10 else None,
                "top_b_V": round(float(df.b_adj.to_numpy()[np.unique(np.concatenate(list(top.vpos)))].mean()), 3),
                "deciding": "CONTINUE" if go else "MINING_NULL",
                "top_set": top.drop(columns="vpos").round(2).to_dict("records")})
    if go:
        SETS[nm] = (df, top)
    R["points"][nm] = rec; log(nm, {k: v for k, v in rec.items() if k != "top_set"})

m_ = sum(len(t) for _, t in SETS.values()); LV = 100 * 0.05 / max(m_, 1)


def lb(x, d):
    days, ix = np.unique(d, return_inverse=True); s_ = np.bincount(ix, x); w = np.bincount(ix)
    I = rng.integers(0, len(days), (5000, len(days))); return float(np.percentile(s_[I].sum(1) / w[I].sum(1), LV))


for nm, (df, top) in SETS.items():
    V = df[df.w == 1]; out = []
    for _, r in top.iterrows():
        sub = df.iloc[r.vpos]; x, d = sub.y_adj.to_numpy(), sub.d.to_numpy()
        rec = {"fam": r.fam, "label": r.label, "n_M": r.n_M, "y_M": round(r.y_M, 2), "n_V": int(len(sub)), "days_V": int(sub.d.nunique())}
        if len(sub) < 2:
            rec["verdict"] = "NOT_CONFIRMED"; out.append(rec); continue
        rec["y_V"] = round(float(x.mean()), 2); rec["y_lb"] = round(lb(x, d), 2)
        rec["b_V"] = round(float(sub.b_adj.mean()), 3); rec["b_lb"] = round(lb(sub.b_adj.to_numpy(), d), 3)
        y4 = d.astype("U4"); rec["years"] = {y: round(float(x[y4 == y].mean()), 2) for y in ("2024", "2025", "2026") if (y4 == y).any()}
        rest = V.drop(index=sub.index, errors="ignore"); num = den = 0.0
        for st, gs in sub.groupby("st"):
            gr = rest[rest.st == st]
            if len(gr):
                num += len(gs) * (gs.y.mean() - gr.y.mean()); den += len(gs)
        rec["strata_y_V"] = round(num / den, 2) if den else None
        ok = (rec["n_V"] >= 50 and rec["days_V"] >= 30 and rec["y_V"] >= 5 and rec["y_lb"] > 0 and rec["b_V"] >= 1.0 and rec["b_lb"] > 0
              and sum(v > 0 for v in rec["years"].values()) >= 2 and rec["strata_y_V"] is not None
              and rec["strata_y_V"] > 0 and rec["strata_y_V"] >= 0.6 * rec["y_V"])
        rec["verdict"] = "CANDIDATE" if ok else "NOT_CONFIRMED"; out.append(rec)
    R["points"][nm]["per_key"] = out
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for nm, rec in R["points"].items():
    print(nm, json.dumps({k: v for k, v in rec.items() if k not in ("top_set", "per_key")}, default=str))
    for r in rec.get("per_key", []):
        print("   ", r["verdict"], r["label"], r.get("y_V"), r.get("y_lb"), r.get("b_V"), r.get("years"), r.get("strata_y_V"))
