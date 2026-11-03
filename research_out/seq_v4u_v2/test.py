"""SEQ_V4U_V2 — the sealed test (spec.json / SPEC.md). V1's test with the corrected measurement: ATR% <= 10 % and no ended
series (sequences and controls), A2 clipped at the window's p1 / p99, control = last key in the same ATR decile, per-sequence
median + own-mean conditions. usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/seq_v4u_v2/test.py <seal16>"""
import collections
import hashlib
import json
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import scipy.sparse as sp  # noqa: E402
from scipy.stats import spearmanr  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; SEED = SPEC["seed"]
N_M, N_V, NPLAC, ALPHA, ATR_CAP, NDEC = 300, 100, 2000, 0.05, 0.10, 10

# ── keys → sparse bar × key matrix (as V1) ──
S = pd.read_parquet(f"{ROOT}/data/v4_signals.parquet", columns=["ticker", "date", "v4_keys"]).sort_values(["ticker", "date"]).reset_index(drop=True)
TW = json.load(open(f"{ROOT}/frontend/src/lib/v4UniqueMap.json"))["twin"]
toks = [sorted({TW.get(k, k) for k in (s or "").split()}) for s in S.v4_keys.to_numpy()]
cnt = collections.Counter(k for t in toks for k in t)
KEYS = sorted(k for k, v in cnt.items() if v / len(S) <= 0.20)
KI = {k: i for i, k in enumerate(KEYS)}; K = len(KEYS)
ind = [[KI[k] for k in t if k in KI] for t in toks]
indptr = np.r_[0, np.cumsum([len(x) for x in ind])]
X = sp.csr_matrix((np.ones(indptr[-1], np.float64), np.fromiter((j for x in ind for j in x), np.int64, indptr[-1]), indptr), shape=(len(S), K))
del toks, ind
log("bars", len(S), "event keys", K, "nnz", X.nnz)
tk = S.ticker.to_numpy(); dt = pd.to_datetime(S.date).to_numpy()
same = np.r_[False, (tk[1:] == tk[:-1]) & ((dt[1:] - dt[:-1]) <= np.timedelta64(7, "D"))]
prev = np.where(same, np.arange(len(S)) - 1, -1)
prev2 = np.where(prev >= 0, prev[np.maximum(prev, 0)], -1); prev2[prev < 0] = -1

# ── outcome + corrected universe ──
bk = Book21(first="2021-07-01", last="2026-10-28")
r = bk.rows_of("sym", tk, S.date.to_numpy())
okr = r >= 0
el = np.zeros(len(S), bool); el[okr] = bk.ok[r[okr]] & np.isfinite(bk.A2[r[okr]])
ATRP = np.full(len(S), np.nan); ATRP[okr] = bk.atrp[r[okr]]
ENDED = np.zeros(len(S), bool); ENDED[el] = (r[el] + 61) >= bk.ends_of[r[el]]
CAPOK = el & (ATRP <= ATR_CAP)
UNI = CAPOK & ~ENDED
A2raw = np.full(len(S), np.nan); A2raw[el] = bk.A2[r[el]]
W, Wraw = {}, {}
for w in ("MINE", "VERIFY"):
    Wraw[w] = np.zeros(len(S), bool); Wraw[w][el] = bk.in_window(r[el], *WIN[w])
    W[w] = Wraw[w] & UNI
removed = {w: {"eligible_v1": int(Wraw[w].sum()), "atr_cap_removed": int((Wraw[w] & ~CAPOK).sum()),
               "ended_removed": int((Wraw[w] & CAPOK & ENDED).sum()), "kept": int(W[w].sum())} for w in W}
A2w = np.full(len(S), np.nan); DEC = np.full(len(S), -1); CLIP, CUTS = {}, {}
for w, m in W.items():
    lo, hi = np.quantile(A2raw[m], [0.01, 0.99]); CLIP[w] = (round(float(lo), 2), round(float(hi), 2))
    A2w[m] = np.clip(A2raw[m], lo, hi)
    CUTS[w] = np.quantile(ATRP[m], np.arange(1, NDEC) / NDEC); DEC[m] = np.searchsorted(CUTS[w], ATRP[m], side="right")
DAY = np.full(len(S), "", object); DAY[el] = bk.D[r[el]]
BAND = np.full(len(S), -1); BAND[el] = bk.band[r[el]]
log("universe", removed, "clip", CLIP)

# ── ATR-decile-matched last-key control ──
CM = {}
for w in W:
    E = np.flatnonzero(W[w]); Xe = X[E]
    nk = np.asarray(Xe.sum(0)).ravel(); sk = np.asarray(Xe.T @ A2w[E]).ravel()
    kmean = np.divide(sk, nk, out=np.full(K, np.nan), where=nk > 0)
    cm = np.empty((K, NDEC))
    for d in range(NDEC):
        Ed = E[DEC[E] == d]; Xd = X[Ed]
        n_ = np.asarray(Xd.sum(0)).ravel(); s_ = np.asarray(Xd.T @ A2w[Ed]).ravel()
        cm[:, d] = np.where(n_ > 0, s_ / np.maximum(n_, 1), kmean)
    CM[w] = cm


def ctrl_mat(Xt, rows, w):
    """Xt (events × keys, csr) with each entry replaced by CM[w][key, ATR decile of that event]."""
    Xc = Xt.copy(); rd = np.repeat(DEC[rows], np.diff(Xt.indptr))
    Xc.data = CM[w][Xt.indices, rd]
    return Xc


def agg2(w):
    T = np.flatnonzero(W[w] & (prev >= 0)); a = A2w[T]
    Xp, Xt = X[prev[T]], X[T]
    return (Xp.T @ Xt).toarray(), (Xp.T @ (sp.diags(a) @ Xt - ctrl_mat(Xt, T, w))).toarray()


seq = []
n2, s2 = {}, {}
for w in W:
    n2[w], s2[w] = agg2(w)
ia, ib = np.nonzero((n2["MINE"] >= N_M) & (n2["VERIFY"] >= N_V))
for a, b in zip(ia, ib):
    seq.append(("S2", (a, b), n2["MINE"][a, b], s2["MINE"][a, b] / n2["MINE"][a, b], n2["VERIFY"][a, b], s2["VERIFY"][a, b] / n2["VERIFY"][a, b]))
log("S2 eligible", len(seq))
T3 = {w: np.flatnonzero(W[w] & (prev2 >= 0)) for w in W}
Xmid = {w: X[prev[T3[w]]].tocsc() for w in W}
n3c = 0
for b in range(K):
    res = {}
    for w in W:
        rows = T3[w][Xmid[w][:, b].nonzero()[0]]
        if len(rows) < (N_M if w == "MINE" else N_V):
            res = None; break
        Xa, Xc, a = X[prev2[rows]], X[rows], A2w[rows]
        res[w] = ((Xa.T @ Xc).toarray(), (Xa.T @ (sp.diags(a) @ Xc - ctrl_mat(Xc, rows, w))).toarray())
    if res is None:
        continue
    ia, ic = np.nonzero((res["MINE"][0] >= N_M) & (res["VERIFY"][0] >= N_V))
    for a_, c_ in zip(ia, ic):
        nm, sm = res["MINE"][0][a_, c_], res["MINE"][1][a_, c_]; nv, sv = res["VERIFY"][0][a_, c_], res["VERIFY"][1][a_, c_]
        seq.append(("S3", (a_, b, c_), nm, sm / nm, nv, sv / nv)); n3c += 1
    if b % 50 == 0:
        log("S3 middle key", b, "/", K, "eligible so far", n3c)
log("S3 eligible", n3c)
Q = pd.DataFrame(seq, columns=["fam", "keys", "n_m", "d_m", "n_v", "d_v"])
Q = Q[np.isfinite(Q.d_m) & np.isfinite(Q.d_v)].reset_index(drop=True)
Q["name"] = Q["keys"].map(lambda ks: " → ".join(KEYS[k] for k in ks))

# ── first test (as V1) ──
rng = np.random.default_rng(SEED)
res = {"spec": f"seal {SEAL}", "sizes": {"bars": int(len(S)), "event_keys": K, "eligible": Q.fam.value_counts().to_dict(), "universe": removed, "clip": CLIP},
       "first_test": {}, "rank_ic": {}, "selected": {}}
sel_idx = {"UP": [], "DN": []}; plac = {"UP": np.zeros(NPLAC), "DN": np.zeros(NPLAC)}; plac_n = {"UP": 0, "DN": 0}
for fam, g in Q.groupby("fam"):
    rho = spearmanr(g.d_m, g.d_v).correlation
    res["rank_ic"][fam] = round(float(rho), 4)
    m = max(1, int(round(0.01 * len(g))))
    for side, part in (("UP", g.nlargest(m, "d_m")), ("DN", g.nsmallest(m, "d_m"))):
        vals = g.d_v.to_numpy(); draws = np.array([vals[rng.choice(len(vals), m, replace=False)].mean() for _ in range(NPLAC)])
        stat = float(part.d_v.mean())
        ok = stat > np.quantile(draws, 0.95) if side == "UP" else stat < np.quantile(draws, 0.05)
        res["first_test"][f"{fam}_{side}"] = {"m": m, "mine_mean": round(float(part.d_m.mean()), 3), "verify_mean": round(stat, 3),
                                             "placebo_p5": round(float(np.quantile(draws, 0.05)), 3), "placebo_p95": round(float(np.quantile(draws, 0.95)), 3),
                                             "pass": bool(ok)}
        sel_idx[side] += list(part.index); plac[side] += draws * m; plac_n[side] += m
        log(fam, side, res["first_test"][f"{fam}_{side}"], "rank IC", round(float(rho), 4))
for side in ("UP", "DN"):
    pm = plac[side] / plac_n[side]; stat = float(Q.loc[sel_idx[side], "d_v"].mean())
    ok = stat > np.quantile(pm, 0.95) if side == "UP" else stat < np.quantile(pm, 0.05)
    res["first_test"][f"pooled_{side}"] = {"m": plac_n[side], "verify_mean": round(stat, 3), "placebo_p5": round(float(np.quantile(pm, 0.05)), 3),
                                           "placebo_p95": round(float(np.quantile(pm, 0.95)), 3), "pass": bool(ok)}
    log("pooled", side, res["first_test"][f"pooled_{side}"])
os.makedirs(f"{H}/data", exist_ok=True)
Q.assign(keys=Q["keys"].map(list)).to_parquet(f"{H}/data/sequences.parquet", index=False)
log("sequences written")

# ── per-sequence bar ──
RV2 = np.flatnonzero(W["VERIFY"] & (prev >= 0)); RV3 = np.flatnonzero(W["VERIFY"] & (prev2 >= 0))
_col = lambda M: [M.indices[M.indptr[j]:M.indptr[j + 1]] for j in range(K)]
C2t, C2p = _col(X[RV2].tocsc()), _col(X[prev[RV2]].tocsc())
C3t, C3p, C3pp = _col(X[RV3].tocsc()), _col(X[prev[RV3]].tocsc()), _col(X[prev2[RV3]].tocsc())
log("per-sequence index built")


def events(keys):
    if len(keys) == 2:
        return RV2[np.intersect1d(C2p[keys[0]], C2t[keys[1]], assume_unique=True)]
    return RV3[np.intersect1d(np.intersect1d(C3pp[keys[0]], C3p[keys[1]], assume_unique=True), C3t[keys[2]], assume_unique=True)]


def day_bound(x, d, alpha, side):
    days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); c = np.bincount(ix).astype(float)
    I = np.random.default_rng(SEED).integers(0, len(days), (2000, len(days)))
    bb = s[I].sum(1) / c[I].sum(1)
    return float(np.quantile(bb, alpha if side > 0 else 1 - alpha))


def seq_row(q, sgn, a_k):
    ev = events(q["keys"]); x = A2w[ev] - CM["VERIFY"][q["keys"][-1], DEC[ev]]
    bd = day_bound(x, DAY[ev], a_k, sgn); med = float(np.median(x)); own = float(A2w[ev].mean())
    passed = (sgn * q.d_v >= 0.5) and (sgn * bd > 0) and (np.sign(q.d_m) == sgn) and (sgn * med > 0) and (sgn * own > 0)
    bands = {b_: round(float(x[BAND[ev] == i].mean()), 2) for i, b_ in enumerate(("$8-21", "$21-89", "$89+")) if (BAND[ev] == i).any()}
    return {"seq": q["name"], "fam": q.fam, "n_m": int(q.n_m), "d_m": round(q.d_m, 2), "n_v": int(q.n_v), "d_v": round(q.d_v, 2),
            "bound": round(bd, 2), "median_v": round(med, 2), "own_mean_v": round(own, 2), "own_median_v": round(float(np.median(A2w[ev])), 2),
            "atr_pct_median": round(float(np.median(ATRP[ev]) * 100), 2), "days": int(len(np.unique(DAY[ev]))),
            "tickers": int(len(np.unique(tk[ev]))), "bands_v": bands, "pass": bool(passed)}


for side, sgn in (("UP", +1), ("DN", -1)):
    rows_out = []
    if res["first_test"][f"pooled_{side}"]["pass"]:
        cand = Q.loc[sel_idx[side]]
        a_k = ALPHA / (2 * len(cand))
        for jj, (_, q) in enumerate(cand.iterrows()):
            if jj % 5000 == 0:
                log(side, "per-sequence", jj, "/", len(cand))
            rows_out.append(seq_row(q, sgn, a_k))
    passing = sorted([r_ for r_ in rows_out if r_["pass"]], key=lambda r_: -sgn * r_["d_v"])
    res["selected"][side] = {"verdict": ("FORWARD_CANDIDATE" if passing else "NO_SEQUENCE_PASSES")
                             if res["first_test"][f"pooled_{side}"]["pass"] else "MINING_NULL",
                             "n_passing": len(passing), "passing_top100": passing[:100], "n_checked": len(rows_out),
                             "fail_reasons": {"d_v": sum(not (sgn * r_["d_v"] >= 0.5) for r_ in rows_out), "bound": sum(not (sgn * r_["bound"] > 0) for r_ in rows_out),
                                              "median": sum(not (sgn * r_["median_v"] > 0) for r_ in rows_out), "own_mean": sum(not (sgn * r_["own_mean_v"] > 0) for r_ in rows_out)}}
    if passing:
        P = pd.DataFrame(passing)
        res["selected"][side]["passing_summary"] = {"atr_pct_median_of_medians": round(float(P.atr_pct_median.median()), 2),
                                                    "d_v_median": round(float(P.d_v.median()), 2), "median_v_median": round(float(P.median_v.median()), 2),
                                                    "keys": collections.Counter(k for s_ in P.seq for k in s_.split(" → ")).most_common(15)}
    log(side, res["selected"][side]["verdict"], "passing", len(passing))
# descriptive: the selected sets + V1's passing sequences under V2
for side in ("UP", "DN"):
    part = Q.loc[sel_idx[side]].sort_values("d_m", ascending=(side == "DN"))
    res[f"top_{side}"] = part.head(40)[["fam", "name", "n_m", "d_m", "n_v", "d_v"]].round(2).to_dict("records")
    res[f"keys_{side}"] = collections.Counter(KEYS[k] for ks in part["keys"] for k in ks).most_common(15)
try:
    V1 = json.load(open(f"{RO}/seq_v4u_v1/RESULT.json"))
    byname = Q.set_index("name")
    v1cmp = {}
    for side in ("UP", "DN"):
        names = [r_["seq"] for r_ in V1["selected"][side]["passing"]]
        inq = [n_ for n_ in names if n_ in byname.index]
        sub = byname.loc[inq]
        v1cmp[side] = {"v1_passing": len(names), "still_eligible": len(inq),
                       "v2_d_v_mean": round(float(sub.d_v.mean()), 3) if len(sub) else None,
                       "v2_d_m_mean": round(float(sub.d_m.mean()), 3) if len(sub) else None}
    res["v1_passing_under_v2"] = v1cmp
    log("V1 passers under V2", v1cmp)
except Exception as e:  # descriptive only
    res["v1_passing_under_v2"] = f"unavailable: {e}"
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done")
