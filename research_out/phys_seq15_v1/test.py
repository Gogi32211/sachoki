"""PHYS_SEQ15_V1 — the sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/phys_seq15_v1/test.py <seal16>"""
import hashlib
import json
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from numba import njit  # noqa: E402
from scipy.stats import spearmanr  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; SEED = SPEC["seed"]
N_M, N_V, TOP, NPLAC, ALPHA = 300, 100, 0.05, 2000, 0.05


@njit(cache=False)
def hit15(o, h, l, idx, ends_of):
    out = np.zeros(len(idx), np.int8)
    for k in range(len(idx)):
        i = idx[k]; end = min(i + 61, ends_of[i])
        if i + 1 >= end:
            continue
        e = o[i + 1]; dn = 0.85 * e; up = 1.15 * e
        for q in range(i + 1, end):
            if (q > i + 1 and o[q] <= dn) or l[q] <= dn:
                break
            if (q > i + 1 and o[q] >= up) or h[q] >= up:
                out[k] = 1; break
    return out


bk = Book21(first="2004-01-02", last="2021-09-30")
U0 = bk.ok & np.isfinite(bk.A2) & (bk.atrp <= 0.10)
el = np.flatnonzero(U0)
HIT = np.full(bk.n, np.nan); HIT[el] = hit15(bk.o, bk.h, bk.l, el.astype(np.int64), bk.ends_of)
cell = pd.MultiIndex.from_arrays([bk.D[el], bk.band[el], bk.aq(el)])
cm = pd.Series(HIT[el]).groupby(cell).transform("mean").to_numpy()
LIFT = np.full(bk.n, np.nan); LIFT[el] = (HIT[el] - cm) * 100
log("universe", len(el), "base HIT", round(float(np.nanmean(HIT)), 4))
W = {w: np.zeros(bk.n, bool) for w in ("MINE", "VERIFY")}
for w in W:
    W[w][el] = bk.in_window(el, *WIN[w])

F = pd.read_parquet(f"{RO}/phys_vol7_ladders_v1/features.parquet", columns=["ticker", "d", "r", "c", "h", "m", "e", "estar", "k", "s", "reg", "ad", "gap"])
r = bk.rows_of("series", F.ticker.to_numpy(), F.d.to_numpy()); F = F[r >= 0]; r = r[r >= 0]
ROWS = {}
def put(name, vals, nst):
    a = np.full(bk.n, -1, np.int16); a[r] = vals; ROWS[name] = (a, nst)
put("R", F.r.to_numpy(), 3); put("C", F.c.to_numpy(), 3); put("H", F.h.to_numpy(), 3); put("M", F.m.to_numpy(), 3)
put("E", np.where(F.e.to_numpy() >= 0, F.e.to_numpy() + 3 * F.estar.to_numpy().astype(int), -1), 6)
put("K", np.where(F.k.to_numpy() > -9, F.k.to_numpy() + 2, -1), 5); put("S", np.where(F.s.to_numpy() > -9, F.s.to_numpy() + 2, -1), 5)
put("REG", F.reg.to_numpy(), 2); put("AD", F.ad.to_numpy().astype(int), 2); put("GAP", F.gap.to_numpy(), 4)
del F
ser = bk.B.series.to_numpy(); same1 = np.r_[False, ser[1:] == ser[:-1]]
log("physics joined")


def seq_keys(a, nst, L):
    key = np.zeros(bk.n, np.int64); ok = a >= 0
    for j in range(L):                       # j = lag
        aj = np.r_[np.full(j, -1, np.int16), a[:bk.n - j]] if j else a
        if j:
            sj = np.ones(bk.n, bool)
            for q in range(j):
                sj &= np.r_[np.zeros(q, bool), same1[:bk.n - q]] if q else same1
            ok &= sj & (aj >= 0)
        key += np.where(aj >= 0, aj, 0).astype(np.int64) * nst ** j          # lag j → digit j from the right
    return np.where(ok, key, -1)


def fmt(key, nst, L):
    return "→".join(str((key // nst ** (L - 1 - j)) % nst) for j in range(L))   # oldest first (t-L+1 ... t)


FAM = {}; Q = []
for name, (a, nst) in ROWS.items():
    for L in (3, 5):
        key = seq_keys(a, nst, L); K = nst ** L; fam = f"{name}{L}"
        st = {}
        for w in W:
            m = W[w] & (key >= 0)
            st[w] = (np.bincount(key[m], minlength=K), np.bincount(key[m], LIFT[m], minlength=K), np.bincount(key[m], bk.A2[m], minlength=K))
        elig = np.flatnonzero((st["MINE"][0] >= N_M) & (st["VERIFY"][0] >= N_V))
        FAM[fam] = (key, nst, L)
        for q in elig:
            Q.append((fam, int(q), fmt(q, nst, L), int(st["MINE"][0][q]), st["MINE"][1][q] / st["MINE"][0][q], st["MINE"][2][q] / st["MINE"][0][q],
                      int(st["VERIFY"][0][q]), st["VERIFY"][1][q] / st["VERIFY"][0][q], st["VERIFY"][2][q] / st["VERIFY"][0][q]))
        log(fam, "eligible", len(elig), "of", K)
Q = pd.DataFrame(Q, columns=["fam", "key", "seq", "n_m", "lift_m", "a2_m", "n_v", "lift_v", "a2_v"])
res = {"spec": f"seal {SEAL}", "base_hit": {w: round(float(np.nanmean(HIT[W[w]])), 4) for w in W},
       "eligible": Q.fam.value_counts().to_dict(), "rank_ic": {}, "first_test": {}, "single_bar": {}}
rng = np.random.default_rng(SEED); sel = []; plac = np.zeros(NPLAC); pn = 0
for fam, g in Q.groupby("fam", sort=False):
    res["rank_ic"][fam] = round(float(spearmanr(g.lift_m, g.lift_v).correlation), 4) if len(g) > 2 else None
    m = max(1, int(round(TOP * len(g)))); part = g.nlargest(m, "lift_m"); sel += list(part.index)
    vals = g.lift_v.to_numpy(); draws = np.array([vals[rng.choice(len(vals), m, replace=False)].mean() for _ in range(NPLAC)])
    plac += draws * m; pn += m
    res["first_test"][fam] = {"pool": len(g), "m": m, "mine": round(float(part.lift_m.mean()), 2), "verify": round(float(part.lift_v.mean()), 2),
                              "placebo_p95": round(float(np.quantile(draws, 0.95)), 2), "pass": bool(part.lift_v.mean() > np.quantile(draws, 0.95))}
pm = plac / pn; stat = float(Q.loc[sel, "lift_v"].mean())
res["first_test"]["POOLED"] = {"m": pn, "mine": round(float(Q.loc[sel, "lift_m"].mean()), 3), "verify": round(stat, 3),
                               "placebo_p50": round(float(np.median(pm)), 3), "placebo_p95": round(float(np.quantile(pm, 0.95)), 3), "pass": bool(stat > np.quantile(pm, 0.95))}
log("first test", json.dumps(res["first_test"]["POOLED"]), "| per family", {f: (v["verify"], v["pass"]) for f, v in res["first_test"].items() if f != "POOLED"})
for name, (a, nst) in ROWS.items():
    res["single_bar"][name] = {w: {int(s): round(float(np.mean(LIFT[W[w] & (a == s)])), 2) for s in range(nst) if (W[w] & (a == s)).any()} for w in W}

rows_out = []
if res["first_test"]["POOLED"]["pass"]:
    a_k = ALPHA / len(sel)
    for _, q in Q.loc[sel].iterrows():
        key, nst, L = FAM[q.fam]
        ev = np.flatnonzero(W["VERIFY"] & (key == q.key)); x = LIFT[ev]; d = bk.D[ev]
        bd = day_bound(x, d, a_k, +1)
        ds = pd.Series(x).groupby(d).sum().sort_values()
        tks = len(np.unique(bk.tk[ev]))
        passed = q.lift_v >= 3 and bd > 0 and q.lift_m > 0 and q.a2_v > 0 and tks >= 100
        rows_out.append({"fam": q.fam, "seq": q.seq, "n_m": int(q.n_m), "lift_m": round(q.lift_m, 2), "a2_m": round(q.a2_m, 2),
                         "n_v": int(q.n_v), "lift_v": round(q.lift_v, 2), "a2_v": round(q.a2_v, 2), "a2_v_median": round(float(np.median(bk.A2[ev])), 2),
                         "hit_v": round(float(np.mean(HIT[ev])), 3), "bound": round(bd, 2), "days": int(len(ds)), "tickers": tks,
                         "share_best10_days": round(float(ds.tail(10).sum() / max(x.sum(), 1e-9)), 3),
                         "atr_pct_median": round(float(np.median(bk.atrp[ev]) * 100), 2),
                         "bands_lift": {b_: round(float(x[bk.band[ev] == i].mean()), 2) for i, b_ in enumerate(("$8-21", "$21-89", "$89+")) if (bk.band[ev] == i).any()},
                         "pass": bool(passed)})
passing = sorted([x for x in rows_out if x["pass"]], key=lambda x: -x["lift_v"])
res["verdict"] = ("CANDIDATES" if passing else "NO_SEQUENCE_PASSES") if res["first_test"]["POOLED"]["pass"] else "MINING_NULL"
res["passing"] = passing; res["checked"] = rows_out
res["top_selected"] = Q.loc[sel].sort_values("lift_m", ascending=False).head(40).round(2).to_dict("records")
log(res["verdict"], "passing", len(passing), "of", len(rows_out))
for p_ in passing[:25]:
    log(" ", p_["fam"], p_["seq"], "lift", p_["lift_m"], "→", p_["lift_v"], "hit", p_["hit_v"], "A2", p_["a2_v"], "med", p_["a2_v_median"], "tk", p_["tickers"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done")
