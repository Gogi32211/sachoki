"""RESET_ZONE_V1 — MTF v14 daily RESET as an entry zone vs the same-day uptrend context (spec.json).
usage: backend/.venv/bin/python research_out/reset_zone_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1")); sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from numba import njit
import logging; logging.disable(logging.WARNING)
from hbook import HBook
from common import Book
from studio.db import UNIVERSE_PRIORITY_SQL as U
K = 3; LV = 100 * 0.05 / K; rng = np.random.default_rng(20261123)
Q = "SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c FROM bars"


@njit(cache=False)
def zone(o, l, c, starts, ends):
    n = len(c); R = np.zeros((n, 4), np.bool_)          # context, Z1, Z2, Z3
    for s, e in zip(starts, ends):
        e9 = c[s]; e20 = c[s]; e50 = c[s]; e200 = c[s]; prev = False; p20 = np.nan; pc = np.nan
        E20 = np.zeros(e - s)
        for i in range(s, e):
            if i > s:
                e9 += 2 / 10 * (c[i] - e9); e20 += 2 / 21 * (c[i] - e20); e50 += 2 / 51 * (c[i] - e50); e200 += 2 / 201 * (c[i] - e200)
            E20[i - s] = e20
            if i - s < 200:
                prev = False; continue
            if not (c[i] > 0 and e50 > 0):
                prev = False; continue
            ctx = e50 > e200 and c[i] > e200
            cl = (max(e9, e20, e50) - min(e9, e20, e50)) / c[i] * 100; d50 = abs(c[i] - e50) / e50 * 100
            raw = ctx and (c[i] < e20 or d50 <= 6.0 or cl <= 6.0); ev = raw and not prev; prev = raw
            R[i, 0] = ctx
            if ev:
                R[i, 1] = True
                for q in range(i + 1, min(i + 6, e)):
                    if l[q] <= l[i] and c[q] > o[q]:
                        R[q, 2] = True; break
    return R


@njit(cache=False)
def z3(c, starts, ends, z1):
    n = len(c); R = np.zeros(n, np.bool_)
    for s, e in zip(starts, ends):
        e20 = c[s]; E = np.zeros(e - s)
        for i in range(s, e):
            if i > s: e20 += 2 / 21 * (c[i] - e20)
            E[i - s] = e20
        for i in range(s, e):
            if z1[i]:
                for q in range(i + 1, min(i + 11, e)):
                    if c[q] > E[q - s] and c[q - 1] <= E[q - 1 - s]:
                        R[q] = True; break
    return R


def frame(X):
    tk = X.ticker.to_numpy(); st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); en = np.r_[st[1:], len(X)].astype(np.int64)
    o, l, c = (X[k].to_numpy(float) for k in ("o", "l", "c"))
    Z = zone(o, l, c, st, en); Z3 = z3(c, st, en, Z[:, 1])
    return Z[:, 0], Z[:, 1], Z[:, 2], Z3


def evaluate(x, d, ctx, evs, band, full=True):
    ok = np.isfinite(x); cm = pd.Series(x[ctx & ok]).groupby(d[ctx & ok]).mean()
    rel = x - cm.reindex(d).to_numpy(); out = {"context_raw_mean": round(float(x[ctx & ok].mean()), 3)}
    y = d.astype("U4"); half = np.where(d <= "2012-12-31", "A", "B")
    for nm, m in evs.items():
        m = m & ok & np.isfinite(rel); r = rel[m]; dd = d[m]
        rec = {"n": int(m.sum()), "raw_mean": round(float(x[m].mean()), 3), "vs_context": round(float(r.mean()), 3)}
        if full:
            days, ix = np.unique(dd, return_inverse=True); s_ = np.bincount(ix, r); w = np.bincount(ix)
            I = rng.integers(0, len(days), (5000, len(days))); rec["bound"] = round(float(np.percentile(s_[I].sum(1) / w[I].sum(1), LV)), 3)
            yy = pd.Series(r).groupby(y[m]).mean(); rec["years"] = yy.round(2).to_dict(); rec["years_pos"] = f"{int((yy > 0).sum())}/{len(yy)}"
            rec["A"] = round(float(r[half[m] == "A"].mean()), 3); rec["B"] = round(float(r[half[m] == "B"].mean()), 3)
            rec["verdict"] = "PASS" if (rec["vs_context"] >= 0.5 and rec["bound"] > 0 and int((yy > 0).sum()) >= 12 and rec["A"] > 0 and rec["B"] > 0) else "FAIL"
        rec["bands"] = {lab: round(float(r[band[m] == b].mean()), 3) for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+")) if (band[m] == b).sum() >= 30}
        out[nm] = rec; print(f"  {nm:18s}", {k: v for k, v in rec.items() if k != "years"})
    return out


X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute(
    f"{Q} WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date").fetchdf()
ctx, z1, z2, z3_ = frame(X)
Bk = HBook(seed=20261123, first="2004-01-02", last="2021-09-30"); el = np.flatnonzero(Bk.ok); A = np.full(Bk.n, np.nan); A[el] = Bk.adj(el)
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D])); hi = pos.reindex(pd.MultiIndex.from_arrays([X.ticker, X.d])).to_numpy()
ok = np.isfinite(hi); ii = np.where(ok, hi, 0).astype(np.int64); x = np.where(ok, A[ii], np.nan); band = np.where(ok, Bk.band[ii], -1)
print("=== HIST 2004-2021"); R = {"seal": SEAL, "fill_rate": {"Z2": round(float(z2.sum() / z1.sum()), 3), "Z3": round(float(z3_.sum() / z1.sum()), 3)}}
R["hist"] = evaluate(x, X.d.to_numpy(), ctx, {"Z1_reset_bar": z1, "Z2_dip_reclaim": z2, "Z3_ema20_reclaim": z3_}, band)
R["tests"] = {k: R["hist"][k]["verdict"] for k in ("Z1_reset_bar", "Z2_dip_reclaim", "Z3_ema20_reclaim")}; print("tests", R["tests"], "fill", R["fill_rate"])
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); del Bk, A, X
P = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute(
    f"{Q} WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date").fetchdf()
pc, p1, p2, p3 = frame(P); BkP = Book(seed=20261123)
iP = BkP.index_of(P.ticker, P.d); okP = np.isfinite(iP); jj = np.where(okP, iP, 0).astype(np.int64)
elP = np.flatnonzero(BkP.ok); AP = np.full(BkP.n, np.nan); AP[elP] = BkP.adj(elP); xp = np.where(okP, AP[jj], np.nan); bp = np.where(okP, BkP.band[jj], -1)
dP = P.d.to_numpy(); xp[(dP < "2021-10-04") | (dP > "2026-07-20")] = np.nan
print("=== HOLDOUT 2021-26 (survivorship-biased)")
R["holdout"] = evaluate(xp, dP, pc, {"Z1_reset_bar": p1, "Z2_dip_reclaim": p2, "Z3_ema20_reclaim": p3}, bp, full=False)
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
