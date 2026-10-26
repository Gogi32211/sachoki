"""PHASE2_HIST_V1 part A — P2-1 median ordering, P2-3 pullback entry, P2-5 BUY vetoes on 2004-2021 (spec.json).
Part B (P2-2 ev_n within setup, P2-4 account) needs the phase-1b evidence store and runs from run_b.py.
usage: backend/.venv/bin/python research_out/phase2_hist_v1/run_a.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd
from numba import njit
from scipy.stats import spearmanr
import logging; logging.disable(logging.WARNING)
import edge_replay as er
from brain import registry
from hbook import HBook, S_

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
K = 5; LV = 100 * 0.05 / K
FI = pd.concat([pd.read_parquet(f"{RO}/{v}/fires.parquet") for v in ("edge_hist_v1", "edge_hist_v2")]).drop_duplicates()
Bk = HBook(seed=20261113, first="2004-01-02", last="2021-09-30")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
FI["i"] = pos.reindex(pd.MultiIndex.from_arrays([FI.ticker, FI.d])).to_numpy(); FI = FI[FI.i.notna()].copy(); FI["i"] = FI.i.astype(np.int64)
FI = FI[Bk.ok[FI.i.to_numpy()]]; U = np.unique(FI.i.to_numpy()); R = np.full(Bk.n, np.nan); A = np.full(Bk.n, np.nan)
R[U] = Bk.ret(U); A[U] = R[U] - Bk.cm.reindex(pd.MultiIndex.from_arrays([Bk.D[U], Bk.band[U], Bk.aq(U)])).to_numpy()
FI["ret"] = R[FI.i.to_numpy()]; FI["adj"] = A[FI.i.to_numpy()]; FI = FI[np.isfinite(FI.adj)].reset_index(drop=True)
FI["y"] = FI.d.str[:4]; log("fires", len(FI), "unique ticker-days", len(U))
rng = np.random.default_rng(20261113); OUT = {"seal": SEAL}


def boot_mean(x, d, nb=2000):
    days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix).astype(float)
    bb = np.array([(lambda c: (c * s).sum() / (c * w).sum())(np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days)))
                   for _ in range(nb)])
    return float(np.percentile(bb, LV)), float(np.percentile(bb, 5))


# ═════ P2-1 median ordering ═════
lab = {col: nm for nm, col in er.SETUPS}; per = FI.groupby("setup").adj.agg(["mean", "size"])
rows, seen = [], set()
for e in registry.live_edges(direction="long"):
    col = e.get("col"); med = (e.get("stats") or {}).get("median")
    if not col or col in seen or col not in lab or med is None: continue
    nm = lab[col]
    if nm in per.index and per.loc[nm, "size"] >= 100:
        seen.add(col); rows.append({"id": e["id"], "setup": nm, "tier": e.get("tier"), "reg_median": float(med),
                                    "hist_mean_adj": round(float(per.loc[nm, "mean"]), 3), "hist_n": int(per.loc[nm, "size"])})
T1 = pd.DataFrame(rows); rho = float(spearmanr(T1.reg_median, T1.hist_mean_adj).statistic)
perm = np.array([spearmanr(rng.permutation(T1.reg_median.to_numpy()), T1.hist_mean_adj).statistic for _ in range(10000)])
p = float((perm >= rho).mean())
# tier ordering descriptive: core vs watch on hist
tier_mean = T1.groupby("tier").hist_mean_adj.agg(["mean", "size"]).round(3).to_dict("index")
OUT["P2_1"] = {"n_setups": len(T1), "rho": round(rho, 3), "perm_p_one_sided": round(p, 4),
               "verdict": "PASS" if (rho >= 0.30 and p < 0.05 / K) else "FAIL", "tier_hist_mean": tier_mean,
               "table": T1.sort_values("reg_median", ascending=False).to_dict("records")}
log("P2_1", {k: v for k, v in OUT["P2_1"].items() if k != "table"})


# ═════ P2-3 pullback entry ═════
@njit(cache=False)
def pullback(o, h, l, c, atrp, idx, ends_of, S):
    out = np.full(len(idx), np.nan); fq = np.full(len(idx), -1)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]; q0 = -1
        for q in range(b + 1, min(b + 6, jend)):
            if l[q] <= l[b] and c[q] > o[q]: q0 = q; break
        if q0 < 0: continue
        fq[k] = q0 - b; e = c[q0] * (1 + S); tr = min(max(atrp[b] * 12.0, 0.15), 0.60)
        pk = e; hd = e * 0.85; end = min(q0 + 61, jend); r = np.nan
        for q in range(q0 + 1, end):
            if o[q] <= hd: r = o[q] / e - 1 - S; break
            if l[q] <= hd: r = -0.15 - S; break
            pk = max(pk, h[q]); ts = pk * (1 - tr)
            if o[q] <= ts: r = o[q] / e - 1 - S; break
            if l[q] <= ts: r = ts / e - 1 - S; break
        if r != r: r = c[end - 1] / e - 1 - S
        out[k] = r
    return out, fq


PB = np.full(Bk.n, np.nan); FQ = np.full(Bk.n, -1)
pr, fq = pullback(Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp, U.astype(np.int64), Bk.ends_of, S_); PB[U] = pr * 100; FQ[U] = fq
FI["pb"] = PB[FI.i.to_numpy()]; FI["fill_bar"] = FQ[FI.i.to_numpy()]; fl = FI[np.isfinite(FI.pb)]
dlt = (fl.pb - fl.ret).to_numpy(); est = float(dlt.mean()); bc, b95 = boot_mean(dlt, fl.d.to_numpy())
yrs = fl.assign(x=dlt).groupby("y").x.mean().round(2).to_dict(); ny = sum(v > 0 for v in yrs.values())
per_setup = (fl.assign(x=dlt).groupby("setup").agg(n=("x", "size"), delta=("x", "mean"))
             .join(FI.groupby("setup").pb.apply(lambda s: s.notna().mean()).rename("fill_rate")).round(3))
per_setup = per_setup[per_setup.n >= 200].sort_values("delta")
OUT["P2_3"] = {"delta_per_filled": round(est, 3), "bound_corr": round(bc, 3), "bound_95": round(b95, 3),
               "years": yrs, "years_pos": f"{ny}/{len(yrs)}", "fill_rate": round(float(FI.pb.notna().mean()), 4),
               "ret_nextopen_filled": round(float(fl.ret.mean()), 3), "ret_pullback_filled": round(float(fl.pb.mean()), 3),
               "ret_nextopen_unfilled": round(float(FI.ret[FI.pb.isna()].mean()), 3),
               "ret_nextopen_all": round(float(FI.ret.mean()), 3),
               "per_fire_policy_pullback": round(float(np.nan_to_num(FI.pb.to_numpy()).mean()), 3),
               "fill_bar_dist": FI.fill_bar[FI.fill_bar > 0].value_counts(normalize=True).sort_index().round(3).to_dict(),
               "unique_ticker_day": {"n": int(np.isfinite(PB[U]).sum()), "delta": round(float(np.nanmean(PB[U] - R[U])), 3)},
               "verdict": "PASS" if (est >= 0.5 and bc > 0 and ny >= 12) else "FAIL",
               "per_setup": per_setup.reset_index().to_dict("records")}
log("P2_3", {k: v for k, v in OUT["P2_3"].items() if k not in ("per_setup", "years")})


# ═════ P2-5 BUY vetoes (within setup on − off; GATES_HIST_V1 rules) ═════
rsi = Bk.rsi[FI.i.to_numpy()]
FI["EXTENDED"] = np.where(np.isfinite(rsi), rsi >= 60, np.nan); FI["KNIFE"] = np.where(np.isfinite(rsi), rsi < 28, np.nan)


def cells(df, g):
    df = df[df[g].notna()]; on = df[g].astype(bool).to_numpy(); s = df.setup.to_numpy()
    cnt = pd.DataFrame({"s": s, "on": on}).groupby(["s", "on"]).size().unstack(fill_value=0)
    keep = set(cnt.index[(cnt.get(True, 0) >= 20) & (cnt.get(False, 0) >= 20)])
    m = np.isin(s, list(keep)); sub = pd.DataFrame({"s": s[m], "on": on[m], "d": df.d.to_numpy()[m], "x": df.adj.to_numpy()[m]})
    agg = sub.groupby(["s", "on", "d"]).x.agg(["sum", "size"]).reset_index()
    sc, si = np.unique(agg.s.to_numpy(), return_inverse=True)
    return si * 2 + agg.on.to_numpy().astype(int), agg.d.to_numpy(), agg["sum"].to_numpy(float), agg["size"].to_numpy(float), len(sc)


def stat_from(c, dw, sx, sn, ns):
    S = np.bincount(c, dw * sx, 2 * ns); N = np.bincount(c, dw * sn, 2 * ns)
    with np.errstate(invalid="ignore", divide="ignore"):
        m = (S / N).reshape(-1, 2); n_on = N.reshape(-1, 2)[:, 1]
    ok = np.isfinite(m).all(1) & (n_on > 0)
    return float((n_on[ok] * (m[ok, 1] - m[ok, 0])).sum() / n_on[ok].sum()) if ok.any() else np.nan


for g in ("EXTENDED", "KNIFE"):
    c, d, sx, sn, ns = cells(FI, g); days, di = np.unique(d, return_inverse=True)
    est = stat_from(c, np.ones(len(c)), sx, sn, ns)
    bb = np.array([stat_from(c, np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days)).astype(float)[di], sx, sn, ns)
                   for _ in range(2000)])
    yy = np.array([str(x)[:4] for x in d]); yrs = {}
    for y in sorted(set(yy)):
        v = stat_from(c, (yy == y).astype(float), sx, sn, ns)
        if v == v: yrs[y] = round(v, 2)
    ny = sum(v < 0 for v in yrs.values())
    rec = {"diff": round(est, 3), "bound_corr": round(float(np.nanpercentile(bb, 100 - LV)), 3),
           "bound_95": round(float(np.nanpercentile(bb, 95)), 3), "years": yrs, "years_claimed_sign": f"{ny}/{len(yrs)}",
           "share_on": round(float(np.nanmean(FI[g].astype(float))), 4), "n_setups": ns}
    sup = -est >= 0.5 and rec["bound_corr"] < 0 and ny >= 12 and len(yrs) >= 10
    rec["verdict"] = "SUPPORTED" if sup else ("WEAK" if (est < 0 and rec["bound_95"] < 0) else "NOT_SUPPORTED")
    OUT[f"P2_5_{g}"] = rec; log(g, {k: v for k, v in rec.items() if k != "years"})

json.dump(OUT, open(f"{H}/RESULT_A.json", "w"), indent=1, default=str)
FI[["setup", "ticker", "d", "ret", "adj", "pb", "fill_bar"]].to_parquet(f"{H}/fires_a.parquet", index=False)
log("done")
