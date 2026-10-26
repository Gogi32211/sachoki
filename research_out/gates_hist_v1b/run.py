"""GATES_HIST_V1b — evidence veto, MTF echo, post-report window on 2004-2021. See spec.json (stores from build_stores.py).
usage: backend/.venv/bin/python research_out/gates_hist_v1b/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd
from hbook import HBook

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
HDATA = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/hist_data"
GATES = ["G13_evidence_le1", "G14_no_mtf_echo", "G15_post_report", "G16_evidence_ge5"]
CLAIM = {"G16_evidence_ge5": +1}
FI = pd.concat([pd.read_parquet(f"{RO}/{v}/fires.parquet") for v in ("edge_hist_v1", "edge_hist_v2")]).drop_duplicates()
Bk = HBook(seed=20261112, first="2004-01-02", last="2021-09-30")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
FI["i"] = pos.reindex(pd.MultiIndex.from_arrays([FI.ticker, FI.d])).to_numpy(); FI = FI[FI.i.notna()].copy(); FI["i"] = FI.i.astype(np.int64)
FI = FI[Bk.ok[FI.i.to_numpy()]]; U = np.unique(FI.i.to_numpy()); A = np.full(Bk.n, np.nan)
A[U] = Bk.ret(U) - Bk.cm.reindex(pd.MultiIndex.from_arrays([Bk.D[U], Bk.band[U], Bk.aq(U)])).to_numpy()
FI["adj"] = A[FI.i.to_numpy()]; FI = FI[np.isfinite(FI.adj)].reset_index(drop=True); log("fires", len(FI))

# G13 / G16 evidence
EV = pd.read_parquet(f"{HDATA}/evidence.parquet", columns=["ticker", "date", "ev_n"]); EV["d"] = EV.date.astype(str).str[:10]
evn = pd.Series(EV.ev_n.to_numpy(), index=pd.MultiIndex.from_arrays([EV.ticker, EV.d]))
FI["ev_n"] = evn.reindex(pd.MultiIndex.from_arrays([FI.ticker, FI.d])).to_numpy()
FI["G13_evidence_le1"] = np.where(FI.ev_n.notna(), FI.ev_n <= 1, np.nan); FI["G16_evidence_ge5"] = np.where(FI.ev_n.notna(), FI.ev_n >= 5, np.nan)
# G14 MTF echo: REV on D or the ticker's previous daily bar, any of 4h/1h/15m
M = pd.read_parquet(f"{HDATA}/mtf_rev_signals.parquet"); R15 = pd.read_parquet(f"{HDATA}/rev_15m.parquet")
revset = set(); cov = set()
for df, cols in ((M, ("rev_4h", "rev_1h")), (R15, ("rev_15m",))):
    ds = df.date.astype(str).str[:10].to_numpy(); tk = df.ticker.to_numpy(); cov |= set(tk)
    for col in cols:
        m = df[col].fillna(False).astype(bool).to_numpy(); revset |= set(zip(tk[m], ds[m]))
prevd = pd.Series(Bk.D).groupby(Bk.tk).shift(1).to_numpy()
FI["prev"] = prevd[FI.i.to_numpy()]
echo = np.array([((t, d) in revset) or ((t, p) in revset) for t, d, p in zip(FI.ticker, FI.d, FI.prev)])
FI["G14_no_mtf_echo"] = np.where(FI.ticker.isin(cov), ~echo, np.nan)
# G15 post-report (10-Q / 10-K filing dates)
ED = json.load(open("/Volumes/QUANT_RESEARCH/source_data/hist_1d/earnings_dates_hist.json"))
EDn = {t: np.array(sorted(v), dtype="datetime64[D]") for t, v in ED.items()}
def dsr(t, d):
    a = EDn.get(t.split("~")[0])
    if a is None: return np.nan
    dd = np.datetime64(d); k = np.searchsorted(a, dd, side="right") - 1
    return float((dd - a[k]).astype(int)) if k >= 0 else np.nan
ds_ = np.array([dsr(t, d) if d >= "2010-02-01" else np.nan for t, d in zip(FI.ticker, FI.d)])
FI["G15_post_report"] = np.where(np.isfinite(ds_), (ds_ >= 1) & (ds_ <= 5), np.nan)
log("gate inputs ready", {g: float(np.nanmean(FI[g].astype(float))) for g in GATES})

rng = np.random.default_rng(20261112); LV = 100 * 0.05 / len(GATES)


def cells(df, gname):
    df = df[df[gname].notna()]; on = df[gname].astype(bool).to_numpy(); s = df.setup.to_numpy()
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


res = {}
for gname in GATES:
    c, d, sx, sn, ns = cells(FI, gname); days, di = np.unique(d, return_inverse=True); sg = CLAIM.get(gname, -1)
    est = stat_from(c, np.ones(len(c)), sx, sn, ns)
    bb = np.array([stat_from(c, np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days)).astype(float)[di], sx, sn, ns) for _ in range(2000)])
    yy = np.array([str(x)[:4] for x in d]); yrs = {}
    for y in sorted(set(yy)):
        v = stat_from(c, (yy == y).astype(float), sx, sn, ns)
        if v == v: yrs[y] = round(v, 2)
    ny = sum(sg * v > 0 for v in yrs.values())
    rec = {"diff": round(est, 3), "bound_corr": round(float(np.nanpercentile(bb, LV if sg > 0 else 100 - LV)), 3),
           "bound_95": round(float(np.nanpercentile(bb, 5 if sg > 0 else 95)), 3), "years": yrs, "years_claimed_sign": f"{ny}/{len(yrs)}",
           "share_on": round(float(np.nanmean(FI[gname].astype(float))), 4), "n_evaluated": int(FI[gname].notna().sum())}
    sup = sg * est >= 0.5 and sg * rec["bound_corr"] > 0 and ny >= 12 and len(yrs) >= 10
    rec["verdict"] = "SUPPORTED" if sup else ("WEAK" if (sg * est > 0 and sg * rec["bound_95"] > 0) else "NOT_SUPPORTED")
    res[gname] = rec; log(gname, {k: v for k, v in rec.items() if k != "years"})
json.dump({"seal": SEAL, "gates": res}, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
