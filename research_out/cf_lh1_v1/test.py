"""CF_LH1_V1 — sealed test. usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/cf_lh1_v1/test.py <seal16> > research_out/cf_lh1_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v3
from stats2 import fmb, power
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; BAR = 0.19
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (np.asarray(x, float) for x in (bk.o, bk.h, bk.l, bk.c))
idx = np.arange(n); ent = o[np.minimum(idx + 1, n - 1)]
def fwd(k):
    j = idx + k; g = j < bk.ends_of; r = np.full(n, np.nan); r[g] = (c[j[g]] / ent[g] - 1) * 100; r[~bk.ok] = np.nan; return r
HZ = {"h5": fwd(5), "h10": fwd(10), "h20": fwd(20), "Book60": np.where(bk.ok, bk.R2, np.nan)}
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
import studio.paths as P
SP = set(duckdb.connect(P.ANALYTICS_DB, read_only=True).execute("select distinct ticker from bars where universe='sp500' and date >= '2026-11-01'").fetchdf().ticker)
inSP = pd.Series(Bf.sym.to_numpy()).isin(SP).to_numpy()
ELIG = {"TEST": bk.ok & ~L500 & ~inSP, "LIQ": bk.ok & L500}
def day_mean(x, m):
    s = pd.Series(x[m]).groupby(D[m]).mean(); return s.reindex(D).to_numpy()
M = {u: {hz: v - day_mean(v, ELIG[u] & np.isfinite(v)) for hz, v in HZ.items()} for u in ELIG}
log("TEST-eligible h20 bars", int((ELIG["TEST"] & np.isfinite(HZ["h20"])).sum()), "| S&P symbols", len(SP))
# ── events ──
X = pd.read_parquet(f"{H}/data/lh1_events.parquet")
r = X.row.to_numpy(np.int64)
assert (tk[r] == X.tk.to_numpy()).all() and (D[r] == X.d_conf.to_numpy()).all(), "event rows do not align with Book21"
st = np.r_[np.nan, np.abs(np.diff(np.log(np.where(c > 0, c, np.nan))))]; st[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
cb = np.r_[0, np.cumsum(np.nan_to_num(st, nan=0) > 0.35)]
SEAM = (cb[np.minimum(r + 22, n)] - cb[np.maximum(r - 20, 0)]) > 0
CFI = X.cf_in.to_numpy(bool); OEI = X.oedge_in.to_numpy(bool)
UNI = {"TEST": X.TEST.to_numpy(bool), "LIQ": X.L500.to_numpy(bool) & X.ok.to_numpy(bool)}
WM = {w: bk.in_window(r, *WIN[w]) for w in WIN}; HIST = WM["MINE"] | WM["VERIFY"]
# cells (cuts from TEST LH1 in MINE, no outcome)
mc = UNI["TEST"] & WM["MINE"]
dc = np.nanpercentile(X.dist.to_numpy()[mc], [33.33, 66.67]); sc = np.nanpercentile(X["size"].to_numpy()[mc], [33.33, 66.67])
rc = np.unique(np.r_[np.nanpercentile(X.refd.to_numpy()[mc], np.arange(5, 100, 5)), [6, 7, 8, 9, 10, 12, 15, 20, 30]]); nr = len(rc) + 1
q = np.clip(X.s1.to_numpy(), 0, 1)
CELL = ((q * 3 + np.digitize(X.dist.to_numpy(), dc)) * 3 + np.digitize(X["size"].to_numpy(), sc)) * nr + np.digitize(X.refd.to_numpy(), rc)
CELL = CELL.astype(np.int64); NS = int(CELL.max()) + 1
log("s1 values", pd.Series(X.s1.to_numpy()[mc]).value_counts().to_dict(), "| cells", NS, "| seam-guarded TEST events",
    round(float(SEAM[UNI["TEST"]].mean()) * 100, 2), "%")

def pc_of(Mv, arm, base):
    """PC = M − the base cell mean M (same cell, same window); cells with < 20 base events → NaN."""
    out = np.full(len(X), np.nan)
    for w in WIN:
        mb = base & WM[w] & np.isfinite(Mv); s = np.bincount(CELL[mb], Mv[mb], NS); k = np.bincount(CELL[mb], None, NS)
        mean = np.where(k >= 20, s / np.maximum(k, 1), np.nan)
        a = arm & WM[w] & np.isfinite(Mv); out[a] = Mv[a] - mean[CELL[a]]
    return out

def ev(univ, hz="h20", guard=True):
    v = M[univ][hz][r]; ok = UNI[univ] & np.isfinite(v) & (~SEAM if guard else True)
    return v, ok

def desc(rows, x, raw):
    rows = rows[np.isfinite(x[rows])]
    if len(rows) < 20: return {"n": int(len(rows))}
    dd = X.d_conf.to_numpy()[rows]; tt = X.tk.to_numpy()[rows]; cc = X.close.to_numpy()[rows]
    pb = np.where(cc < 21, "<21", np.where(cc < 89, "21-89", ">=89"))
    top = pd.Series(x[rows], index=tt).groupby(level=0).sum().sort_values(ascending=False)
    return {"n": int(len(rows)), "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(tt))),
            "mean": round(float(x[rows].mean()), 3), "median": round(float(np.median(x[rows])), 3),
            "raw": round(float(np.nanmean(raw[rows])), 3), "raw_median": round(float(np.nanmedian(raw[rows])), 3),
            "up": round(float((raw[rows] > 0).mean() * 100), 1), "A2": round(float(np.nanmean(bk.A2[r[rows]])), 3),
            "top20_out": round(float(x[rows][~np.isin(tt, top.index[:20])].mean()), 3),
            "bands": {k: [round(float(x[rows][pb == k].mean()), 3), int((pb == k).sum())] for k in ("<21", "21-89", ">=89") if (pb == k).sum() >= 10}}

res = {"seal": SEAL, "tests": {}, "descriptive": {}}
# ── H1 ──
Mv, ok = ev("TEST"); arm = ok & CFI; base = ok & ~CFI
PC = pc_of(Mv, arm, base); RAW = HZ["h20"][r]
cov = {w: round(float(np.isfinite(PC[arm & WM[w]]).mean()), 3) if (arm & WM[w]).any() else None for w in WIN}
out = {w: desc(np.flatnonzero(arm & WM[w]), PC, RAW) for w in WIN}
mine = out["MINE"].get("mean"); ver = out["VERIFY"].get("mean"); stop = mine is None or mine < FT
rows = np.flatnonzero(arm & HIST & np.isfinite(PC))
v = verdict_v3(RAW[rows], PC[rows], X.d_conf.to_numpy()[rows], X.tk.to_numpy()[rows], ALPHA, side=1, a2=bk.A2[r[rows]])
final = "STOP (first test)" if stop else (v["verdict"] if (ver is not None and ver > 0) or v["verdict"].startswith("NULL") else "NULL (VERIFY on the wrong side)")
out.update({"coverage": cov, "first_test_STOP": bool(stop), "pooled": v, "VERDICT": final,
            "arm_M_vs_market": {w: desc(np.flatnonzero(arm & WM[w]), Mv, RAW) for w in WIN},
            "base_M_vs_market": {w: desc(np.flatnonzero(base & WM[w]), Mv, RAW) for w in WIN}})
res["tests"]["H1"] = out
log("H1 coverage", cov, "| MINE", mine, "VERIFY", ver, "HOLDOUT", out["HOLDOUT"].get("mean"), "| pooled", v.get("mkt_mean"), "median", v.get("mkt_median"),
    "bb", v.get("block_bound"), "db", v.get("day_bound"), "yrs", v.get("years_sign"), "share", v.get("max_year_share"), "→", final)
log("H1 eras", [(e["era"], e.get("mkt"), e.get("state")) for e in v.get("eras", [])])
log("H1 arm vs market", {w: (z.get("n"), z.get("mean"), z.get("median")) for w, z in out["arm_M_vs_market"].items()},
    "| base vs market", {w: (z.get("n"), z.get("mean")) for w, z in out["base_M_vs_market"].items()})

# ── descriptive ──
DS = res["descriptive"]
none_ = ok & ~CFI & ~OEI
for lab, a in (("CF vs no-Edge LH1", ok & CFI), ("other Edge (no CF) vs no-Edge LH1", ok & OEI)):
    x = pc_of(Mv, a, none_); DS[lab] = {w: desc(np.flatnonzero(a & WM[w]), x, RAW) for w in WIN}
    log(lab, {w: (z.get("n"), z.get("mean"), z.get("median")) for w, z in DS[lab].items()})
for hz in ("h5", "h10", "Book60"):
    v_, o_ = ev("TEST", hz); a = o_ & CFI; x = pc_of(v_, a, o_ & ~CFI)
    DS[f"PC {hz}"] = {w: desc(np.flatnonzero(a & WM[w]), x, HZ[hz][r]) for w in WIN}
    log(f"PC {hz}", {w: (z.get("n"), z.get("mean"), z.get("median")) for w, z in DS[f"PC {hz}"].items()})
v_, o_ = ev("TEST", guard=False); a = o_ & CFI; x = pc_of(v_, a, o_ & ~CFI)
DS["PC h20 without the seam guard"] = {w: desc(np.flatnonzero(a & WM[w]), x, RAW) for w in WIN}
log("no guard", {w: (z.get("n"), z.get("mean")) for w, z in DS["PC h20 without the seam guard"].items()})
for hz in ("h20", "Book60"):
    v_, o_ = ev("LIQ", hz); a = o_ & CFI; x = pc_of(v_, a, o_ & ~CFI)
    DS[f"liquid-500 (SEEN) PC {hz}"] = {w: desc(np.flatnonzero(a & WM[w]), x, HZ[hz][r]) for w in WIN}
    log(f"liquid-500 PC {hz}", {w: (z.get("n"), z.get("mean"), z.get("median")) for w, z in DS[f"liquid-500 (SEEN) PC {hz}"].items()})
# Coil-Floor bought at its own fire (TEST bars), M vs market
cfr = np.load(f"{H}/data/cf_rows.npy"); cfr = cfr[ELIG["TEST"][cfr] & np.isfinite(M["TEST"]["h20"][cfr])]
DS["CF at its own fire, M vs market"] = {}
for w in WIN:
    rr = cfr[bk.in_window(cfr, *WIN[w])]; xx = M["TEST"]["h20"][rr]
    DS["CF at its own fire, M vs market"][w] = {"n": int(len(rr)), "mean": round(float(xx.mean()), 3) if len(rr) else None,
                                               "median": round(float(np.median(xx)), 3) if len(rr) else None, "raw": round(float(np.nanmean(HZ["h20"][rr])), 3) if len(rr) else None}
log("CF at own fire", DS["CF at its own fire, M vs market"])
# Fama-MacBeth + power
try:
    dd = X.d_conf.to_numpy(); u, dayi = np.unique(dd, return_inverse=True)
    ctrl = np.column_stack([X.refd.to_numpy(float), X.dist.to_numpy(float), X["size"].to_numpy(float), q.astype(float)])
    wins = {w: (int(np.searchsorted(u, WIN[w][0])), int(np.searchsorted(u, WIN[w][1], side="right") - 1)) for w in WIN}
    f, _, _ = fmb(Mv, dayi, CFI.astype(float), ctrl, ok & np.isfinite(Mv), min_rows=20, day_labels=u, windows=wins)
    DS["Fama-MacBeth (M h20 on cf_in, controls refd/dist/size/s1)"] = f; log("FMB", {k: f.get(k) for k in ("all", "MINE", "VERIFY", "HOLDOUT", "years_pos")})
except Exception as e:
    log("FMB failed", e)
daily = pd.Series(PC[rows]).groupby(X.d_conf.to_numpy()[rows]).mean().to_numpy()
pw = power(daily, 250, bar_mean=BAR, true_effects=(0.19, 0.5, 1.0)); DS["forward power (daily PC series 2004-21)"] = pw
log("power", {k: pw.get(k) for k in ("hist_days", "hist_mean", "MDE", "MDE_by_days")})
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
