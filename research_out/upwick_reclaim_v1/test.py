"""UPWICK_RECLAIM_V1 — sealed test. usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/upwick_reclaim_v1/test.py <seal16> > research_out/upwick_reclaim_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v3
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last=WIN["HOLDOUT"][1]); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c)); atr = bk.atrp * c
R2 = bk.R2; A2 = bk.A2
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & np.isfinite(R2) & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
log("frame rows", n, "L500 rows", int(L500.sum()))
# ── geometry (no outcome) ──
rng = h - l; body = np.abs(c - o); top = np.maximum(o, c)
with np.errstate(divide="ignore", invalid="ignore"):
    up = np.where(rng > 0, (h - top) / rng, np.nan); bp = np.where(rng > 0, body / rng, np.nan)
W = (up >= 0.50) & (bp <= 0.35) & (rng >= 0.8 * atr)
same = np.r_[False, tk[1:] == tk[:-1]]
W1 = np.r_[False, W[:-1]] & same                       # bar t−1 is the rejection bar
h1 = np.r_[np.nan, h[:-1]]; c1 = np.r_[np.nan, c[:-1]]; o1 = np.r_[np.nan, o[:-1]]
G2 = (c > o) & (bp >= 0.60) & (body >= 0.7 * atr) & same & (c > h1)
E = W1 & G2
arm = E & L500; ctrl = G2 & ~W1 & L500
log("E all rows", int(E.sum()), "| E ∧ L500", int(arm.sum()), "| control G2∧¬W1 ∧ L500", int(ctrl.sum()))
sym = Bf.sym.to_numpy().astype(str); ix = np.flatnonzero(E & (sym == "DAC") & (D >= "2026-07-01") & (D <= "2026-07-31"))
log("DAC sanity (expect 2026-07-21):", D[ix].tolist())
# ── measures ──
def demean(x, base):
    s = pd.Series(x[base]).groupby(D[base]).mean(); return x - s.reindex(D).to_numpy()
M1 = demean(R2, L500 & ~arm); PC = demean(R2, ctrl)
ent = o[np.minimum(np.arange(n) + 1, n - 1)]
HK = {}
for k in (5, 10, 20):
    j = np.arange(n) + k; g = j < bk.ends_of; x = np.full(n, np.nan); x[g] = (c[j[g]] / ent[g] - 1) * 100; x[~L500] = np.nan
    HK[k] = demean(x, L500 & ~arm)
def wmask(w):
    m = np.zeros(n, bool); i = np.flatnonzero(L500); m[i] = bk.in_window(i, *WIN[w]); return m
WM = {w: wmask(w) for w in WIN}; HIST = WM["MINE"] | WM["VERIFY"]
# SPY regime (close > EMA200 on t)
sp = np.flatnonzero(sym == "SPY"); spy = pd.Series(c[sp], index=D[sp]); spy = spy[~spy.index.duplicated()].sort_index()
up_reg = (spy > spy.ewm(span=200, adjust=False).mean()).reindex(D).fillna(False).to_numpy()
def desc(rows, x):
    rows = rows[np.isfinite(x[rows])]
    if len(rows) < 20: return {"n": int(len(rows))}
    pb = np.where(c[rows] < 21, "<21", np.where(c[rows] < 89, "21-89", ">=89"))
    top20 = pd.Series(x[rows], index=tk[rows]).groupby(level=0).sum().sort_values(ascending=False).index[:20]
    return {"n": int(len(rows)), "days": int(len(np.unique(D[rows]))), "tickers": int(len(np.unique(tk[rows]))),
            "mean": round(float(x[rows].mean()), 3), "median": round(float(np.median(x[rows])), 3),
            "day_mean": round(float(pd.Series(x[rows]).groupby(D[rows]).mean().mean()), 3),
            "raw": round(float(R2[rows].mean()), 3), "raw_median": round(float(np.median(R2[rows])), 3), "up": round(float((R2[rows] > 0).mean() * 100), 1),
            "A2": round(float(np.nanmean(A2[rows])), 3), "top20_out": round(float(x[rows][~np.isin(tk[rows], top20)].mean()), 3),
            "h5": round(float(np.nanmean(HK[5][rows])), 3), "h10": round(float(np.nanmean(HK[10][rows])), 3), "h20": round(float(np.nanmean(HK[20][rows])), 3),
            "bands": {k: [round(float(x[rows][pb == k].mean()), 3), int((pb == k).sum())] for k in ("<21", "21-89", ">=89") if (pb == k).sum() >= 10}}
res = {"seal": SEAL, "counts": {"E_all": int(E.sum()), "E_L500": int(arm.sum()), "control": int(ctrl.sum())}, "tests": {}}
for hname, x in (("H1", M1), ("H2", PC)):
    out = {w: desc(np.flatnonzero(arm & WM[w]), x) for w in WIN}
    mine = out["MINE"].get("mean"); stop = mine is None or mine < FT[hname]
    rows = np.flatnonzero(arm & HIST); rows = rows[np.isfinite(x[rows])]
    v = verdict_v3(R2[rows], x[rows], D[rows], tk[rows], ALPHA, side=1, a2=A2[rows])
    ver = out["VERIFY"].get("mean")
    final = "STOP (first test)" if stop else (v["verdict"] if (ver is not None and ver > 0) or v["verdict"].startswith("NULL") else "NULL (VERIFY on the wrong side)")
    yt = pd.DataFrame({"y": D[rows].astype("U4"), "x": x[rows]}).groupby("y").x.agg(["mean", "size"]).round(3)
    out.update({"first_test_STOP": bool(stop), "pooled": v, "years": {y: [float(r["mean"]), int(r["size"])] for y, r in yt.iterrows()}, "VERDICT": final})
    res["tests"][hname] = out
    log(hname, "MINE", mine, "VERIFY", ver, "HOLDOUT", out["HOLDOUT"].get("mean"), "| pooled", v.get("mkt_mean"), "med", v.get("mkt_median"),
        "bb", v.get("block_bound"), "db", v.get("day_bound"), "yrs", v.get("years_sign"), "→", final)
    for w in WIN: log("  ", w, {k: out[w].get(k) for k in ("n", "days", "tickers", "mean", "median", "day_mean", "raw", "up", "A2", "top20_out", "h5", "h10", "h20", "bands")})
# ── descriptive splits (H1 measure, 2004-21 pooled + HOLDOUT) ──
DS = {}
green1 = np.r_[False, (c > o)[:-1]] & same; gap = o > c1
for nm, m in (("SPY up", up_reg), ("SPY down", ~up_reg), ("bar1 green", green1), ("bar1 red", ~green1), ("bar2 gap-up", gap), ("bar2 no gap", ~gap)):
    DS[nm] = {w: desc(np.flatnonzero(arm & m & WM[w]), M1) for w in ("MINE", "VERIFY", "HOLDOUT")}
    log(nm, {w: (DS[nm][w].get("n"), DS[nm][w].get("mean"), DS[nm][w].get("median")) for w in DS[nm]})
DS["control G2∧¬W1 (vs L500)"] = {w: desc(np.flatnonzero(ctrl & WM[w]), demean(R2, L500 & ~ctrl)) for w in ("MINE", "VERIFY", "HOLDOUT")}
log("control alone", {w: (x.get("n"), x.get("mean"), x.get("median")) for w, x in DS["control G2∧¬W1 (vs L500)"].items()})
res["descriptive"] = DS
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
