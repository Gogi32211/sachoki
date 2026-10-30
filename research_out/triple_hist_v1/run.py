"""TRIPLE_HIST_V1 — the sealed run (SPEC.md, 273da3a)."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2, verdict_v2                                              # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
MTF = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/hist_data/mtf_rev_signals.parquet"
MINE, VER = ("2004-01-02", "2012-12-31"), ("2013-01-02", "2021-12-31")
ALPHA = 0.05 / 3
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

con = duckdb.connect(); con.execute("SET memory_limit='6GB'"); con.execute("SET threads=6")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
X = con.execute(f"""
  WITH b AS (SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high hi, low lo, close cl, rsi_14 r, beta_score beta, l_sig ls
             FROM h.bars WHERE universe<>'index' AND date>='2003-09-01' AND date<='2021-12-31'
             QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1),
       w AS (SELECT *, lag(cl) OVER x pc, min(r) OVER (PARTITION BY ticker ORDER BY d ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) rmin5,
                    lag(d) OVER x pd FROM b WINDOW x AS (PARTITION BY ticker ORDER BY d)),
       m AS (SELECT ticker, CAST(date AS VARCHAR)[:10] d, rev_4h, rev_1h, mature_4h, mature_1h FROM '{MTF}')
  SELECT w.ticker, w.d, w.o, w.hi, w.lo, w.cl,
         coalesce(w.r BETWEEN 30 AND 55 AND w.rmin5 < 38 AND w.cl > w.pc AND coalesce(w.beta, 999) <= 13, FALSE) rev,
         coalesce(w.ls = 'L34' AND w.cl < w.o, FALSE) redl34, coalesce(w.ls = 'L34' AND w.cl > w.o, FALSE) greenl34,
         coalesce(m.rev_4h IS NOT NULL AND m.mature_4h, FALSE) m4, coalesce(m.rev_4h, FALSE) r4,
         coalesce(m.rev_1h, FALSE) r1, coalesce(m.mature_1h, FALSE) m1,
         coalesce(mp.rev_4h, FALSE) r4p, coalesce(mp.rev_1h, FALSE) r1p
  FROM w LEFT JOIN m ON m.ticker = w.ticker AND m.d = w.d LEFT JOIN m mp ON mp.ticker = w.ticker AND mp.d = w.pd
  WHERE w.d >= '2004-01-02'""").fetchdf()
con.close()
log("db rows", len(X), "rev", int(X.rev.sum()), "mature 4h share", round(float(X.m4.mean()), 4))

bk = Book2(first="2004-01-02", last="2021-12-31", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; R2 = bk.R2; o, h, l, c = bk.o, bk.h, bk.l, bk.c
TKU, TKC = np.unique(tk, return_inverse=True); DAYS = np.unique(D); DC = np.searchsorted(DAYS, D)
KEYS = TKC.astype(np.int64) * 10000 + DC; ORD = np.argsort(KEYS, kind="stable"); SK = KEYS[ORD]
tick = X.ticker.to_numpy(); dd = X.d.to_numpy().astype(str)
xt = np.searchsorted(TKU, tick); okt = xt < len(TKU); okt[okt] &= TKU[xt[okt]] == tick[okt]
xdc = np.searchsorted(DAYS, dd); okd = xdc < len(DAYS); okd[okd] &= DAYS[xdc[okd]] == dd[okd]
q = xt.astype(np.int64) * 10000 + xdc; pos = np.minimum(np.searchsorted(SK, q), len(SK) - 1); hit = okt & okd & (SK[pos] == q)
fi = np.where(hit, ORD[pos], -1); j = np.maximum(fi, 0)
sh = hit & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - h[j] / l[j]) < 1e-3)
keep = sh.copy(); keep[keep] &= bk.ok[fi[keep]] & np.isfinite(A2[fi[keep]])
E = X[keep].copy(); E["i"] = fi[keep]; del X
E["A2"] = A2[E.i]; E["R2"] = R2[E.i]; E["D"] = D[E.i]; E["tk"] = tk[E.i]; E["band"] = bk.band[E.i]
E["W"] = np.select([bk.in_window(E.i.to_numpy(), *MINE), bk.in_window(E.i.to_numpy(), *VER)], ["MINE", "VERIFY"], "")
E = E[E.W != ""]
log("eligible joined rows", len(E), "shape ok share", round(float(sh.mean()), 4))
M4 = E.m4.astype(bool); REV = E.rev.astype(bool) & M4; RL = E.redl34.astype(bool); GL = E.greenl34.astype(bool); R4 = E.r4.astype(bool)
TRI = REV & RL & R4; REVo = REV & ~(RL & R4)
echo = (E.r4 | E.r1 | E.r4p | E.r1p).astype(bool)
mean = lambda m: float(E.A2[m].mean())
res = {"spec": "SPEC.md (273da3a)", "coverage": {"rows": int(len(E)), "mature_4h_share": round(float(M4.mean()), 4), "rev_all": int(E.rev.sum()), "rev_mature4h": int(REV.sum())}}
ft = {"TRIPLE": round(mean(TRI & (E.W == "MINE")), 3), "TRIPLE_minus_REV": round(mean(TRI & (E.W == "MINE")) - mean(REVo & (E.W == "MINE")), 3)}
stop = ft["TRIPLE"] < 0.5 and ft["TRIPLE_minus_REV"] < 0.5
res["first_test"] = {**ft, "n_MINE": int((TRI & (E.W == "MINE")).sum()), "STOP": bool(stop)}; log("first test", res["first_test"])


def contrast(xa, da, xb, db_, nb=5000, mb=20, seed=20261124, block=True):
    days = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db_)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb)
    for b in range(nb):
        if block:
            ix = np.empty(N, np.int64); i = 0
            while i < N:
                s0 = rng.integers(N); L = rng.geometric(1 / mb); kk = min(L, N - i); ix[i:i + kk] = (s0 + np.arange(kk)) % N; i += kk
        else:
            ix = rng.integers(0, N, N)
        out[b] = sa[ix].sum() / max(wa[ix].sum(), 1e-9) - sb[ix].sum() / max(wb[ix].sum(), 1e-9)
    return float(np.percentile(out, 100 * ALPHA))


res["tests"] = {}
for nm, m in (("H1_TRIPLE", TRI), ("H3_REV", REV)):
    r = verdict_v2(E.A2[m].to_numpy(), E.D[m].to_numpy(), E.tk[m].to_numpy(), ALPHA, mine_sign=np.sign(mean(m & (E.W == "MINE"))), side=+1)
    r["MINE"] = round(mean(m & (E.W == "MINE")), 3); r["VERIFY"] = round(mean(m & (E.W == "VERIFY")), 3)
    r["median"] = round(float(E.A2[m].median()), 3); r["raw_R2"] = round(float(E.R2[m].mean()), 3)
    r["yearly"] = {k: round(float(v), 2) for k, v in E.A2[m].groupby(E.D[m].str[:4]).mean().items()}
    if stop or not (r["MINE"] > 0 and r["VERIFY"] > 0):
        r["verdict"] = "NULL" if stop else ("WEAK" if r["verdict"] in ("SUPPORTED", "WEAK") else "NULL")
    res["tests"][nm] = r; log(nm, r["verdict"], "n", r["n"], "mean", r["mean"], "M/V", r["MINE"], r["VERIFY"], "bound", r["block_bound"], "yrs", r["years_sign"])
A_, B_ = TRI, REVo
dl = mean(A_) - mean(B_); Y = E.D.str[:4]
yy = (E.A2[A_].groupby(Y[A_]).mean() - E.A2[B_].groupby(Y[B_]).mean()).dropna(); pos_ = yy.clip(lower=0); share = float(pos_.max() / max(pos_.sum(), 1e-9))
mi = mean(A_ & (E.W == "MINE")) - mean(B_ & (E.W == "MINE")); ve = mean(A_ & (E.W == "VERIFY")) - mean(B_ & (E.W == "VERIFY"))
bd = contrast(E.A2[A_].to_numpy(), E.D[A_].to_numpy(), E.A2[B_].to_numpy(), E.D[B_].to_numpy())
dbd = contrast(E.A2[A_].to_numpy(), E.D[A_].to_numpy(), E.A2[B_].to_numpy(), E.D[B_].to_numpy(), block=False)
nd = (E.D[A_].nunique(), E.D[B_].nunique()); nt = (E.tk[A_].nunique(), E.tk[B_].nunique())
ok = (not stop) and dl >= 0.5 and bd > 0 and mi > 0 and ve > 0 and int((yy > 0).sum()) >= 12 and share <= 0.25 and min(nd) >= 200 and min(nt) >= 100
res["tests"]["H2_TRIPLE_vs_REV"] = {"n": [int(A_.sum()), int(B_.sum())], "delta": round(dl, 3), "MINE": round(mi, 3), "VERIFY": round(ve, 3), "block_bound": round(bd, 3),
                                     "day_bound": round(dbd, 3), "years_pos": f"{int((yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3), "days": nd, "tickers": nt,
                                     "yearly": {k: round(float(v), 2) for k, v in yy.items()},
                                     "verdict": "SUPPORTED" if ok else ("WEAK" if (not stop and dl >= 0.3 and dbd > 0) else "NULL")}
log("H2", {k: v for k, v in res["tests"]["H2_TRIPLE_vs_REV"].items() if k != "yearly"})
lad = {}
for w in ("MINE", "VERIFY"):
    W_ = E.W == w
    lad[w] = {k: [int((m & W_).sum()), round(mean(m & W_), 3)] for k, m in (
        ("REV", REV), ("REV+redL34", REV & RL), ("REV+4H", REV & R4), ("TRIPLE", TRI), ("REV+greenL34+4H", REV & GL & R4),
        ("REV+redL34+echo", REV & RL & echo), ("REV no L34 no 4H", REV & ~RL & ~R4))}
res["ladder"] = lad
res["price_bands"] = {bl: [int((TRI & (E.band == b)).sum()), round(mean(TRI & (E.band == b)), 3)] for b, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}
res["verdict_summary"] = {k: v["verdict"] for k, v in res["tests"].items()} | {"first_test": "STOP" if stop else "pass"}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json"); log("ladder", lad)
