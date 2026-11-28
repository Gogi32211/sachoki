"""WICKFLIP_1M_DESC — the same definitions on 1M bars (user 2026-11-28: "do the same on 1M"). Base text:
 — descriptive (not sealed). User 2026-11-28 (AMD 1W Feb-Mar 2026): several weeks whose upper wicks dominate and lower
wicks are tiny, then suddenly a week with a big lower wick and almost no upper wick, then the rise. Definitions fixed before outcomes:
  wick shares of the week's range: up = (high − max(o,c)) / range, dn = (min(o,c) − low) / range ; ATR14w on weekly bars
  U week (upper-dominant) = up >= 0.30 and up >= 1.5 × dn
  RUN(t) = >= 3 of the weeks t−4..t−1 are U
  FLIP(t) = dn >= 0.35 and up <= 0.10 and lower wick >= 0.25 × ATR14w
  E = RUN ∧ FLIP (AMD 2026-03-30 week). Controls: FLIP without RUN, RUN followed by a non-FLIP week, all weeks.
  Same on 2W bars (variant). Accumulation ACC / ACC2 as desc.py. Liquid-500 primary; today's S&P 500 (survivor-biased) shown.
"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21
import wick2, duckdb
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c))
ent = o[np.minimum(np.arange(n) + 1, n - 1)]
def hz(k):
    i = np.arange(n); j = i + k; g = j < bk.ends_of; x = np.full(n, np.nan); x[g] = (c[j[g]] / ent[g] - 1) * 100; return x
H20, H60 = hz(20), hz(60)
mh = pd.Series(h)[::-1].groupby(tk[::-1]).rolling(63, min_periods=63).max().reset_index(level=0, drop=True).sort_index().to_numpy()
mh = np.r_[mh[1:], np.nan]; mh[np.r_[tk[1:] != tk[:-1], True]] = np.nan
BIG = np.where(np.isfinite(mh), (mh / ent - 1 >= 0.40).astype(float), np.nan)
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
def dm(y):
    k = L500 & np.isfinite(y); s = pd.Series(y[k]).groupby(D[k]).mean(); return y - s.reindex(D).to_numpy()
M20, M60, BIGx = dm(H20), dm(H60), dm(BIG)
# ── daily Z-absorption ──
ZA = "('Z1','Z1G','Z2','Z2G','Z5','Z10','Z11')"
con = duckdb.connect(); con.execute("SET memory_limit='4GB'")
za = np.zeros(n, bool)
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS hh (READ_ONLY)")
Z = con.execute(f"select ticker, cast(date as varchar) d from hh.bars where z_sig in {ZA} and date >= '2003-11-01'").fetchdf()
r = bk.rows_of("series", Z.ticker.to_numpy(), Z.d.to_numpy()); log("hist Z rows", len(Z), "matched", round((r >= 0).mean(), 4)); za[r[r >= 0]] = True
sys.path.insert(0, f"{ROOT}/backend"); import studio.paths as P
con.execute(f"ATTACH '{P.ANALYTICS_DB}' AS ap (READ_ONLY)")
Z = con.execute(f"select distinct ticker, cast(date as varchar) d from ap.bars where z_sig in {ZA} and date >= '2021-12-01'").fetchdf()
r = bk.rows_of("sym", Z.ticker.to_numpy(), Z.d.to_numpy()); log("prod Z rows", len(Z), "matched", round((r >= 0).mean(), 4))
za[r[(r >= 0)] [D[r[r >= 0]] >= "2022-01-01"]] = True
# ── ACC1D ──
g = pd.Series(tk)
hi25 = pd.Series(h).groupby(tk).rolling(25, min_periods=25).max().reset_index(level=0, drop=True).sort_index().to_numpy()
lo25 = pd.Series(l).groupby(tk).rolling(25, min_periods=25).min().reset_index(level=0, drop=True).sort_index().to_numpy()
cnt = np.zeros(n, np.int16); idx = np.arange(n)
for k in range(25):
    j = idx - k; ok = (j >= 0); ok[ok] &= tk[j[ok]] == tk[ok]
    jj = np.where(ok, j, 0)
    cnt += (ok & za[jj] & (l[jj] <= 1.06 * lo25)).astype(np.int16)
ACC = (hi25 / lo25 - 1 <= 0.35) & (cnt >= 2)
ACC2 = (hi25 / lo25 - 1 <= 0.20) & (cnt >= 3)   # post-hoc sensitivity (added after the first run: ACC covered 77 % of rows)
log("ACC share of L500 rows", round(float(ACC[L500].mean()), 3), "ACC2", round(float(ACC2[L500].mean()), 3))
chains = set(pd.read_parquet(f"{H}/codes_W.parquet", columns=["chain"]).chain.unique())
keep = pd.Series(tk).isin(chains).to_numpy()
dayN = D.astype("datetime64[D]").astype(np.int64); wk = (dayN + 3) // 7
import studio.paths as _P
_SP = set(duckdb.connect(_P.ANALYTICS_DB, read_only=True).execute("select distinct ticker from bars where universe='sp500' and date >= '2026-11-01'").fetchdf().ticker)
SPU = bk.ok & pd.Series(Bf.sym.to_numpy()).isin(_SP).to_numpy()
EV = {}
_dt = pd.to_datetime(D); ym = (_dt.year * 12 + _dt.month).to_numpy()
for tf, key in (("1M", ym),):
    idx = np.flatnonzero(keep)
    nb = np.r_[True, (tk[idx][1:] != tk[idx][:-1]) | (key[idx][1:] != key[idx][:-1])]; g = np.cumsum(nb) - 1
    G = pd.DataFrame({"g": g, "tk": tk[idx], "o": o[idx], "h": h[idx], "l": l[idx], "c": c[idx], "row": idx})
    Wb = G.groupby("g").agg(tk=("tk", "first"), o=("o", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), row=("row", "last"))
    rng_ = (Wb.h - Wb.l).where(Wb.h > Wb.l)
    up = (Wb.h - np.maximum(Wb.o, Wb.c)) / rng_; dn = (np.minimum(Wb.o, Wb.c) - Wb.l) / rng_
    pc = Wb.groupby("tk").c.shift(1)
    tr = np.maximum(Wb.h - Wb.l, np.maximum((Wb.h - pc).abs(), (Wb.l - pc).abs()))
    atr = tr.groupby(Wb.tk).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean())
    U = ((up >= 0.30) & (up >= 1.5 * dn)).astype(float)
    run = U.groupby(Wb.tk).transform(lambda s: s.shift(1).rolling(4, min_periods=4).sum()) >= 3
    flip = (dn >= 0.35) & (up <= 0.10) & ((np.minimum(Wb.o, Wb.c) - Wb.l) >= 0.25 * atr)
    nxt_run = run & ~flip
    EV[tf] = pd.DataFrame({"tk": Wb.tk, "row": Wb.row, "E": run & flip, "FLIPonly": flip & ~run, "RUNnoflip": nxt_run, "bull": Wb.c > Wb.o})
    log(tf, "bars", len(Wb), "U share", round(float(U.mean()), 3), "RUN", int(run.sum()), "FLIP", int(flip.sum()), "E", int((run & flip).sum()))
yr = D.astype("U4").astype(int)
def stats(rows, UNIV):
    rows = rows[UNIV[rows] & np.isfinite(M20[rows])]; out = {"n": int(len(rows))}
    for w, (a, b) in {"04-21": (2004, 2021), "22-26": (2022, 2026)}.items():
        r = rows[(yr[rows] >= a) & (yr[rows] <= b)]
        if len(r) < 30: out[w] = {"n": int(len(r))}; continue
        d = pd.Series(M20[r]).groupby(D[r]).mean(); yy = pd.Series(M20[r]).groupby(yr[r]).mean()
        rng = np.random.default_rng(20261124); bs = [rng.choice(d.values, len(d)).mean() for _ in range(500)]
        top = pd.Series(M20[r], index=tk[r]).groupby(level=0).sum().sort_values(ascending=False)
        out[w] = {"n": int(len(r)), "days": int(len(d)), "tk": int(len(np.unique(tk[r]))), "M20": round(float(M20[r].mean()), 2),
                  "dm": round(float(d.mean()), 2), "ci": [round(float(np.percentile(bs, 2.5)), 2), round(float(np.percentile(bs, 97.5)), 2)],
                  "med": round(float(np.median(M20[r])), 2), "top10out": round(float(M20[r][~np.isin(tk[r], top.index[:10])].mean()), 2),
                  "M60": round(float(np.nanmean(M60[r])), 2), "A2": round(float(np.nanmean(bk.A2[r])), 2),
                  "BIG%": round(float(np.nanmean(BIG[r]) * 100), 1), "yrs+": f"{int((yy > 0).sum())}/{len(yy)}"}
    return out
res = {}
for tf, X in EV.items():
    R = X.row.to_numpy(); acc = ACC[R]; acc2 = ACC2[R]
    arms = {"all": np.ones(len(X), bool), "RUN→FLIP (E)": X.E.to_numpy(), "E ∧ white": X.E.to_numpy() & X.bull.to_numpy(),
            "E ∧ ACC": X.E.to_numpy() & acc, "E ∧ ACC2": X.E.to_numpy() & acc2, "E ∧ ¬ACC": X.E.to_numpy() & ~acc,
            "FLIP without RUN": X.FLIPonly.to_numpy(), "RUN, no FLIP": X.RUNnoflip.to_numpy()}
    for uname, UNIV in (("L500", L500), ("SP_today", SPU)):
        for k, m in arms.items():
            res[f"{tf} | {uname} | {k}"] = stats(R[m], UNIV)
amd = EV["1M"][(EV["1M"].tk == "AMD") & EV["1M"].E.to_numpy()]
res["AMD_1M_E_dates"] = sorted(D[amd.row.to_numpy()].tolist())
json.dump(res, open(f"{H}/WICKFLIP_1M_RESULT.json", "w"), indent=1, ensure_ascii=False)
for k, s in res.items():
    if k.startswith("AMD"): print(k, s[-15:]); continue
    for w in ("04-21", "22-26"):
        x = s.get(w)
        if x and "dm" in x: print(f"{k:38s} {w} n={x['n']:7d} d={x['days']:4d} tk={x['tk']:5d} | M20 {x['M20']:+.2f} dm {x['dm']:+.2f} {x['ci']} med {x['med']:+.2f} top10out {x['top10out']:+.2f} | A2 {x['A2']:+.2f} BIG {x['BIG%']:4.1f}% | yrs {x['yrs+']}")
        elif x: print(f"{k:38s} {w} n={x['n']}")
log("end")
