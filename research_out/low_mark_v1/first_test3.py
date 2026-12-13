"""LOW_MARK_V1 — FIRST TEST 3 (descriptive, post-hoc; user 2026-12-14 "xshirad aris L43 da shemdeg barze L34"). first_test2 could not
measure the sequence with the low / no-low interaction (85 events in matched cells), so here the pattern is measured on its own clock:
decision row i = the bar AFTER an L43 bar (j = i-1, same series), entry at the i+1 open, Book exit.
Arm = L34 on i (the sequence L43 -> L34) · Control = no L34 on i (L43 not followed by L34) — same clock, same exit.
Two universes: ALL L43 bars · LOW = the L43 bar's close is the lowest close of the 11 bars ending at it (causal, known at j).
Outcomes: M = market excess, A2 = excess vs date x price band x ATR quintile, raw %. Day-cluster bootstrap (event-weighted) for the arm mean
and for arm - control. Data already seen -> no verdict; a sealed forward is the only way to confirm.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/low_mark_v1/first_test3.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from analytics import paths  # noqa: E402
from scipy.ndimage import minimum_filter1d  # noqa: E402

t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; M2 = bk.market_excess(); A2 = bk.A2; R2 = bk.R2
tk = bk.tk; D = bk.D; c = bk.c
dcode, days = pd.factorize(pd.Series(D), sort=True); days = pd.Series(days).astype(str); year = days.str[:4].astype(int).to_numpy()[dcode]
band = bk.band
LT = pq.read_table(paths.BARS, columns=["ticker", "d"]).to_pandas()
ltk = LT.ticker.astype("category"); code = ltk.cat.codes.to_numpy(); cats = ltk.cat.categories
st_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; en_ = np.r_[st_[1:], len(code)]
rngmap = {cats[code[a]]: (int(a), int(b_)) for a, b_ in zip(st_, en_)}; ld = LT.d.astype(str).to_numpy(); NL = len(LT); del LT
b2l = np.full(n, -1, np.int64); Ds = D.astype(str)
for s, e in zip(bk.starts, np.r_[bk.starts[1:], n]):
    t = tk[s]
    if t not in rngmap: continue
    a, b_ = rngmap[t]; pos = a + np.searchsorted(ld[a:b_], Ds[s:e])
    okp = pos < b_; okp[okp] = ld[pos[okp]] == Ds[s:e][okp]; b2l[s:e] = np.where(okp, pos, -1)
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")


def mark(nm):
    bm = np.zeros(NL, bool); j = names.index(nm); bm[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])] = True
    return np.where(b2l >= 0, bm[np.maximum(b2l, 0)], False)


m34 = mark("v4:l34"); m43 = mark("v4:l43")
idx = np.arange(n); sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))
cc = np.where(np.isfinite(c), c, np.inf)
min11 = minimum_filter1d(cc, size=11, origin=5, mode="nearest")           # min of c[i-10 .. i]
low11 = (idx - sof >= 10) & (c <= min11 + 1e-12)
prev_ok = (idx - 1) >= sof
p43 = np.r_[False, m43[:-1]] & prev_ok                                     # L43 on the previous bar
plow = np.r_[False, low11[:-1]] & prev_ok                                  # ... and that bar was an 11-bar closing low
okr = bk.ok & np.isfinite(M2) & np.isfinite(A2)
ERAS = {"2004-12": (2004, 2012), "2013-21": (2013, 2021), "2022-26": (2022, 2026)}
rng = np.random.default_rng(20261214)
log("L43 bars", int(m43.sum()), "at an 11-bar closing low", int((m43 & low11).sum()), "share %", round(100 * float((m43 & low11).sum() / m43.sum()), 1))


def stats(mask, v=M2):
    ix = np.flatnonzero(mask); x = v[ix]; dd = dcode[ix]
    sums = np.bincount(dd, weights=x, minlength=len(days)); cnts = np.bincount(dd, minlength=len(days)); keep = cnts > 0; sums, cnts = sums[keep], cnts[keep]
    bs = []
    for _ in range(2000):
        k = rng.integers(0, len(sums), len(sums)); bs.append(sums[k].sum() / cnts[k].sum())
    yy = pd.Series(x).groupby(year[ix]).mean()
    r = {"n": int(len(ix)), "days": int(len(sums)), "tickers": int(len(np.unique(tk[ix]))), "mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3),
         "CI95": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)], "equal_per_day": round(float((sums / cnts).mean()), 3),
         "years_positive": f"{int((yy > 0).sum())}/{len(yy)}", "max_year_share_of_n_%": round(100 * float(pd.Series(year[ix]).value_counts(normalize=True).iloc[0]), 1)}
    for e_, (a, b_) in ERAS.items():
        m = (year[ix] >= a) & (year[ix] <= b_); r[e_] = [int(m.sum()), round(float(x[m].mean()), 3) if m.any() else None]
    return r


def diff(arm, ctl, v=M2):
    ia, ic = np.flatnonzero(arm), np.flatnonzero(ctl); L = len(days)
    sa = np.bincount(dcode[ia], weights=v[ia], minlength=L); na = np.bincount(dcode[ia], minlength=L)
    sc = np.bincount(dcode[ic], weights=v[ic], minlength=L); nc = np.bincount(dcode[ic], minlength=L)
    keep = (na + nc) > 0; sa, na, sc, nc = sa[keep], na[keep], sc[keep], nc[keep]
    pt = sa.sum() / na.sum() - sc.sum() / nc.sum(); bs = []
    for _ in range(2000):
        k = rng.integers(0, len(sa), len(sa))
        if na[k].sum() == 0: continue
        bs.append(sa[k].sum() / na[k].sum() - sc[k].sum() / nc[k].sum())
    r = {"diff": round(float(pt), 3), "CI95": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)]}
    for e_, (a, b_) in ERAS.items():
        ma = (year[ia] >= a) & (year[ia] <= b_); mc = (year[ic] >= a) & (year[ic] <= b_)
        r[e_] = round(float(v[ia][ma].mean() - v[ic][mc].mean()), 3) if ma.any() and mc.any() else None
    ya = pd.Series(v[ia]).groupby(year[ia]).mean(); yc = pd.Series(v[ic]).groupby(year[ic]).mean(); dy = (ya - yc).dropna()
    r["years_positive"] = f"{int((dy > 0).sum())}/{len(dy)}"; r["by_year"] = {int(k): round(float(x), 2) for k, x in dy.items()}
    # same day x band x ATR-quintile cells (A2 is already cell-adjusted; this is the paired check on M)
    return r


def block(name, uni):
    arm = okr & uni & m34; ctl = okr & uni & ~m34
    o = {"arm_L43_then_L34": {"M": stats(arm), "A2": stats(arm, A2), "raw_%": stats(arm, R2), "win_%": round(100 * float((R2[arm] > 0).mean()), 1)},
         "control_L43_no_L34_next": {"M": stats(ctl), "A2": stats(ctl, A2), "raw_%": stats(ctl, R2), "win_%": round(100 * float((R2[ctl] > 0).mean()), 1)},
         "arm_minus_control": {"M": diff(arm, ctl), "A2": diff(arm, ctl, A2)},
         "share_followed_by_L34_%": round(100 * float(arm.sum() / max(1, (arm | ctl).sum())), 2),
         "arm_by_price_band_A2": {b: stats(arm & (band == i), A2) for i, b in enumerate(("<21", "21-89", ">=89")) if (arm & (band == i)).sum() >= 50},
         "arm_top20_tickers_removed_M": None}
    ia = np.flatnonzero(arm); top = pd.Series(M2[ia]).groupby(tk[ia]).sum().sort_values(ascending=False).index[:20]
    o["arm_top20_tickers_removed_M"] = round(float(M2[ia][~np.isin(tk[ia], top)].mean()), 3)
    log(name, "arm", int(arm.sum()), "control", int(ctl.sum()))
    return o


OUT = {"ALL_L43": block("ALL", p43), "L43_at_11bar_closing_low": block("LOW", p43 & plow),
       "reference": {"L34_any_bar_M": stats(okr & m34), "L34_any_bar_A2": stats(okr & m34, A2), "all_ok_rows_A2_mean": round(float(A2[okr].mean()), 3)}}
json.dump(OUT, open(f"{H}/first_test3.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)); log("done")
