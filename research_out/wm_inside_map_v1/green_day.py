"""WM_INSIDE_MAP_V1 follow-up — descriptive (user 2026-12-14: "1D-ze dadebiti santeli unda iyos!!!"). The user's picture: the weekly AND the
monthly code are stamped on the same bar (the last market day of the week is also the last of the month) and the DAILY candle is green.
Question: on such bars, does a green daily candle (close > open) do better than a red one — and more so than on ordinary days?
Book21 2004-01-02..2026-10-28, ok rows; outcome at the bar (entry next open, Book exit): M = market excess %, A2 = excess vs date x price band
x ATR quintile; also the plain 20-bar forward return minus the same day's mean. Day-cluster bootstrap. Reading stated before the run: the
picture has something if green - red on W+M bars is >= +0.19 (M), its CI is above 0, and it is larger than the same contrast on ordinary days.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/wm_inside_map_v1/green_day.py"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; M2 = bk.market_excess(); A2 = bk.A2; o, c = bk.o, bk.c; D = bk.D
idx = np.arange(n); sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n])); ends = bk.ends_of
dcode, days = pd.factorize(pd.Series(D), sort=True); dts = pd.to_datetime(pd.Series(days).astype(str)); ND = len(days)
iso = dts.dt.isocalendar(); wk = iso.year.to_numpy().astype(np.int64) * 100 + iso.week.to_numpy(); mo = dts.dt.year.to_numpy() * 100 + dts.dt.month.to_numpy()
wk_end = np.r_[wk[1:] != wk[:-1], False]; mo_end = np.r_[mo[1:] != mo[:-1], False]
year = dts.dt.year.to_numpy()[dcode]; era = np.where(year <= 2012, 0, np.where(year <= 2021, 1, 2)); ERA = ["2004-12", "2013-21", "2022-26"]
green = c > o; red = c < o
sma200 = pd.Series(c).rolling(200, min_periods=200).mean().to_numpy(); up = (idx - sof >= 200) & (c > sma200)
f20 = np.full(n, np.nan); j = idx + 20; okj = j < ends; f20[okj] = (c[j[okj]] / c[okj] - 1) * 100
ok = bk.ok & np.isfinite(M2) & np.isfinite(A2)
dm = pd.Series(np.where(ok & np.isfinite(f20), f20, np.nan)).groupby(dcode).transform("mean").to_numpy(); F20 = f20 - dm   # 20-bar return minus the day's mean
rng = np.random.default_rng(20261214)


def contrast(dmask, extra=None, v=M2):
    base = ok & dmask[dcode] & np.isfinite(v)
    if extra is not None: base = base & extra
    a, b = base & green, base & red
    sa = np.bincount(dcode[a], weights=v[a], minlength=ND); na = np.bincount(dcode[a], minlength=ND)
    sb = np.bincount(dcode[b], weights=v[b], minlength=ND); nb = np.bincount(dcode[b], minlength=ND)
    kk = np.flatnonzero((na > 0) & (nb > 0)); sa, na, sb, nb = sa[kk], na[kk], sb[kk], nb[kk]
    bs = []
    for _ in range(2000):
        k = rng.integers(0, len(kk), len(kk)); bs.append(sa[k].sum() / na[k].sum() - sb[k].sum() / nb[k].sum())
    r = {"days": int(len(kk)), "n_green": int(a.sum()), "n_red": int(b.sum()), "green": round(float(v[a].mean()), 3), "red": round(float(v[b].mean()), 3),
         "green_minus_red": round(float(v[a].mean() - v[b].mean()), 3), "CI95": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)],
         "by_era": {ERA[i]: round(float(v[a & (era == i)].mean() - v[b & (era == i)].mean()), 3) for i in range(3)}}
    per_day = sa / na - sb / nb; r["days_green_better_%"] = round(100 * float((per_day > 0).mean()), 1)
    return r


both = wk_end & mo_end; ordinary = ~wk_end & ~mo_end
print("W+M stamp days", int(both.sum()), "| month-end days", int(mo_end.sum()), "| week-end days", int(wk_end.sum()), "| all days", ND)
OUT = {"days": {"W+M on one bar": int(both.sum()), "month-end": int(mo_end.sum()), "week-end": int(wk_end.sum()), "all": ND}}
for name, dmask in (("W+M on one bar", both), ("month-end, not week-end", mo_end & ~wk_end), ("week-end, not month-end", wk_end & ~mo_end), ("ordinary days", ordinary)):
    OUT[name] = {"M": contrast(dmask), "A2": contrast(dmask, v=A2), "fwd20_excess": contrast(dmask, v=F20),
                 "M_in_uptrend(c>SMA200)": contrast(dmask, extra=up)}
    print(name, json.dumps(OUT[name], ensure_ascii=False))
json.dump(OUT, open(f"{H}/green_day.json", "w"), indent=1, ensure_ascii=False)
