"""BREADTH_EFFECTIVE_V1 — descriptive illustration (user 2026-12-14: "es amixseni kargad" — why many Edge trades are few independent bets).
All Edge fires in the lake (EDGE:* 2004-21 hist, EDGEP:* 2022-26 prod; one trade per ticker-day), outcome = Book exit (raw % and market excess).
Effective number of independent bets N_eff = (sd / SE)^2 where SE of the mean is measured three ways: naive sd/sqrt(N), day-cluster bootstrap,
block bootstrap (20 and 60 consecutive market days — trades are held up to 60 bars, so neighbouring days share the same market path).
Also: how fires pile up on days, the same-day correlation of outcomes (ICC), and what 10 same-day positions are worth in independent bets.
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/breadth_effective_v1/breadth.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from analytics import paths  # noqa: E402

t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; M2 = bk.market_excess(); R2 = bk.R2; tk = bk.tk; D = bk.D
dcode, days = pd.factorize(pd.Series(D), sort=True); days = pd.Series(days).astype(str); ND = len(days); year = days.str[:4].astype(int).to_numpy()[dcode]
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
bm = np.zeros(NL, bool); used = 0
for j, nm in enumerate(names):
    if nm.startswith("EDGE:") or nm.startswith("EDGEP:"):
        bm[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])] = True; used += 1
fire = np.where(b2l >= 0, bm[np.maximum(b2l, 0)], False) & bk.ok & np.isfinite(R2) & np.isfinite(M2)
log("edge atoms", used, "fires (ticker-days)", int(fire.sum()))
ix = np.flatnonzero(fire); dd = dcode[ix]; N = len(ix)
cnt = np.bincount(dd, minlength=ND); fd = cnt[cnt > 0]; srt = np.sort(fd)[::-1]
rng = np.random.default_rng(20261214)


def se_cluster(x, block):
    s = np.bincount(dd, weights=x, minlength=ND); c_ = cnt.astype(float)
    g = np.arange(ND) // block; S = np.bincount(g, weights=s); C = np.bincount(g, weights=c_); kk = C > 0; S, C = S[kk], C[kk]; bs = []
    for _ in range(2000):
        k = rng.integers(0, len(S), len(S)); bs.append(S[k].sum() / C[k].sum())
    return float(np.std(bs))


def icc(x, g):
    df = pd.DataFrame({"x": x, "g": g}); gm = df.groupby("g").x.agg(["mean", "size"]); G = len(gm); Nn = len(df); mu = df.x.mean()
    ssb = float((gm["size"] * (gm["mean"] - mu) ** 2).sum()); ssw = float(((df.x - df.g.map(gm["mean"])) ** 2).sum())
    msb, msw = ssb / (G - 1), ssw / (Nn - G); m0 = (Nn - float((gm["size"] ** 2).sum()) / Nn) / (G - 1)
    return max(0.0, (msb - msw) / (msb + (m0 - 1) * msw))


OUT = {"fires_ticker_days": N, "years": "2004-2026", "per_year": round(N / 22.8), "market_days": ND, "days_with_a_fire_%": round(100 * float((cnt > 0).mean()), 1),
       "fires_per_fire_day": {"median": float(np.median(fd)), "mean": round(float(fd.mean()), 1), "p90": float(np.percentile(fd, 90)), "max": int(fd.max())},
       "share_of_fires_on_busiest_days_%": {"top 5 % of days": round(100 * float(srt[:max(1, len(srt) // 20)].sum() / N), 1), "top 10 %": round(100 * float(srt[:max(1, len(srt) // 10)].sum() / N), 1),
                                          "top 25 %": round(100 * float(srt[:max(1, len(srt) // 4)].sum() / N), 1)},
       "share_of_fires_on_days_with_>=50_fires_%": round(100 * float(fd[fd >= 50].sum() / N), 1)}
wk = (pd.to_datetime(days).dt.isocalendar().year.to_numpy().astype(np.int64) * 100 + pd.to_datetime(days).dt.isocalendar().week.to_numpy())[dd]
for nm, v in (("raw_%", R2), ("market_excess", M2)):
    x = v[ix]; sd = float(x.std()); r = {"mean": round(float(x.mean()), 3), "sd": round(sd, 2), "SE_naive": round(sd / np.sqrt(N), 4)}
    for lab, blk in (("day", 1), ("20-day block", 20), ("60-day block", 60)):
        se = se_cluster(x, blk); r[f"SE_{lab}"] = round(se, 4); r[f"N_eff_{lab}"] = int(round((sd / se) ** 2)); r[f"N_eff_{lab}_per_year"] = int(round((sd / se) ** 2 / 22.8))
    rho_d = icc(x, dd); rho_w = icc(x, wk)
    r["same_day_correlation"] = round(rho_d, 3); r["same_week_correlation"] = round(rho_w, 3)
    r["10_same_day_positions_=_independent_bets"] = round(1 / (0.1 + 0.9 * rho_d), 1); r["10_same_week_positions_=_independent_bets"] = round(1 / (0.1 + 0.9 * rho_w), 1)
    OUT[nm] = r
# by year: fires and day concentration
OUT["by_year_fires"] = {int(y): int(v) for y, v in pd.Series(1, index=year[ix]).groupby(level=0).sum().items()}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)); log("done")
