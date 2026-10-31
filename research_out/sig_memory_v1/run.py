"""SIG_MEMORY_V1 — the sealed run (SPEC.md, 5e9d9e8). One run."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
from scipy.stats import spearmanr
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21                                                          # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
ALPHA = 0.05 / 2
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c
log("Book21 eligible", int(b.ok.sum()))
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{APP}/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,''), '') code, vol_bucket vb, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-12-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1)""").fetchdf()
fi = b.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
shp = k & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - h[j] / l[j]) < 1e-3)
CODE = np.full(n, "", dtype=object); CODE[fi[shp]] = X.code.to_numpy()[shp]; CODE = CODE.astype("U4")
VB = np.full(n, "", dtype=object); VB[fi[shp]] = X.vb.fillna("").to_numpy()[shp]; VB = VB.astype("U3"); del X
S = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='SPY' AND date<='2021-12-31'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
P = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM p.bars WHERE ticker='SPY'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf()
con.close()
ov = S.merge(P, on="d", suffixes=("_h", "_p")); scale = float((ov.close_h / ov.close_p).median())
spy = pd.concat([S.set_index("d").close, (P[P.d >= "2022-01-01"].set_index("d").close * scale)]).sort_index()
G = pd.Series(tk); ratio = c / pd.Series(D).map(spy).to_numpy(float)
ema = pd.Series(ratio).groupby(G).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=120).mean()).to_numpy()
RSk = np.isfinite(ema) & np.isfinite(ratio)
rsi = b.rsi.astype(float); tp = pd.Series((h + l + c) / 3.0)
sma = tp.groupby(G).transform(lambda s: s.rolling(20, min_periods=20).mean())
md = (tp - sma).abs().groupby(G).transform(lambda s: s.rolling(20, min_periods=20).mean())
cci = ((tp - sma) / (0.015 * md.replace(0, 1e-10))).to_numpy()
sp = np.r_[False, tk[1:] == tk[:-1]]; pc = np.where(sp, np.r_[np.nan, c[:-1]], np.nan); gap = o / pc - 1
U = b.ok & np.isfinite(A2)
log("features done")

SIG = {}
for cd in "T1 T1G T2 T2G T3 T4 T5 T6 T9 T10 T11 T12 Z1 Z1G Z2 Z2G Z3 Z4 Z5 Z6 Z7 Z9 Z10 Z11 Z12".split():
    SIG[cd] = CODE == cd
for lo_, hi_ in ((0, 30), (30, 40), (40, 50), (50, 60), (60, 70), (70, 101)):
    SIG[f"RSI{lo_}-{hi_}"] = (rsi >= lo_) & (rsi < hi_)
for lo_, hi_ in ((-1e9, -200), (-200, -100), (-100, 0), (0, 100), (100, 200), (200, 1e9)):
    SIG[f"CCI{lo_:.0f}..{hi_:.0f}"] = (cci >= lo_) & (cci < hi_)
SIG["RS+"] = RSk & (ratio > ema); SIG["RS-"] = RSk & (ratio <= ema)
for v in ("W", "L", "N", "B", "VB"):
    SIG[f"vol_{v}"] = VB == v
for nm, lo_, hi_ in (("gap<-2", -9, -0.02), ("gap-2..-0.5", -0.02, -0.005), ("gap±0.5", -0.005, 0.005), ("gap+0.5..+2", 0.005, 0.02), ("gap>+2", 0.02, 9)):
    SIG[nm] = (gap >= lo_) & (gap < hi_)
for bnd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89")):
    SIG[bl] = b.band == bnd
assert len(SIG) == 52, len(SIG)

# monthly sums / counts per signal
MON = pd.PeriodIndex(D, freq="M"); months = pd.period_range("2004-01", "2026-10", freq="M"); mi = (MON - months[0]).map(lambda x: x.n).to_numpy() if False else np.array([(p.year - 2004) * 12 + p.month - 1 for p in MON])
NM = len(months); names = list(SIG)
SUM = np.zeros((len(names), NM)); CNT = np.zeros((len(names), NM))
for si, nm in enumerate(names):
    m = U & SIG[nm]
    SUM[si] = np.bincount(mi[m], A2[m], NM); CNT[si] = np.bincount(mi[m], None, NM)
log("monthly table", SUM.shape, "events per signal (median)", float(np.median(CNT.sum(1))))
del SIG
cs, cc = np.cumsum(SUM, 1), np.cumsum(CNT, 1)
win_sum = lambda a, z: (cs[:, z] - (cs[:, a - 1] if a > 0 else 0))        # inclusive months a..z
win_cnt = lambda a, z: (cc[:, z] - (cc[:, a - 1] if a > 0 else 0))
ERA = lambda p: "2004-12" if p.year <= 2012 else ("2013-21" if p.year <= 2021 else "2022-26")
last_m = int(np.where(months == pd.Period("2026-07", "M"))[0][0])
rng = np.random.default_rng(20261124)


def boot_mean_lb(x, alpha, nb=5000, mb=12):
    N = len(x); out = np.empty(nb)
    for i in range(nb):
        ii = np.empty(N, np.int64); q = 0
        while q < N:
            s0 = rng.integers(N); L_ = rng.geometric(1 / mb); kk = min(L_, N - q); ii[q:q + kk] = (s0 + np.arange(kk)) % N; q += kk
        out[i] = x[ii].mean()
    return float(np.percentile(out, 100 * alpha))


res = {"spec": "SPEC.md (5e9d9e8)", "protocol": b.protocol, "signals": names, "events_per_signal": dict(zip(names, CNT.sum(1).astype(int).tolist())), "tests": {}}
for hname, L in (("H1_L6", 6), ("H2_L12", 12)):
    ics, spreads, mlist, plac = [], [], [], []
    for m in range(3 + L, last_m + 1):
        a, z = m - 3 - L, m - 4
        ts, tc = win_sum(a, z), win_cnt(a, z); fs, fc = win_sum(m, m + 2), win_cnt(m, m + 2)
        ok = (tc >= 100) & (fc >= 100)
        if ok.sum() < 20: continue
        tr = ts[ok] / tc[ok]; fw = fs[ok] / fc[ok]
        ics.append(spearmanr(tr, fw).correlation); mlist.append(months[m])
        q = np.quantile(tr, [0.2, 0.8]); spreads.append(fw[tr >= q[1]].mean() - fw[tr <= q[0]].mean())
        pp = []
        for _ in range(500):
            sh = rng.permutation(tr); pp.append(fw[sh >= q[1]].mean() - fw[sh <= q[0]].mean())
        plac.append(pp)
    ics = np.array(ics); spreads = np.array(spreads); plac = np.array(plac)          # months × perms
    plac_mean = plac.mean(0); p95 = float(np.percentile(plac_mean, 95))
    eras = pd.Series([ERA(p) for p in mlist])
    era_ic = {e: round(float(ics[eras == e].mean()), 4) for e in ("2004-12", "2013-21", "2022-26")}
    era_sp = {e: round(float(spreads[eras == e].mean()), 3) for e in ("2004-12", "2013-21", "2022-26")}
    mean_ic = float(ics.mean()); lb = boot_mean_lb(ics, ALPHA)
    stop = mean_ic <= 0.03 or sum(v < 0 for v in era_ic.values()) >= 2
    sup = (not stop) and mean_ic >= 0.05 and lb > 0 and all(v > 0 for v in era_ic.values()) and spreads.mean() >= 0.3 and spreads.mean() > p95
    yr = pd.Series(ics).groupby([p.year for p in mlist]).mean()
    r = {"months": len(ics), "mean_IC": round(mean_ic, 4), "IC_lower_bound": round(lb, 4), "hit_rate": round(float((ics > 0).mean()), 3),
         "era_IC": era_ic, "spread_top_bottom_pp": round(float(spreads.mean()), 3), "era_spread": era_sp,
         "placebo_spread_mean": round(float(plac_mean.mean()), 3), "placebo_spread_p95": round(p95, 3),
         "yearly_IC": {int(k_): round(float(v), 3) for k_, v in yr.items()}, "STOP": bool(stop),
         "verdict": "SUPPORTED" if sup else ("WEAK" if (mean_ic >= 0.03 and lb > 0) else "NULL")}
    res["tests"][hname] = r
    log(hname, r["verdict"], "IC", r["mean_IC"], "lb", r["IC_lower_bound"], "eras", era_ic, "spread", r["spread_top_bottom_pp"], "p95", r["placebo_spread_p95"])

# descriptive: each signal's own quarterly persistence (lag-1 autocorrelation of quarterly pooled A2, quarters with >= 100 events)
QS = SUM.reshape(len(names), -1, 3) if NM % 3 == 0 else SUM[:, :NM - NM % 3].reshape(len(names), -1, 3)
QC = CNT[:, :QS.shape[1] * 3].reshape(len(names), -1, 3)
qa = QS.sum(2) / np.where(QC.sum(2) >= 100, QC.sum(2), np.nan)
ac = {}
for si, nm in enumerate(names):
    x = pd.Series(qa[si]); ac[nm] = round(float(x.autocorr(1)), 3) if x.notna().sum() > 20 else None
res["own_quarterly_autocorr"] = dict(sorted(ac.items(), key=lambda kv: -(kv[1] if kv[1] is not None else -9)))
res["signal_A2_by_era"] = {nm: {e: round(float(SUM[si, sel].sum() / max(CNT[si, sel].sum(), 1)), 3)
                                for e, sel in (("2004-12", slice(0, 108)), ("2013-21", slice(108, 216)), ("2022-26", slice(216, NM)))}
                           for si, nm in enumerate(names)}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
