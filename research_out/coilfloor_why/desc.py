"""COILFLOOR_WHY_DESC — descriptive, not sealed. User 2026-11-28 "ki, gavagrdzelot Coil-Floor zonebit": inside 🧊Coil-Floor
fires, what separates the zones that rose? Candidate discriminators fixed BEFORE outcomes (meaning-based, all known at the close
of the fire bar), every bucket reported, none selected:
  base_age  consecutive days (to t−1) with the prior-25-bar range ≤ 35 %   (<10 / 10-29 / 30-59 / ≥60)
  tight     prior-25-bar range                                           (≤15 / 15-25 / 25-35 %)
  voldry    mean volume t−9..t ÷ mean volume t−59..t−10                    (quintiles cut on 2004-12 fires)
  fire_n    Coil-Floor fires of the same chain in the prior 25 bars       (0 = first fire / 1-2 / ≥3)
  rs_age    days close/SPY has been above its EMA200 (SPY-relative proxy; the fire itself needs sector RS intact)  (0 / 1-20 / 21-60 / >60)
  mkt       SPY close > SPY EMA200 at t
  sector    data/sector_map.json (symbol)
  band      <21 / 21-89 / ≥89
Fires: 2004-21 research_out/edge_hist_v1/fires.parquet ('🧊Coil-Floor', hist series ids); 2022-26 data/brain_edge_fires.parquet
('🧊CF'). Liquid-500 only. M20 / M60 = h20 / h60 − same-day L500 mean (entry next open); day-means; windows 04-12 / 13-21 / 22-26."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2003-06-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c)); vol = Bf.volume.to_numpy(float)
ent = o[np.minimum(np.arange(n) + 1, n - 1)]; idx = np.arange(n)
def hz(k):
    j = idx + k; g = j < bk.ends_of; x = np.full(n, np.nan); x[g] = (c[j[g]] / ent[g] - 1) * 100; return x
H20, H60 = hz(20), hz(60)
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
def dm_(y):
    k = L500 & np.isfinite(y); return y - pd.Series(y[k]).groupby(D[k]).mean().reindex(D).to_numpy()
M20, M60 = dm_(H20), dm_(H60)
# fires
CF = np.zeros(n, bool)
F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); F = F[(F.setup == "🧊Coil-Floor") & (F.d <= "2021-12-31")]
r = bk.rows_of("series", F.ticker.to_numpy(), F.d.astype(str).to_numpy()); CF[r[r >= 0]] = True; log("hist fires", len(F), "match", round((r >= 0).mean(), 3))
P_ = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); P_ = P_[P_.codes.astype(str).str.contains("🧊CF") & (P_.d >= "2022-01-01")]
r = bk.rows_of("sym", P_.ticker.to_numpy(), P_.d.astype(str).to_numpy()); CF[r[r >= 0]] = True; log("prod fires", len(P_), "match", round((r >= 0).mean(), 3))
# features
G = lambda s: pd.Series(s).groupby(tk)
hi25 = G(h).transform(lambda s: s.rolling(25, min_periods=25).max().shift(1)).to_numpy()
lo25 = G(l).transform(lambda s: s.rolling(25, min_periods=25).min().shift(1)).to_numpy()
RNG = hi25 / lo25 - 1
def runlen(b):
    b = pd.Series(b.astype(int)); grp = (b != b.groupby(tk).shift()).cumsum()
    return (b.groupby([tk, grp]).cumsum() * b).to_numpy()
ok1 = np.r_[False, tk[1:] == tk[:-1]]
inrng = np.nan_to_num(RNG, nan=9) <= 0.35
base_age = np.where(ok1, np.r_[0, runlen(inrng)[:-1]], 0)
v10 = G(vol).transform(lambda s: s.rolling(10, min_periods=10).mean()).to_numpy()
v50p = G(vol).transform(lambda s: s.shift(10).rolling(50, min_periods=40).mean()).to_numpy()
VDRY = v10 / v50p
cfp = G(CF.astype(float)).transform(lambda s: s.shift(1).rolling(25, min_periods=1).sum()).to_numpy()
con = duckdb.connect()
spy = pd.concat([con.execute("select cast(date as varchar) d, close from '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb'.bars where ticker='SPY' and date<='2021-12-31'").fetchdf()
                 if False else pd.DataFrame()])
import studio.paths as P
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS hh (READ_ONLY)"); con.execute(f"ATTACH '{P.ANALYTICS_DB}' AS ap (READ_ONLY)")
S = con.execute("select cast(date as varchar) d, any_value(close) close from hh.bars where ticker='SPY' group by 1 union all select cast(date as varchar) d, any_value(close) from ap.bars where ticker='SPY' and date >= '2022-01-01' group by 1").fetchdf()
S = S.drop_duplicates("d").sort_values("d").set_index("d").close
log("SPY bars", len(S), S.index.min(), S.index.max())
spyc = S.reindex(D).to_numpy(float)
mkt_up = (S > S.ewm(span=200, adjust=False).mean()).reindex(D).to_numpy()
rsr = pd.Series(c / spyc); rse = rsr.groupby(tk).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=150).mean())
rs_age = runlen((rsr > rse).fillna(False).to_numpy())
sec = pd.Series(Bf.sym.to_numpy()).map(json.load(open(f"{ROOT}/data/sector_map.json"))).fillna("").replace("", "?").to_numpy()
yr = D.astype("U4").astype(int)
EV = CF & L500 & np.isfinite(M20) & (yr >= 2004)
q = np.nanquantile(VDRY[EV & (yr <= 2012)], [0.2, 0.4, 0.6, 0.8])
log("fires L500", int(EV.sum()), "voldry quintile cuts (2004-12)", np.round(q, 2))
WIN = {"04-12": (2004, 2012), "13-21": (2013, 2021), "22-26": (2022, 2026)}
def cell(m):
    out = {}
    for w, (a, b) in WIN.items():
        r = np.flatnonzero(EV & m & (yr >= a) & (yr <= b))
        if len(r) < 60: out[w] = None; continue
        d20 = pd.Series(M20[r]).groupby(D[r]).mean(); r6 = r[np.isfinite(M60[r])]
        d60 = pd.Series(M60[r6]).groupby(D[r6]).mean() if len(r6) else pd.Series([np.nan])
        out[w] = (int(len(r)), round(float(d20.mean()), 2), round(float(d60.mean()), 2), round(float(np.nanmean(bk.A2[r])), 2))
    return out
def B(name, arr, edges, labels):
    return {f"{name} {lab}": (arr >= lo) & (arr < hi_) for lab, lo, hi_ in zip(labels, edges[:-1], edges[1:])}
groups = {
 "ALL": {"all Coil-Floor (L500)": np.ones(n, bool)},
 "base_age": B("base_age", base_age, [0, 10, 30, 60, 1e9], ["<10", "10-29", "30-59", "≥60"]),
 "tight": B("range25", RNG, [0, .15, .25, .3501], ["≤15%", "15-25%", "25-35%"]),
 "voldry": B("vol10/vol50", VDRY, [0, *q, 1e9], ["Q1 driest", "Q2", "Q3", "Q4", "Q5 heaviest"]),
 "fire_n": {"first fire in 25 bars": cfp == 0, "1-2 earlier fires": (cfp >= 1) & (cfp <= 2), "≥3 earlier fires": cfp >= 3},
 "rs_age": B("RS-vs-SPY age", rs_age, [0, 1, 21, 61, 1e9], ["0 (below)", "1-20", "21-60", ">60"]),
 "mkt": {"SPY > EMA200": mkt_up == True, "SPY < EMA200": mkt_up == False},
 "band": B("price", c, [0, 21, 89, 1e12], ["<21", "21-89", "≥89"]),
 "sector": {f"sector {s}": sec == s for s in sorted(set(sec[EV]))},
}
res = {}
for gname, arms in groups.items():
    print(f"\n== {gname} ==   (n, M20 day-mean, M60 day-mean, A2) per window")
    for k, m in arms.items():
        x = cell(m); res[k] = x
        print(f"  {k:28s} " + " | ".join(f"{w}: " + (f"n={v[0]:6d} M20 {v[1]:+.2f} M60 {v[2]:+.2f} A2 {v[3]:+.2f}" if v else "—") for w, v in x.items()))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
log("end")
