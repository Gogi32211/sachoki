"""COILFLOOR_AGE_V1 — sealed test. usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/coilfloor_age_v1/test.py <seal16> > research_out/coilfloor_age_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v3, day_bound, ERAS
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; BAR = 0.19
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2003-06-02", last=WIN["HOLDOUT"][1]); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c))
ent = o[np.minimum(np.arange(n) + 1, n - 1)]; idx = np.arange(n)
j_ = idx + 20; g_ = j_ < bk.ends_of; H20 = np.full(n, np.nan); H20[g_] = (c[j_[g_]] / ent[g_] - 1) * 100; H20[~bk.ok] = np.nan
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
import studio.paths as P
SP = set(duckdb.connect(P.ANALYTICS_DB, read_only=True).execute("select distinct ticker from bars where universe='sp500' and date >= '2026-11-01'").fetchdf().ticker)
inSP = pd.Series(Bf.sym.to_numpy()).isin(SP).to_numpy()
TEST = bk.ok & ~L500 & ~inSP & np.isfinite(H20) & (D >= "2004-01-02")
log("TEST rows", int(TEST.sum()), "tickers", len(np.unique(tk[TEST])), "| SP symbols", len(SP))
# ── fires ──
CF = np.zeros(n, bool)
F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); F = F[(F.setup == "🧊Coil-Floor") & (F.d.astype(str) <= "2021-09-30")]
assert not F.duplicated(["ticker", "d"]).any()
r = bk.rows_of("series", F.ticker.to_numpy(), F.d.astype(str).to_numpy()); CF[r[r >= 0]] = True; log("hist fires", len(F), "match", round(float((r >= 0).mean()), 4))
Pf = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); Pf = Pf[Pf.codes.astype(str).str.contains("🧊CF") & (Pf.d.astype(str) >= "2021-10-01")]
assert not Pf.duplicated(["ticker", "d"]).any()
r = bk.rows_of("sym", Pf.ticker.to_numpy(), Pf.d.astype(str).to_numpy()); CF[r[r >= 0]] = True; log("prod fires", len(Pf), "match", round(float((r >= 0).mean()), 4))
CFT = CF & TEST; log("CF in TEST", int(CFT.sum()), "tickers", len(np.unique(tk[CFT])))
# ── features (all known at the close of t) ──
G = lambda s: pd.Series(s).groupby(tk)
hi25 = G(h).transform(lambda s: s.rolling(25, min_periods=25).max().shift(1)).to_numpy()
lo25 = G(l).transform(lambda s: s.rolling(25, min_periods=25).min().shift(1)).to_numpy()
RNG = hi25 / lo25 - 1
def runlen(b):
    b = pd.Series(b.astype(int)); grp = (b != b.groupby(tk).shift()).cumsum()
    return (b.groupby([tk, grp]).cumsum() * b).to_numpy()
ok1 = np.r_[False, tk[1:] == tk[:-1]]
zage = np.where(ok1, np.r_[0, runlen(np.nan_to_num(RNG, nan=9) <= 0.35)[:-1]], 0)
con = duckdb.connect()
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS hh (READ_ONLY)"); con.execute(f"ATTACH '{P.ANALYTICS_DB}' AS ap (READ_ONLY)")
S = con.execute("select cast(date as varchar) d, any_value(close) cl from hh.bars where ticker='SPY' and date <= '2021-12-31' group by 1 union all "
                "select cast(date as varchar) d, any_value(close) cl from ap.bars where ticker='SPY' and date >= '2022-01-01' group by 1").fetchdf()
S = S.drop_duplicates("d").sort_values("d").set_index("d").cl; log("SPY", len(S), S.index.min(), S.index.max())
UP = (S > S.ewm(span=200, adjust=False).mean()).reindex(D).fillna(False).to_numpy(bool)
DOWN = (S <= S.ewm(span=200, adjust=False).mean()).reindex(D).fillna(False).to_numpy(bool)
rsr = pd.Series(c / S.reindex(D).to_numpy(float)); rse = rsr.groupby(tk).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=150).mean())
rs_age = runlen((rsr > rse).fillna(False).to_numpy())
YOUNG = (zage >= 10) & (zage <= 59); OLD = zage >= 60; RSH = rs_age > 60; RSB = rs_age == 0
log("CF∧TEST shares: YOUNG", round(float(YOUNG[CFT].mean()), 3), "OLD", round(float(OLD[CFT].mean()), 3), "UP", round(float(UP[CFT].mean()), 3),
    "RS_HELD", round(float(RSH[CFT].mean()), 3), "RS_BELOW", round(float(RSB[CFT].mean()), 3))
# ── measures ──
def vs_sameday(arm, comp):
    s = pd.Series(H20[comp]).groupby(D[comp]).mean(); return H20 - s.reindex(D).to_numpy()
def vs_market(arm):
    b = TEST & ~arm; s = pd.Series(H20[b]).groupby(D[b]).mean(); return H20 - s.reindex(D).to_numpy()
A1 = CFT & YOUNG; PC1 = vs_sameday(A1, CFT & OLD)
A3 = CFT & RSH; PC3 = vs_sameday(A3, CFT & RSB)
MCF = vs_market(CFT)
AU, AD = CFT & UP, CFT & DOWN
def wmask(w):
    m = np.zeros(n, bool); ix = np.flatnonzero(TEST); m[ix] = bk.in_window(ix, *WIN[w]); return m
WM = {w: wmask(w) for w in WIN}; HIST = WM["MINE"] | WM["VERIFY"]
def desc(rows, x):
    rows = rows[np.isfinite(x[rows])]
    if len(rows) < 20: return {"n": int(len(rows))}
    pb = np.where(c[rows] < 21, "<21", np.where(c[rows] < 89, "21-89", ">=89"))
    top = pd.Series(x[rows], index=tk[rows]).groupby(level=0).sum().sort_values(ascending=False)
    return {"n": int(len(rows)), "days": int(len(np.unique(D[rows]))), "tickers": int(len(np.unique(tk[rows]))),
            "mean": round(float(x[rows].mean()), 3), "median": round(float(np.median(x[rows])), 3),
            "day_mean": round(float(pd.Series(x[rows]).groupby(D[rows]).mean().mean()), 3),
            "raw": round(float(H20[rows].mean()), 3), "raw_median": round(float(np.median(H20[rows])), 3), "up": round(float((H20[rows] > 0).mean() * 100), 1),
            "A2": round(float(np.nanmean(bk.A2[rows])), 3), "top20_out": round(float(x[rows][~np.isin(tk[rows], top.index[:20])].mean()), 3),
            "bands": {k: [round(float(x[rows][pb == k].mean()), 3), int((pb == k).sum())] for k in ("<21", "21-89", ">=89") if (pb == k).sum() >= 10}}
def diff_block(ru, rd, alpha, side=1, mb=20, nb=5000, seed=20261124):
    """stationary block bootstrap over the union calendar of event days; statistic = mean M(UP fires) − mean M(DOWN fires)."""
    du, dd = D[ru], D[rd]; days = np.unique(np.r_[du, dd]); iu = np.searchsorted(days, du); idd = np.searchsorted(days, dd); m = len(days)
    su = np.bincount(iu, MCF[ru], m); wu = np.bincount(iu, None, m).astype(float); sd = np.bincount(idd, MCF[rd], m); wd = np.bincount(idd, None, m).astype(float)
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        ix = np.empty(m, np.int64); i = 0
        while i < m:
            st = rng.integers(m); L = rng.geometric(1 / mb); k = min(L, m - i); ix[i:i + k] = (st + np.arange(k)) % m; i += k
        a, bb = wu[ix].sum(), wd[ix].sum()
        out[b] = (su[ix].sum() / a if a else np.nan) - (sd[ix].sum() / bb if bb else np.nan)
    return float(np.nanpercentile(out, 100 * alpha if side > 0 else 100 * (1 - alpha)))
res = {"seal": SEAL, "tests": {}}
for hname, arm, x in (("H1", A1, PC1), ("H3", A3, PC3)):
    out = {w: desc(np.flatnonzero(arm & WM[w]), x) for w in WIN}
    cov = {w: round(float(np.isfinite(x[arm & WM[w]]).mean()), 3) if (arm & WM[w]).any() else None for w in WIN}
    mine = out["MINE"].get("mean"); stop = mine is None or mine < FT
    rows = np.flatnonzero(arm & HIST); rows = rows[np.isfinite(x[rows])]
    v = verdict_v3(H20[rows], x[rows], D[rows], tk[rows], ALPHA, side=1, a2=bk.A2[rows]); ver = out["VERIFY"].get("mean")
    final = "STOP (first test)" if stop else (v["verdict"] if (ver is not None and ver > 0) or v["verdict"].startswith("NULL") else "NULL (VERIFY on the wrong side)")
    vs_mkt = {w: desc(np.flatnonzero(arm & WM[w]), vs_market(arm)) for w in WIN}
    out.update({"coverage_sameday": cov, "first_test_STOP": bool(stop), "pooled": v, "arm_vs_market": vs_mkt, "VERDICT": final})
    res["tests"][hname] = out; log(hname, "MINE", mine, "VERIFY", ver, "pooled", v.get("mkt_mean"), "bb", v.get("block_bound"), "db", v.get("day_bound"),
                                   "yrs", v.get("years_sign"), "share", v.get("max_year_share"), "→", final)
# H2
out = {}
for w in WIN:
    ru = np.flatnonzero(AU & WM[w]); rd = np.flatnonzero(AD & WM[w])
    ru, rd = ru[np.isfinite(MCF[ru])], rd[np.isfinite(MCF[rd])]
    out[w] = {"UP": desc(ru, MCF), "DOWN": desc(rd, MCF), "diff": round(float(MCF[ru].mean() - MCF[rd].mean()), 3) if len(ru) and len(rd) else None}
ru = np.flatnonzero(AU & HIST); rd = np.flatnonzero(AD & HIST); ru, rd = ru[np.isfinite(MCF[ru])], rd[np.isfinite(MCF[rd])]
pooled = float(MCF[ru].mean() - MCF[rd].mean()); bb = diff_block(ru, rd, ALPHA); bb05 = diff_block(ru, rd, 0.05)
yrs = pd.Series(MCF[ru]).groupby(D[ru].astype("U4")).mean().sub(pd.Series(MCF[rd]).groupby(D[rd].astype("U4")).mean()).dropna()
mine = out["MINE"]["diff"]; ver = out["VERIFY"]["diff"]; stop = mine is None or mine < FT
okn = min(len(np.unique(D[ru])), len(np.unique(D[rd]))) >= 200 and min(len(np.unique(tk[ru])), len(np.unique(tk[rd]))) >= 100
v = "SUPPORTED" if (pooled >= BAR and bb > 0 and okn) else ("WEAK" if pooled >= BAR / 2 and bb05 > 0 else "NULL")
final = "STOP (first test)" if stop else (v if (ver is not None and ver > 0) or v == "NULL" else "NULL (VERIFY on the wrong side)")
out.update({"pooled_diff": round(pooled, 3), "block_bound": round(bb, 3), "block_bound_05": round(bb05, 3), "years_sign": f"{int((yrs > 0).sum())}/{len(yrs)}",
            "first_test_STOP": bool(stop), "VERDICT": final})
res["tests"]["H2"] = out; log("H2", "MINE", mine, "VERIFY", ver, "pooled", round(pooled, 3), "bb", round(bb, 3), "bb05", round(bb05, 3), "yrs", out["years_sign"], "→", final)
# ── descriptive ──
D_ = {"CF vs market": {w: desc(np.flatnonzero(CFT & WM[w]), MCF) for w in WIN}}
for lab, lo, hi_ in (("<10", 0, 9), ("10-29", 10, 29), ("30-59", 30, 59), (">=60", 60, 10**9)):
    a = CFT & (zage >= lo) & (zage <= hi_); D_[f"zone age {lab} vs market"] = {w: desc(np.flatnonzero(a & WM[w]), vs_market(a)) for w in WIN}
for k, vv in D_.items(): log(k, {w: (x.get("n"), x.get("mean"), x.get("median"), x.get("A2")) for w, x in vv.items()})
res["descriptive"] = D_
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
