"""REGIME_SPLIT_V1 — sealed spec; VERIFY read once."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); S = os.path.dirname(H); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
F = pd.read_parquet(f"{S}/pdseq/frame.parquet")
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, close c FROM bars WHERE universe<>'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf()
SPY = a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); a.close()
g = B.groupby("ticker", sort=False); B["up"] = (g.c.transform(lambda s: s.ewm(span=50, adjust=False).mean()) > g.c.transform(lambda s: s.ewm(span=200, adjust=False).mean())).to_numpy()
SPY["spy_up"] = (SPY.close.ewm(span=50, adjust=False).mean() > SPY.close.ewm(span=200, adjust=False).mean()).to_numpy()
F = F.merge(B[["ticker", "d", "up"]], on=["ticker", "d"], how="left").merge(SPY[["d", "spy_up"]], on="d", how="left")
CODES = ["PU", "PUP", "PUU", "DU", "DUU", "DUP"]; BULL = {"PU", "PUP", "PUU"}
for k_ in CODES: F[k_] = (F.pd_bull.fillna("").str.contains(k_) if k_ in BULL else F.pd_bear.fillna("").str.contains(k_)).to_numpy()
d = F.d.to_numpy(); yr = np.array([x[:4] for x in d]); MINE = d <= "2023-12-31"; VER = ~MINE
pq_ = np.quantile(F.pos20[MINE].dropna(), [.2, .4, .6, .8]); bq = np.quantile(F.body[MINE].dropna(), [.25, .5, .75]); aq = np.quantile(F.atrp[MINE].dropna(), [1/3, 2/3])
up = F.up.fillna(False).to_numpy(bool)
st = (up.astype(int) * 10000 + np.digitize(F.pos20.fillna(0), pq_) * 1000 + np.digitize(F.body.fillna(0), bq) * 100 + np.digitize(F.atrp.fillna(0), aq) * 10 + (yr.astype(int) - 2021)).astype(int)
r20 = F.r20.to_numpy(); y = F.y.to_numpy(); xb = F.xbook.to_numpy(); days, dix = np.unique(d, return_inverse=True)
K = 18; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(1020)
log("rows", len(F), "UP share VERIFY %.3f" % up[VER].mean(), "| fires VERIFY UP/DOWN", {k_: (int((F[k_] & VER & up).sum()), int((F[k_] & VER & ~up).sum())) for k_ in CODES})
def est(Sx, Nx):
    mA = Sx[..., 1] / np.maximum(Nx[..., 1], 1); mB = Sx[..., 0] / np.maximum(Nx[..., 0], 1)
    w = np.where((Nx[..., 1] > 0) & (Nx[..., 0] > 0), Nx[..., 1] * Nx[..., 0] / np.maximum(Nx[..., 1] + Nx[..., 0], 1), 0)
    return ((mA - mB) * w).sum(-1) / np.maximum(w.sum(-1), 1e-12)
def tables(m, win, val):
    ok = win & np.isfinite(val); sc, sidx = np.unique(st[ok], return_inverse=True); dd, ddx = np.unique(dix[ok], return_inverse=True)
    gg = m[ok].astype(int); ss = np.zeros((len(dd), len(sc), 2)); nn = np.zeros_like(ss)
    np.add.at(ss, (ddx, sidx, gg), val[ok]); np.add.at(nn, (ddx, sidx, gg), 1); return ss, nn
def sdiff(m, win, val, nboot=300):
    ss, nn = tables(m, win, val); pt = est(ss.sum(0), nn.sum(0))
    if nboot == 0: return pt, np.nan, np.nan, None
    I = rng.integers(0, len(ss), (nboot, len(ss))); bs = np.array([est(ss[i].sum(0), nn[i].sum(0)) for i in I]); return pt, *np.percentile(bs, [Q, 100 - Q]), bs
def base_of(win): e = pd.Series(y[win]).groupby(st[win]).mean(); return pd.Series(st).map(e).to_numpy()
eV = base_of(VER)
def lift(m, e): s = m & np.isfinite(e); return y[s].sum() / max(e[s].sum(), 1e-9)
rows = []; inter = {}
for k_ in CODES:
    bull = k_ in BULL; m = F[k_].to_numpy(); bs_reg = {}
    for rname, rm in (("UP", up), ("DOWN", ~up)):
        mm = m & rm; nV = int((mm & VER).sum())
        pv, lo, hi, bs = sdiff(mm, VER & rm, r20); pm = sdiff(mm, MINE & rm, r20, 0)[0]
        yrs = {yy: sdiff(mm, (yr == yy) & rm, r20, 0)[0] for yy in ("2022", "2023", "2024", "2025", "2026")}
        side_ok = sum((v > 0) == bull for v in yrs.values()) >= 4
        bs_reg[rname] = bs
        rows.append({"code": k_, "regime": rname, "nV": nV, "MINE": pm, "VERIFY": pv, "lo": lo, "hi": hi, **yrs,
                     "P(UP)lift": lift(mm & VER, eV), "xbook": np.nanmean(xb[mm & VER]) * 100,
                     "PASS": bool(((lo > 0) if bull else (hi < 0)) and side_ok and nV >= 500)})
    # interaction: increment UP − increment DOWN (bootstrap draws are independent per regime; difference of resampled estimates)
    dif = rows[-2]["VERIFY"] - rows[-1]["VERIFY"]; bsd = bs_reg["UP"] - bs_reg["DOWN"]; lo2, hi2 = np.percentile(bsd, [Q, 100 - Q])
    rows.append({"code": k_, "regime": "UP−DOWN", "VERIFY": dif, "lo": lo2, "hi": hi2, "PASS": bool(lo2 > 0 or hi2 < 0)})
T = pd.DataFrame(rows); T.to_parquet(f"{H}/result.parquet", index=False)
pd.set_option("display.width", 260); pd.set_option("display.max_rows", 100); print(T.round(3).to_string(index=False)); print("PASS", int(T.PASS.sum()), "/", K)
# descriptive: SPY regime split of the same increments (VERIFY)
spy = F.spy_up.fillna(False).to_numpy(bool); print("--- SPY-regime split (descriptive, VERIFY r20 increment, strata by stock regime):")
for k_ in CODES:
    m = F[k_].to_numpy(); print(f"{k_:4s} SPY-UP {sdiff(m & spy, VER & spy, r20, 0)[0]:+.3f} [{int((m & spy & VER).sum())}] | SPY-DOWN {sdiff(m & ~spy, VER & ~spy, r20, 0)[0]:+.3f} [{int((m & ~spy & VER).sum())}]")
# descriptive: regime-only baseline — what the regime itself gives (r20 in UP vs DOWN, all bars, VERIFY)
print("regime alone (all bars, VERIFY): r20/ATR UP %.3f DOWN %.3f | P(UP first) UP %.3f DOWN %.3f" % (np.nanmean(r20[VER & up]), np.nanmean(r20[VER & ~up]), np.nanmean(y[VER & up]), np.nanmean(y[VER & ~up])))
