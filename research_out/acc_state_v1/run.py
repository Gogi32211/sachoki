"""ACC_STATE_V1 — sealed spec; VERIFY read once."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); S = os.path.dirname(H); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend")
from studio.paths import db_path
from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
F = pd.read_parquet(f"{S}/bottom_fp/frame_a1.parquet", columns=["ticker", "d", "l", "c", "atr", "y", "fmax20", "pos20", "atrp", "xbook"])
F["y2"] = ((F.y == 1) & (F.fmax20 >= F.c + 2 * F.atr)).astype(float); F.loc[F.y.isna(), "y2"] = np.nan
F = F[F.y2.notna()].reset_index(drop=True)
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, high h, low l, close c, volume v, atr_14 atr
    FROM bars WHERE ticker IN (SELECT DISTINCT ticker FROM bars WHERE universe='sp500') AND universe<>'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
SPY = a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close spy FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); a.close()
B = B.merge(SPY, on="d", how="left"); B = B.sort_values(["ticker", "d"]).reset_index(drop=True)
g = B.groupby("ticker", sort=False)
roll = lambda col, w, f, sh=1: g[col].transform(lambda s: getattr(s.shift(sh).rolling(w, min_periods=w), f)())
B["age"] = g.h.transform(lambda s: s.rolling(61, min_periods=61).apply(lambda x: 60 - int(np.argmax(x)), raw=True))
B["width"] = (roll("h", 25, "max") - roll("l", 25, "min")) / B.atr
B["depth"] = (roll("l", 60, "min") - B.l) / B.atr
prev10 = roll("l", 10, "min"); B["nl10"] = (B.l < prev10).astype(float)
B["tests"] = g.nl10.transform(lambda s: s.shift(1).rolling(60, min_periods=60).sum())
B["voldry"] = roll("v", 20, "mean") / g.v.transform(lambda s: s.shift(21).rolling(60, min_periods=60).mean())
rng_ = (B.h - B.l).replace(0, np.nan); B["mfv"] = (((B.c - B.l) - (B.h - B.c)) / rng_).fillna(0) * B.v
B["ad"] = g.mfv.cumsum(); B["ad20"] = (g.ad.shift(1) - g.ad.shift(21)) / roll("v", 20, "mean")
B["rsr"] = B.c / B.spy; B["rs20"] = g.rsr.shift(1) / g.rsr.shift(21) - 1
log("descriptors built")
DESC = ["age", "width", "depth", "tests", "voldry", "ad20", "rs20"]
D = F.merge(B[["ticker", "d"] + DESC], on=["ticker", "d"], how="left")
d = D.d.to_numpy(); yr = np.array([x[:4] for x in d]); MINE = d <= "2023-12-31"; VER = ~MINE
X = {}; cuts = {}
for c in DESC:
    q = np.quantile(D.loc[MINE, c].dropna(), [.25, .5, .75]); cuts[c] = q
    b = np.digitize(D[c].fillna(np.nan).to_numpy(), q); b = np.where(D[c].isna(), -1, b)
    for i in range(4): X[f"{c} Q{i+1}"] = b == i
med_vd, p75_vd = cuts["voldry"][1], cuts["voldry"][2]; p25_w = cuts["width"][0]
SPRING = (D.depth >= 0) & (D.depth <= 0.5); DRY = D.voldry < med_vd; ADUP = D.ad20 > 0
X["WYCKOFF"] = (SPRING & DRY & ADUP).to_numpy(); X["WYCKOFF_RS"] = (SPRING & DRY & ADUP & (D.rs20 > 0)).to_numpy()
X["ANTI"] = ((D.depth > 1.5) & (D.voldry > p75_vd) & (D.ad20 < 0)).to_numpy(); X["COIL_SPRING"] = ((D.width < p25_w) & SPRING).to_numpy()
for k_, v in X.items(): D[k_] = pd.Series(v, index=D.index).fillna(False).astype(bool)
cells = list(X); k = len(cells); assert k == 32, k
print("cuts", {c: np.round(v, 3).tolist() for c, v in cuts.items()})
D["clv"] = (D.c - D.l) / D.atr
pq_ = np.quantile(D.pos20[MINE].dropna(), [.2, .4, .6, .8]); aq = np.quantile(D.atrp[MINE].dropna(), [1/3, 2/3]); cq = np.quantile(D.clv[MINE].dropna(), [.25, .5, .75])
st = np.digitize(D.pos20.fillna(0), pq_) * 1000 + np.digitize(D.clv.fillna(0), cq) * 100 + np.digitize(D.atrp.fillna(0), aq) * 10 + (yr.astype(int) - 2021)
y = D.y2.to_numpy(); xb = D.xbook.to_numpy(); tk = D.ticker.to_numpy()
days, dix = np.unique(d, return_inverse=True)
base = {}
for name, m in (("MINE", MINE), ("VER", VER), *[(yy, yr == yy) for yy in ("2022", "2023", "2024", "2025", "2026")]):
    e = pd.Series(y[m]).groupby(st[m]).mean(); base[name] = pd.Series(st).map(e).to_numpy()
Q = 0.05 / k / 2 * 100; rng = np.random.default_rng(1015)
log("rows", len(D), "base y2 MINE %.3f VER %.3f" % (y[MINE].mean(), y[VER].mean()), "k", k)
def lift(mask, b):
    e = base[b]; s = mask & np.isfinite(e); return y[s].sum() / max(e[s].sum(), 1e-9)
def lift_ci(mask, b):
    e = base[b]; s = mask & np.isfinite(e)
    ys = np.bincount(dix[s], weights=y[s], minlength=len(days)); es = np.bincount(dix[s], weights=e[s], minlength=len(days))
    keep = es > 0; ys, es = ys[keep], es[keep]; I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / es[I].sum(1)
    return np.percentile(bs, [Q, 100 - Q])
def xdiff(mask, win):
    ok = win & np.isfinite(xb); Z = pd.DataFrame({"st": st[ok], "g": mask[ok].astype(int), "x": xb[ok], "dd": dix[ok]})
    scs, sidx = np.unique(Z.st, return_inverse=True); dd, ddx = np.unique(Z.dd, return_inverse=True)
    ss = np.zeros((len(dd), len(scs), 2)); nn = np.zeros_like(ss)
    np.add.at(ss, (ddx, sidx, Z.g), Z.x); np.add.at(nn, (ddx, sidx, Z.g), 1)
    def est(Sx, Nx):
        mA = Sx[..., 1] / np.maximum(Nx[..., 1], 1); mB = Sx[..., 0] / np.maximum(Nx[..., 0], 1)
        w = np.where((Nx[..., 1] > 0) & (Nx[..., 0] > 0), Nx[..., 1] * Nx[..., 0] / np.maximum(Nx[..., 1] + Nx[..., 0], 1), 0)
        return ((mA - mB) * w).sum(-1) / np.maximum(w.sum(-1), 1e-12)
    pt = est(ss.sum(0), nn.sum(0)); I = rng.integers(0, len(ss), (300, len(ss)))
    bs = np.array([est(ss[i].sum(0), nn[i].sum(0)) for i in I]); lo_, hi_ = np.percentile(bs, [Q, 100 - Q])
    return pt * 100, lo_ * 100, hi_ * 100
rows = []
for c in cells:
    m = D[c].to_numpy(); nM, nV = int((m & MINE).sum()), int((m & VER).sum())
    r = {"cell": c, "nM": nM, "nV": nV, "rawM": y[m & MINE].mean() if nM else np.nan, "liftM": lift(m & MINE, "MINE") if nM else np.nan}
    if nV >= 20:
        lo_, hi_ = lift_ci(m & VER, "VER"); r.update(rawV=y[m & VER].mean(), liftV=lift(m & VER, "VER"), lo=lo_, hi=hi_)
        for yy in ("2022", "2023", "2024", "2025", "2026"): r[yy] = lift(m & (yr == yy), yy) if (m & (yr == yy)).sum() >= 20 else np.nan
        r["flood"] = pd.Series(tk[m & VER]).value_counts(normalize=True).iloc[0]
        r["xdV"], r["xlo"], r["xhi"] = xdiff(m, VER)
        yrs = [r[yy] for yy in ("2022", "2023", "2024", "2025", "2026") if np.isfinite(r[yy])]
        r["PASS"] = bool(lo_ > 1 and sum(v > 1 for v in yrs) >= 4 and nV >= 200 and r["flood"] <= 0.2)
        r["ANTI"] = bool(hi_ < 1 and sum(v < 1 for v in yrs) >= 4 and nV >= 200 and r["flood"] <= 0.2)
    rows.append(r)
T = pd.DataFrame(rows); T.to_parquet(f"{H}/result.parquet", index=False)
pd.set_option("display.width", 260); pd.set_option("display.max_rows", 200)
print(T.round(3).to_string(index=False)); print("PASS", int(T.PASS.sum()), "ANTI", int(T.ANTI.sum()))
from scipy.stats import spearmanr
for c in DESC:
    lm = [T.set_index("cell").loc[f"{c} Q{i}", "liftM"] for i in range(1, 5)]; lv = [T.set_index("cell").loc[f"{c} Q{i}", "liftV"] for i in range(1, 5)]
    print(f"ladder {c:7s} MINE {np.round(lm,3).tolist()} rho {spearmanr(range(4), lm)[0]:+.2f} span {lm[3]-lm[0]:+.3f} | VERIFY {np.round(lv,3).tolist()} rho {spearmanr(range(4), lv)[0]:+.2f} span {lv[3]-lv[0]:+.3f}")
