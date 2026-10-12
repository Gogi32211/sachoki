"""PIVOT_POINTS_V1 — sealed spec; VERIFY read once."""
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
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr
    FROM bars WHERE ticker IN (SELECT DISTINCT ticker FROM bars WHERE universe='sp500') AND universe<>'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf(); a.close()
B["dt"] = pd.to_datetime(B.d); g = B.groupby("ticker", sort=False)
# prior-period H/L/C
def floor_levels(h, l, c, tag):
    pp = (h + l + c) / 3
    return {f"{tag}:PP": pp, f"{tag}:S1": 2 * pp - h, f"{tag}:S2": pp - (h - l), f"{tag}:S3": l - 2 * (h - pp),
            f"{tag}:R1": 2 * pp - l, f"{tag}:R2": pp + (h - l), f"{tag}:R3": h + 2 * (pp - l)}
LV = {}
LV.update(floor_levels(g.h.shift(1), g.l.shift(1), g.c.shift(1), "D"))
B["wk"] = B.dt.dt.isocalendar().year.astype(int) * 100 + B.dt.dt.isocalendar().week.astype(int)
B["mo"] = B.dt.dt.year * 100 + B.dt.dt.month
for per, tag in (("wk", "W"), ("mo", "M")):
    agg = B.groupby(["ticker", per]).agg(h=("h", "max"), l=("l", "min"), c=("c", "last")).reset_index()
    agg = agg.sort_values(["ticker", per]); gg = agg.groupby("ticker")
    for k_ in ("h", "l", "c"): agg["p" + k_] = gg[k_].shift(1)
    m = B[["ticker", per]].merge(agg[["ticker", per, "ph", "pl", "pc"]], on=["ticker", per], how="left")
    LV.update(floor_levels(m.ph.to_numpy(), m.pl.to_numpy(), m.pc.to_numpy(), tag))
for k_, v in LV.items(): B[k_] = np.asarray(v)
# confirmed 3-3 pivot lows, stamped at i+3
lo = B.l.to_numpy(); tk = B.ticker.to_numpy(); n = len(B)
piv = np.zeros(n, bool)
for s in (1, 2, 3):
    pass
same = lambda k: np.r_[[False] * k, tk[k:] == tk[:-k]] if k > 0 else np.ones(n, bool)
ok = np.ones(n, bool)
for k in (1, 2, 3):
    ok &= same(k) & (lo > np.r_[[np.nan] * k, lo[:-k]])  # lower than k before → strict min; use < for pivot low
ok = np.ones(n, bool)
for k in (1, 2, 3):
    prev = np.r_[[np.inf] * k, lo[:-k]]; nxt = np.r_[lo[k:], [np.inf] * k]
    sp = np.r_[[False] * k, tk[k:] == tk[:-k]]; sn = np.r_[tk[:-k] == tk[k:], [False] * k]
    ok &= sp & sn & (lo < prev) & (lo < nxt)
piv = ok
# for each bar t: last confirmed pivot low (i with i+3 <= t), and count of confirmed pivot lows in [t-120, t] within 0.5 atr
B["pidx"] = np.where(piv, np.arange(n), -1)
B["plow"] = np.nan; B["ntest"] = 0
idx = np.arange(n)
pi = idx[piv]; pt = tk[piv]; plv = lo[piv]
# usable from pi+3
import bisect
last_plow = np.full(n, np.nan); ntest = np.zeros(n, int)
atr = B.atr.to_numpy()
start = {}
for t_ in np.unique(tk):
    pass
# vectorised per ticker
for t_, grp in B.groupby("ticker", sort=False).indices.items():
    gi = grp; pl_i = gi[piv[gi]]
    if len(pl_i) == 0: continue
    usable = pl_i + 3
    for j in gi:
        k = bisect.bisect_right(usable, j) - 1
        if k >= 0:
            last_plow[j] = lo[pl_i[k]]
            lo_i = pl_i[:k + 1]; lo_i = lo_i[lo_i >= j - 120]
            ntest[j] = int((np.abs(lo[lo_i] - lo[j]) <= 0.5 * atr[j]).sum()) if np.isfinite(atr[j]) else 0
B["plow"] = last_plow; B["ntest"] = ntest
log("levels built", B.shape)
D = F.merge(B.drop(columns=["l", "c", "atr", "dt", "wk", "mo", "pidx"]), on=["ticker", "d"], how="left")
X = {}
for P in ("D", "W", "M"):
    for L in ("PP", "S1", "S2", "S3", "R1", "R2", "R3"):
        v = D[f"{P}:{L}"]
        X[f"{P}:{L} TOUCH"] = (np.abs(D.l - v) <= 0.25 * D.atr)
        X[f"{P}:{L} RECLAIM"] = (D.l < v) & (D.c > v)
        X[f"{P}:{L} FAIL"] = (D.h >= v) & (D.c < v)
Scols = [f"{P}:S{i}" for P in ("D", "W", "M") for i in (1, 2, 3)]
near = np.zeros((len(D), 3), int); inside = np.zeros((len(D), 3), int)
for j, P in enumerate(("D", "W", "M")):
    for i in (1, 2, 3):
        v = D[f"{P}:S{i}"]
        near[:, j] |= (np.abs(D.l - v) <= 0.5 * D.atr).fillna(False).to_numpy()
        inside[:, j] |= ((v >= D.l) & (v <= D.c)).fillna(False).to_numpy()
X["CONF2_TOUCH"] = near.sum(1) >= 2; X["CONF3_TOUCH"] = near.sum(1) >= 3; X["CONF2_RECLAIM"] = inside.sum(1) >= 2
anyS = np.zeros(len(D), bool)
for sc in Scols: anyS |= ((D[sc] > D.l) & (D[sc] < D.c)).fillna(False).to_numpy()
X["ANY_S_RECLAIM"] = anyS
X["HL"] = D.l > D.plow + 0.5 * D.atr; X["LL"] = D.l < D.plow - 0.5 * D.atr; X["NEAR"] = D.plow.notna() & ~X["HL"] & ~X["LL"]
X["TESTS=0"] = D.ntest == 0; X["TESTS=1"] = D.ntest == 1; X["TESTS>=2"] = D.ntest >= 2
for k_, v in X.items(): D[k_] = pd.Series(v, index=D.index).fillna(False).astype(bool)
cells = list(X); k = len(cells); assert k == 73, k
d = D.d.to_numpy(); yr = np.array([x[:4] for x in d]); MINE = d <= "2023-12-31"; VER = ~MINE
D["clv"] = (D.l * 0 + D.c - D.l) / D.atr
pq_ = np.quantile(D.pos20[MINE].dropna(), [.2, .4, .6, .8]); aq = np.quantile(D.atrp[MINE].dropna(), [1/3, 2/3]); cq = np.quantile(D.clv[MINE].dropna(), [.25, .5, .75])
st = np.digitize(D.pos20.fillna(0), pq_) * 1000 + np.digitize(D.clv.fillna(0), cq) * 100 + np.digitize(D.atrp.fillna(0), aq) * 10 + (yr.astype(int) - 2021)
y = D.y2.to_numpy(); xb = D.xbook.to_numpy(); tk = D.ticker.to_numpy()
days, dix = np.unique(d, return_inverse=True)
base = {}
for name, m in (("MINE", MINE), ("VER", VER), *[(yy, yr == yy) for yy in ("2022", "2023", "2024", "2025", "2026")]):
    e = pd.Series(y[m]).groupby(st[m]).mean(); base[name] = pd.Series(st).map(e).to_numpy()
Q = 0.05 / k / 2 * 100; rng = np.random.default_rng(1014)
log("rows", len(D), "MINE", int(MINE.sum()), "VER", int(VER.sum()), "base y2 MINE %.3f VER %.3f" % (y[MINE].mean(), y[VER].mean()), "k", k)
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
