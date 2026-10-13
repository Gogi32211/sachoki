"""OMC_SIGN_V1 — sealed spec; VERIFY read once."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); S = os.path.dirname(H); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend")
from studio.paths import db_path
from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
X = pd.read_parquet(f"{S}/ocm_pivot/rows.parquet", columns=["ticker", "d", "O", "C", "M", "piv3", "st"])
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, close c, atr_14 atr FROM bars WHERE universe<>'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf(); a.close()
g = B.groupby("ticker", sort=False); B["c5"] = g.c.shift(-5)
D = X.merge(B, on=["ticker", "d"], how="inner")
D = D[(D.c >= 21) & (D.d >= "2021-10-01") & D.c5.notna() & D.atr.gt(0) & (D.c != D.o)].reset_index(drop=True)
D["green"] = D.c > D.o; D["size_"] = (D.c - D.o).abs() / D.atr; D["r5"] = (D.c5 - D.c) / D.atr; D["atrp"] = D.atr / D.c
tot = D.O + D.C + D.M; D["sO"], D["sM"], D["sC"] = D.O / tot, D.M / tot, D.C / tot
d = D.d.to_numpy(); yr = np.array([x[:4] for x in d]); MINE = d <= "2023-12-31"; VER = ~MINE
sq = np.quantile(D.size_[MINE], [1/3, 2/3]); aq = np.quantile(D.atrp[MINE], [1/3, 2/3])
D["sz"] = np.digitize(D.size_, sq); D["ab"] = np.digitize(D.atrp, aq)
D["dom"] = np.select([D.sO >= 0.45, D.sM >= 0.45, D.sC >= 0.45], ["O", "M", "C"], "BAL")
print("rows", len(D), "size cuts", np.round(sq, 3).tolist(), "dom shares %", (D.dom.value_counts(normalize=True) * 100).round(1).to_dict())
SZ = {0: "small", 1: "mid", 2: "big"}
print("--- descriptive: mean O/M/C shares by sign x size (all rows)")
desc = D.assign(sign=np.where(D.green, "GREEN", "RED"), size=D.sz.map(SZ)).groupby(["sign", "size"])[["sO", "sM", "sC"]].mean().round(3)
print(desc.to_string())
print("--- dom share by sign x size (%)"); print((pd.crosstab([np.where(D.green, "GREEN", "RED"), D.sz.map(SZ)], D.dom, normalize="index") * 100).round(1).to_string())
cells = []
for sg in (True, False):
    for sz in (0, 1, 2):
        for dm in ("O", "M", "C", "BAL"):
            cells.append((sg, sz, dm))
k = 2 * len(cells); Q = 0.05 / k / 2 * 100; rng = np.random.default_rng(1016)
days, dix = np.unique(d, return_inverse=True)
y = D.piv3.to_numpy(float); st = D.st.to_numpy(); r5 = D.r5.to_numpy(); tk = D.ticker.to_numpy()
rstrat = (D.green.astype(int) * 1000 + D.sz * 100 + D.ab * 10 + (yr.astype(int) - 2021)).to_numpy()
base = {}
for name, m in (("MINE", MINE), ("VER", VER), *[(yy, yr == yy) for yy in ("2022", "2023", "2024", "2025", "2026")]):
    e = pd.Series(y[m]).groupby(st[m]).mean(); base[name] = pd.Series(st).map(e).to_numpy()
def lift(mask, b):
    e = base[b]; s = mask & np.isfinite(e); return y[s].sum() / max(e[s].sum(), 1e-9)
def lift_ci(mask, b):
    e = base[b]; s = mask & np.isfinite(e)
    ys = np.bincount(dix[s], weights=y[s], minlength=len(days)); es = np.bincount(dix[s], weights=e[s], minlength=len(days))
    keep = es > 0; ys, es = ys[keep], es[keep]; I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / es[I].sum(1)
    return np.percentile(bs, [Q, 100 - Q])
def est(Sx, Nx):
    mA = Sx[..., 1] / np.maximum(Nx[..., 1], 1); mB = Sx[..., 0] / np.maximum(Nx[..., 0], 1)
    w = np.where((Nx[..., 1] > 0) & (Nx[..., 0] > 0), Nx[..., 1] * Nx[..., 0] / np.maximum(Nx[..., 1] + Nx[..., 0], 1), 0)
    return ((mA - mB) * w).sum(-1) / np.maximum(w.sum(-1), 1e-12)
def rdiff(mask, win, nboot=300):
    ok = win & np.isfinite(r5); sc, sidx = np.unique(rstrat[ok], return_inverse=True); dd, ddx = np.unique(dix[ok], return_inverse=True)
    gg = mask[ok].astype(int); ss = np.zeros((len(dd), len(sc), 2)); nn = np.zeros_like(ss)
    np.add.at(ss, (ddx, sidx, gg), r5[ok]); np.add.at(nn, (ddx, sidx, gg), 1)
    pt = est(ss.sum(0), nn.sum(0))
    if nboot == 0: return pt, np.nan, np.nan
    I = rng.integers(0, len(ss), (nboot, len(ss))); bs = np.array([est(ss[i].sum(0), nn[i].sum(0)) for i in I])
    return pt, *np.percentile(bs, [Q, 100 - Q])
rows = []
gr = D.green.to_numpy(); szv = D.sz.to_numpy(); dmv = D.dom.to_numpy()
log("start cells")
for sg, sz, dm in cells:
    m = (gr == sg) & (szv == sz) & (dmv == dm); name = f"{'GREEN' if sg else 'RED'} {SZ[sz]} {dm}"
    nM, nV = int((m & MINE).sum()), int((m & VER).sum()); flood = pd.Series(tk[m & VER]).value_counts(normalize=True).iloc[0] if nV else np.nan
    # r5
    pt = rdiff(m, MINE, 0)[0]; pv, lo, hi = rdiff(m, VER)
    yrs = {yy: rdiff(m, yr == yy, 0)[0] for yy in ("2022", "2023", "2024", "2025", "2026")}
    ok = sum(np.sign(v) == np.sign(pv) for v in yrs.values()) >= 4 and nV >= 500 and flood <= 0.2
    rows.append({"cell": name, "test": "r5/ATR", "nM": nM, "nV": nV, "MINE": pt, "VERIFY": pv, "lo": lo, "hi": hi, **yrs, "flood": flood, "PASS": bool(ok and (lo > 0 or hi < 0))})
    # turn
    lm = lift(m & MINE, "MINE"); lv = lift(m & VER, "VER"); lo2, hi2 = lift_ci(m & VER, "VER")
    yrs2 = {yy: lift(m & (yr == yy), yy) for yy in ("2022", "2023", "2024", "2025", "2026")}
    ok2 = sum(np.sign(v - 1) == np.sign(lv - 1) for v in yrs2.values()) >= 4 and nV >= 500 and flood <= 0.2
    rows.append({"cell": name, "test": "turn", "nM": nM, "nV": nV, "MINE": lm, "VERIFY": lv, "lo": lo2, "hi": hi2, **yrs2, "flood": flood, "PASS": bool(ok2 and (lo2 > 1 or hi2 < 1))})
    log(name)
T = pd.DataFrame(rows); T.to_parquet(f"{H}/result.parquet", index=False)
pd.set_option("display.width", 260); pd.set_option("display.max_rows", 200)
print(T.round(3).to_string(index=False)); print("PASS", int(T.PASS.sum()), "/", k)
