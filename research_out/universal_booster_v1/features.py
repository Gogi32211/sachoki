"""UNIVERSAL_BOOSTER_V1 — features only (no outcome, nothing after the close of t). Plan approved by the user 2026-12-15 ("ki, dawere gegma" → "ki, daamate esec"
→ "kargi, daelode da gaushvi"): which context conditions improve MANY different Edge setups at once, and does that depend on the stock's current character
(the user's fractal "a" coefficient → Hurst / ATR% / autocorrelation / tails measured on the fire bar).
Fires and (fire, setup) pairs are REUSED unchanged from research_out/edge_booster_v1/data (liquid-500, lake EDGE:* <= 2021-06-30, EDGEP:* >= 2021-07-01, 🟡 / 🧱OB left out).
Per fire, from the lake daily bars of the same series (sym) up to and including t, and lake atoms on bar t:
  B1 two-level RS   C:rs == 1 (sector RS intact) AND stock 60-bar return > SPY 60-bar return
  B2 near high      close >= 0.85 x highest high of the last 252 bars
  B3 EMA200 rising  EMA200(t) > EMA200(t-20)   (needs >= 220 bars)
  B4 held base      25-bar range (max high / min low - 1) <= 35 % AND low(t) <= 1.06 x min low of t-24..t   (Coil-Floor's base part, without Z code / RSI / RS)
  B5 intraday DR    any lake mark T|🔄30m|*  (30m dual-reclaim; the lake has no 15m dual-reclaim row — substitution stated in the spec)
  B6 💥 volume      lake mark T|💥15m|peak4-6 or T|💥15m|peak≥6
  B7 strong close   (close - low) / (high - low) > 0.67   (high > low)
  B8 market up      SPY close > SPY EMA200 AND breadth > 50 % (share of that day's liquid-500 rows with close > their EMA50)   — DAY-CONSTANT
  C1 RS age >= 21   lake T|🏆 RS დღე|🏆21-60 or 🏆61+          (positive control)
  C2 1H 🕐DR        lake v4:uf_edge_h1dr                        (positive control)
Character ("a"), on bar t:
  hurst  variance-ratio slope of log std of k-step log returns, k = 1,2,4,8, trailing 60 bars (min 30) — the edge_replay / GATES_HIST_V1 formula
  atrp   atr_14 / close
  ac20   lag-1 autocorrelation of daily log returns over the last 20 bars
  tail   max |daily log return| of the last 60 bars / atrp
→ data/fx.parquet (one row per fire, same order as edge_booster_v1/data/fires.parquet), data/persist.json (year-to-year persistence, no outcome), data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/universal_booster_v1/features.py"""
import os, sys, json, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
from analytics import paths  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
os.makedirs(f"{H}/data", exist_ok=True)
EB = f"{RO}/edge_booster_v1/data"; LA = f"{paths.LAKE}/atoms"
F = pd.read_parquet(f"{EB}/fires.parquet"); nF = len(F)
R = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["sym", "d"])
syms = set(F.sym.unique()) | set(R.sym.unique()) | {"SPY"}

# ── daily bars of the needed series ─────────────────────────────────────────────────────────
B = pd.read_parquet(paths.BARS, columns=["sym", "d", "high", "low", "close", "atr_14"])
B = B[B.sym.isin(syms) & (B.d >= "2002-01-01")]
B = B.drop_duplicates(["sym", "d"], keep="last").sort_values(["sym", "d"]).reset_index(drop=True)
log("bars", len(B), "series", B.sym.nunique())
g = B.groupby("sym", sort=False); c = B.close.astype(float); hi = B.high.astype(float); lo = B.low.astype(float)
n_in = g.cumcount().to_numpy() + 1
lp = np.log(c.where(c > 0)); r1 = lp.groupby(B.sym, sort=False).diff()
roll = lambda s, w, mp, f: getattr(s.groupby(B.sym, sort=False).rolling(w, min_periods=mp), f)().reset_index(level=0, drop=True)
ema = lambda s, n: s.groupby(B.sym, sort=False).transform(lambda x: x.ewm(span=n, adjust=False).mean())
e50, e200 = ema(c, 50), ema(c, 200)
X = pd.DataFrame({"sym": B.sym, "d": B.d})
X["ret60"] = c / c.groupby(B.sym, sort=False).shift(60) - 1
X["B2"] = (c >= 0.85 * roll(hi, 252, 252, "max")).to_numpy() & (n_in >= 252)
X["B3"] = (e200 > e200.groupby(B.sym, sort=False).shift(20)).to_numpy() & (n_in >= 220)
mn25 = roll(lo, 25, 25, "min"); mx25 = roll(hi, 25, 25, "max")
X["B4"] = ((mx25 / mn25 - 1 <= 0.35) & (lo <= 1.06 * mn25)).to_numpy() & (n_in >= 25)
rng_ = hi - lo; X["B7"] = ((rng_ > 0) & ((c - lo) / rng_.where(rng_ > 0) > 0.67)).to_numpy()
X["above50"] = (c > e50).to_numpy() & (n_in >= 50)
# character
LAGS = (1, 2, 4, 8); XC = np.log(np.asarray(LAGS, float)); XC = XC - XC.mean(); DEN = float((XC ** 2).sum()); num = 0.0
for j, k in enumerate(LAGS):
    sd = roll(lp.groupby(B.sym, sort=False).diff(k), 60, 30, "std")
    num = num + XC[j] * np.log(sd.where(sd > 0))
X["hurst"] = np.where(n_in >= 60, num / DEN, np.nan)
X["atrp"] = (B.atr_14.astype(float) / c.where(c > 0)).to_numpy()
r1l = r1.groupby(B.sym, sort=False).shift(1)
# rolling corr via moments (groupby-rolling corr with a second series is slow / fragile)
xy = r1 * r1l; mx_ = roll(r1, 20, 20, "mean"); my_ = roll(r1l, 20, 20, "mean"); mxy = roll(xy, 20, 20, "mean")
sx = roll(r1, 20, 20, "std"); sy = roll(r1l, 20, 20, "std")
X["ac20"] = ((mxy - mx_ * my_) * 20 / 19 / (sx * sy).where((sx * sy) > 0)).to_numpy()
X["tail"] = (roll(r1.abs(), 60, 60, "max") / X["atrp"].where(X["atrp"] > 0)).to_numpy()
del num, sd, xy, mx_, my_, mxy, sx, sy, r1l; gc.collect()
log("daily features done")

# ── market: SPY trend + liquid-500 breadth ───────────────────────────────────────────────
# SPY is not in the lake daily bars: the same source as the lake's C:spy (analytics/n21_atoms.py) — hist 1h last close per day + app DB index bars (read-only)
import duckdb  # noqa: E402
S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
con = duckdb.connect(paths.PROD_DB, read_only=True)
S2 = con.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); con.close()
S = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").reset_index(drop=True)
spy = pd.DataFrame({"d": S.d, "spy60": S.close / S.close.shift(60) - 1, "spy_up": (S.close > S.close.ewm(span=200, adjust=False).mean()).to_numpy() & (np.arange(len(S)) >= 200)})
br = R.merge(X[["sym", "d", "above50"]], on=["sym", "d"], how="left").groupby("d").above50.mean().rename("breadth").reset_index()
mk = spy.merge(br, on="d", how="outer")
mk["B8"] = (mk.spy_up == True).to_numpy() & (mk.breadth > 0.5).to_numpy()  # noqa: E712
mk["B8_known"] = mk.spy60.notna().to_numpy() & mk.spy_up.notna().to_numpy() & mk.breadth.notna().to_numpy() & (mk.d >= S.d.iloc[200])  # pre-seal review: SPY warm-up = unknown, not off

# ── per fire ─────────────────────────────────────────────────────────────────────────────
FX = F[["sym", "d"]].merge(X.drop(columns=["above50"]), on=["sym", "d"], how="left").merge(mk[["d", "spy60", "B8", "B8_known", "breadth"]], on="d", how="left")
assert len(FX) == nF and (FX.sym.to_numpy() == F.sym.to_numpy()).all() and (FX.d.to_numpy() == F.d.to_numpy()).all()
match = float(FX.ret60.notna().mean())

# lake atoms on bar t (same mapping as edge_booster_v1/features.py)
L = pd.read_parquet(paths.BARS, columns=["sym", "d"]); NL = len(L); L["lr"] = np.arange(NL, dtype=np.int64)
L = L[L.sym.isin(set(F.sym.unique()))].drop_duplicates(["sym", "d"], keep="last")
lr = F[["sym", "d"]].merge(L, on=["sym", "d"], how="left").lr.to_numpy(); del L; gc.collect()
assert np.isfinite(lr).all(); lr = lr.astype(np.int64)
l2f = np.full(NL, -1, np.int32); l2f[lr] = np.arange(nF, dtype=np.int32)
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")


def atom(pred):
    out = np.zeros(nF, bool); used = []
    for j, x in enumerate(names):
        if pred(x):
            e = l2f[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])]; out[e[e >= 0]] = True; used.append(x)
    return out, used


FX["B5"], u5 = atom(lambda x: x.startswith("T|🔄30m|"))
FX["B6"], u6 = atom(lambda x: x in ("T|💥15m|peak4-6", "T|💥15m|peak≥6"))
FX["C1"], uc1 = atom(lambda x: x in ("T|🏆 RS დღე|🏆21-60", "T|🏆 RS დღე|🏆61+"))
FX["C2"], uc2 = atom(lambda x: x == "v4:uf_edge_h1dr")
crs = np.asarray(np.load(f"{LA}/dense/C:rs.npy", mmap_mode="r"))[lr]
FX["B1"] = (crs == 1) & (FX.ret60 > FX.spy60).to_numpy()
for b in ("B2", "B3", "B4", "B7", "B8", "B8_known"): FX[b] = FX[b].fillna(False).astype(bool)
COLS = ["B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "C1", "C2", "hurst", "atrp", "ac20", "tail", "breadth", "B8_known"]
FX[["sym", "d"] + COLS].to_parquet(f"{H}/data/fx.parquet", index=False)

# ── step 0: persistence of the character (no outcome) — per ticker-year median on liquid rows, Spearman year y vs y+1 ──
RX = R.merge(X[["sym", "d", "hurst", "atrp", "ac20", "tail"]], on=["sym", "d"], how="left"); RX["y"] = RX.d.str[:4].astype(int)
Y = RX.groupby(["sym", "y"])[["hurst", "atrp", "ac20", "tail"]].median().reset_index()
per = {}
for v in ("hurst", "atrp", "ac20", "tail"):
    rs = []
    for y in sorted(Y.y.unique())[:-1]:
        a = Y[Y.y == y][["sym", v]].merge(Y[Y.y == y + 1][["sym", v]], on="sym").dropna()
        if len(a) >= 100: rs.append(float(a[f"{v}_x"].rank().corr(a[f"{v}_y"].rank())))
    per[v] = {"median_rho": round(float(np.median(rs)), 3), "min": round(min(rs), 3), "max": round(max(rs), 3), "n_pairs_of_years": len(rs)}
json.dump(per, open(f"{H}/data/persist.json", "w"), indent=1)
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "fires": nF, "bar_match_rate": round(match, 4),
     "on_share": {b: round(float(FX[b].mean()), 4) for b in COLS[:10]},
     "character_nan_share": {v: round(float(FX[v].isna().mean()), 4) for v in ("hurst", "atrp", "ac20", "tail")},
     "character_quantiles": {v: [round(float(q), 4) for q in np.nanquantile(FX[v], [0.01, 0.33, 0.5, 0.67, 0.99])] for v in ("hurst", "atrp", "ac20", "tail")},
     "atoms_used": {"B5": u5, "B6": u6, "C1": uc1, "C2": uc2}, "persistence": per}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1, ensure_ascii=False); print(json.dumps(M, indent=1, ensure_ascii=False)); log("done")
