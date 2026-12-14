"""MTF_ORANGE_V1 — features only (copied from research_out/mtf_tangle_v1/features.py; the four remaining app variants added). NO outcome is read. Plan approved by the user 2026-12-15 ("ki, daluqe da gaushvi").
The user's two Pine scripts (1412_LOWER LOW SMX, 0912_RGTI) as ported in backend/mtf_ema_scan.py (_masks_vec: K0, SMX), plus a numeric "tangle" view with EMA 34 / 89.
Per key (hist = series id of the 20-year intraday stores 2003-09..2021-12; prod = raw symbol of massive/bars_from_1m 2022-01..) and TF (15m, 1h, 4h):
  EMAs 9 / 20 / 34 / 50 / 89 / 200 of the TF close (adjust=False from the key's first TF bar), ATR14 of the TF (Wilder), and the END-OF-DAY snapshot = the last TF bar of each
  session day (known at the daily close). A day is WARM when the key has >= 400 4H bars, >= 1,400 1H bars and >= 5,200 15m bars before it (EMA200 seed weight < 1 %), counted from the key's first bar
  or from the last price seam (a bar-to-bar close jump > 35 %: the intraday stores are on the raw basis, so splits are seams).
  spread_tf = (max − min of the six EMAs) / ATR14_tf      order_tf = share of the 15 EMA pairs (shorter, longer) with the shorter EMA above the longer (0 = full bear stack, 1 = full bull)
  ORANGE / LL / UP / UPUP (mtf_ema_scan._masks_vec, verbatim; the app's p = the daily close = here the last 15m close of the day, same raw basis as the EMAs)
  K0   (mtf_ema_scan._masks_vec, verbatim)   4H e200>e50>e20>e9 · 1H e9>e20 & e20<e50 · 15m e9>e20>e50 & e50<e200
  SMXc (SMX without its daily-RSI gate, added in test.py from the Book21 frame)   4H e200>e50>e20>e9 · close4H>e9_4H · close4H>open4H · close1H>e9_1H · e9_1H>e20_1H ·
       close1H>open1H · 15m e20<e9 · e200>e9 · e50<e20 · close15>e50
  grid pieces (spec.json "grid"): a4_k = order_4h <= 0.2 AND spread_4h <= {2, 3, 4};  b1_k = e9_1h > e20_1h AND order_1h >= {0.2, 0.4, 0.6};
       c15_a = K0's 15m part; c15_b = SMX's 15m part; c15_c = spread_15 <= 1.5 AND close15 > max(e9_15, e20_15)
→ data/snap_hist.parquet, data/snap_prod.parquet (key, d, warm, k0, smxc, a4_1..3, b1_1..3, c15_a..c, spread_*, order_*), data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/mtf_tangle_v1/features.py [hist|prod] [--limit N]"""
import os, sys, json, time, glob
H = os.path.dirname(os.path.abspath(__file__))
import numpy as np, pandas as pd, duckdb  # noqa: E401
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
SRC = sys.argv[1]; LIMIT = int(sys.argv[sys.argv.index("--limit") + 1]) if "--limit" in sys.argv else None
HI = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday"; PR = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m"
LENS = (9, 20, 34, 50, 89, 200); WARM = {"4h": 400, "1h": 1400, "15m": 5200}
PAIRS = [(a, b) for i, a in enumerate(LENS) for b in LENS[i + 1:]]


def tf_snap(df, tf):
    """df: one key, one TF, sorted; cols day, open, high, low, close → EOD snapshot per day."""
    c = df.close.to_numpy(float); h = df.high.to_numpy(float); l_ = df.low.to_numpy(float)
    out = {"day": df.day.to_numpy(), "open": df.open.to_numpy(float), "close": c}
    for L in LENS: out[f"e{L}"] = pd.Series(c).ewm(span=L, adjust=False).mean().to_numpy()
    pc = np.r_[c[0], c[:-1]]; tr = np.maximum(h - l_, np.maximum(np.abs(h - pc), np.abs(l_ - pc)))
    out["atr"] = pd.Series(tr).ewm(alpha=1 / 14, adjust=False).mean().to_numpy()
    # bars since the last price seam: the intraday stores are on the raw (unadjusted) basis, so a split is a jump > 35 % bar to bar; the EMAs need re-warming after it
    jump = np.r_[False, (pc[1:] <= 0) | (np.abs(c[1:] / np.where(pc[1:] > 0, pc[1:], 1) - 1) > 0.35)]
    last = np.maximum.accumulate(np.where(jump, np.arange(len(c)), 0)); out["nbar"] = np.arange(len(c)) - last + 1
    S = pd.DataFrame(out); S = S.groupby("day", sort=False).tail(1)
    E = S[[f"e{L}" for L in LENS]].to_numpy(); S["spread"] = (E.max(1) - E.min(1)) / S.atr.where(S.atr > 0)
    S["order"] = sum((S[f"e{a}"] > S[f"e{b}"]).astype(float) for a, b in PAIRS) / len(PAIRS); S["warm"] = S.nbar >= WARM[tf]
    return S.drop(columns="nbar").set_index("day").add_suffix("_" + tf)


def load(key, tf):
    if SRC == "hist":
        x = CON[tf].execute("SELECT date, open, high, low, close FROM bars WHERE ticker = ? ORDER BY date", [key]).fetchdf()
        x["day"] = (pd.to_datetime(x.date) - pd.Timedelta(hours=5)).dt.strftime("%Y-%m-%d"); return x
    x = pd.read_parquet(f"{PR}/{tf}/{key}.parquet", columns=["day", "b", "open", "high", "low", "close"]).sort_values(["day", "b"]); x["day"] = x.day.astype(str); return x


if SRC == "hist":
    CON = {tf: duckdb.connect(f"{HI}/hist_{tf}.duckdb", read_only=True) for tf in ("15m", "1h", "4h")}
    keys = sorted(r[0] for r in CON["4h"].execute("SELECT DISTINCT ticker FROM bars").fetchall())
else:
    keys = sorted(set(os.path.basename(p)[:-8] for p in glob.glob(f"{PR}/4h/*.parquet")) & set(os.path.basename(p)[:-8] for p in glob.glob(f"{PR}/15m/*.parquet"))
                  & set(os.path.basename(p)[:-8] for p in glob.glob(f"{PR}/1h/*.parquet")))
if LIMIT: keys = keys[:LIMIT]
log(SRC, "keys", len(keys)); parts = []; nfail = 0
for q, k in enumerate(keys):
    try:
        F = {tf: tf_snap(load(k, tf), tf) for tf in ("4h", "1h", "15m")}
    except Exception as e:                                                       # noqa: BLE001
        nfail += 1; continue
    M = F["4h"].join(F["1h"], how="inner").join(F["15m"], how="inner")
    if not len(M): continue
    g = lambda c: M[c].to_numpy()
    r = pd.DataFrame({"key": k, "d": M.index.to_numpy()})
    r["warm"] = g("warm_4h") & g("warm_1h") & g("warm_15m")
    bear4 = (g("e200_4h") > g("e50_4h")) & (g("e50_4h") > g("e20_4h")) & (g("e20_4h") > g("e9_4h"))
    c15a = (g("e9_15m") > g("e20_15m")) & (g("e20_15m") > g("e50_15m")) & (g("e50_15m") < g("e200_15m"))
    c15b = (g("e20_15m") < g("e9_15m")) & (g("e200_15m") > g("e9_15m")) & (g("e50_15m") < g("e20_15m")) & (g("close_15m") > g("e50_15m"))
    r["k0"] = bear4 & (g("e9_1h") > g("e20_1h")) & (g("e20_1h") < g("e50_1h")) & c15a
    r["smxc"] = (bear4 & (g("close_4h") > g("e9_4h")) & (g("close_4h") > g("open_4h")) & (g("close_1h") > g("e9_1h")) & (g("e9_1h") > g("e20_1h"))
                 & (g("close_1h") > g("open_1h")) & c15b)
    for i, t in enumerate((2, 3, 4)): r[f"a4_{i + 1}"] = (g("order_4h") <= 0.2) & (g("spread_4h") <= t)
    for i, t in enumerate((0.2, 0.4, 0.6)): r[f"b1_{i + 1}"] = (g("e9_1h") > g("e20_1h")) & (g("order_1h") >= t)
    p = g("close_15m")
    r["orange"] = ((g("e200_1h") > g("e9_1h")) & (g("e9_1h") > g("e20_1h")) & (g("e20_1h") > g("e50_1h")) & (g("e200_4h") > g("e50_4h")) & (g("e50_4h") > g("e20_4h"))
                   & (g("e9_4h") > g("e20_4h")) & (g("e9_15m") > g("e20_15m")) & (g("e20_15m") > g("e50_15m")) & (g("e50_15m") > g("e200_15m")))
    r["ll"] = ((g("e50_4h") < g("e20_4h")) & (g("e20_4h") > g("e9_4h")) & (p > g("e50_4h")) & (p > g("e20_4h")) & (p > g("e9_1h")) & (g("e9_1h") < g("e50_1h"))
               & (g("e50_1h") > g("e20_1h")) & (g("e200_1h") < g("e50_1h")) & (g("e200_15m") > g("e50_15m")))
    r["up"] = ((g("e50_4h") < g("e20_4h")) & (g("e20_4h") < g("e9_4h")) & (p > g("e20_4h")) & (p > g("e200_4h")) & (g("e9_4h") > g("e200_4h")) & (p > g("e9_1h"))
               & (g("e9_1h") > g("e50_1h")) & (g("e50_1h") < g("e20_1h")) & (g("e200_1h") < g("e50_1h")) & (g("e20_15m") > g("e9_15m")) & (p > g("e200_15m")))
    r["upup"] = ((g("e200_4h") > g("e50_4h")) & (g("e50_4h") < g("e9_4h")) & (g("e20_4h") < g("e50_4h")) & (p > g("e50_4h")) & (g("e200_15m") < g("e50_15m"))
                 & (g("e50_15m") > g("e20_15m")) & (g("e20_15m") > g("e9_15m")) & (p < g("e9_15m")))
    r["c15_a"] = c15a; r["c15_b"] = c15b; r["c15_c"] = (g("spread_15m") <= 1.5) & (g("close_15m") > np.maximum(g("e9_15m"), g("e20_15m")))
    for tf in ("4h", "1h", "15m"): r[f"spread_{tf}"] = g(f"spread_{tf}").astype(np.float32); r[f"order_{tf}"] = g(f"order_{tf}").astype(np.float32)
    parts.append(r)
    if q % 500 == 0: log(q, k, len(r))
S = pd.concat(parts, ignore_index=True); assert not S.duplicated(["key", "d"]).any(), "duplicate (key, d)"
S.to_parquet(f"{H}/data/snap_{SRC}{'_test' if LIMIT else ''}.parquet", index=False)
w = S[S.warm]
M_ = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "source": SRC, "keys": len(keys), "failed": nfail, "rows": int(len(S)), "warm_rows": int(len(w)), "span": [S.d.min(), S.d.max()],
      "share_of_warm_%": {c: round(100 * float(w[c].mean()), 3) for c in ("orange", "ll", "up", "upup", "k0", "smxc", "a4_1", "a4_2", "a4_3", "b1_1", "b1_2", "b1_3", "c15_a", "c15_b", "c15_c")}}
json.dump(M_, open(f"{H}/data/meta_{SRC}{'_test' if LIMIT else ''}.json", "w"), indent=1); print(json.dumps(M_, indent=1)); log("done")
