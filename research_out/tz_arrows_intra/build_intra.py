"""TZ_ARROWS_INTRA step 1 (user 2026-12-02 'igive logika gavaketot 4H da 1H' → 5-line plan → 'ki, daiwye').
Event table for 4H / 1H T/Z codes on the point-in-time liquid-500 (the PREVIOUS day's top 500 by close × avg_vol_20d among eligible lake bars).
Bars: regular session 09:30-16:00 ET (4H ×2, 1H ×7) from the existing stores — 2003-21 hist_{tf}.duckdb (READ_ONLY), 2022+ bars_from_1m.
Prices rescaled to the lake's daily basis per (ticker, day): factor = lake close / last intraday close of that day (split / basis seams).
Codes = backend/signal_engine.compute_signals on the continuous bar sequence; a code is valid only if the previous bar is the immediately
preceding bar (same day previous bin, or the previous lake day's last bin, same chain). Loaded days = universe days ± margins so the 20-bar
outcome and the 60-bar look-back never depend on staying in the liquid set.
Per event bar (universe day, any code incl. NONE): prev_row (lake row of the previous day = the atoms' day), day, bin, code, r20
(close[i+20] / open[i+1] − 1, %), EX (r20 − same day×bin mean of universe bars), pre20, pos60, best20, worst20, peak20.
Contract: codes vs the stored t_sig / z_sig of hist_{tf}.duckdb on 2004-21 universe bars ≥ 95 % else exit 1.
usage: build_intra.py <4h|1h> → data/events_<tf>.parquet + CONTRACT_<tf>.json"""
import os, sys, json, time, glob
import numpy as np, pandas as pd, duckdb
from numba import njit
TF = sys.argv[1]; H = os.path.dirname(os.path.abspath(__file__)); ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
from signal_engine import compute_signals, SIG_NAMES
K_BACK, K_FWD = {"4h": (31, 11), "1h": (10, 4), "15m": (4, 2)}[TF]   # lake days loaded before / after a universe day (60-bar look-back, 20-bar outcome)
TOPN = {"4h": 500, "1h": 500, "15m": 150}[TF]   # 15m (2026-12-03, PLAN_15M.md): previous-day liquid-150 — 500 names would be ~73 M bars, too big for 16 GB
HIST = f"/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_{TF}.duckdb"; NEW = f"/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/{TF}"
os.makedirs(f"{H}/data", exist_ok=True); t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
st = Store.get(); tid = np.asarray(st.tid).astype(np.int64); day = np.asarray(st.day).astype(np.int64); N = len(tid)
dstr = np.asarray([str(x)[:10] for x in st.days])
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
B = pd.read_parquet(paths.BARS, columns=["sym", "close", "avg_vol_20d"])
tick = B.sym.astype(str).str.split("~").str[0].to_numpy(); lc = B.close.to_numpy(float); av = B.avg_vol_20d.to_numpy(float); del B
rk = pd.Series(lc * av).where(elig & np.isfinite(lc * av)).groupby(day).rank(ascending=False, method="first").to_numpy()
L5 = elig & (rk <= TOPN)
same_next = np.r_[tid[1:] == tid[:-1], False]
uni = np.zeros(N, bool); uni[1:] = L5[:-1] & same_next[:-1]            # universe day = the day AFTER a liquid-500 day (same chain)
uni &= dstr[day] >= "2003-10-01"
log(f"universe days {int(uni.sum()):,}")
need = np.zeros(N, bool); u = np.flatnonzero(uni)
for k in range(-K_BACK, K_FWD + 1):
    j = u + k; ok = (j >= 0) & (j < N); j = j[ok]; need[j[tid[j] == tid[u[ok]]]] = True
NR = np.flatnonzero(need); log(f"rows to load {len(NR):,}")
need_df = pd.DataFrame({"ticker": tick[NR], "d": dstr[day[NR]], "row": NR.astype(np.int64)})
# ── load bars ──
parts = []
old = need_df[need_df.d <= "2021-12-31"]
con = duckdb.connect(HIST, read_only=True); con.register("need", old)
q = f"""SELECT n.row, b.date AS ts, b.open, b.high, b.low, b.close, COALESCE(NULLIF(b.t_sig, ''), NULLIF(b.z_sig, ''), 'NONE') AS app
        FROM bars b JOIN need n ON b.ticker = n.ticker AND CAST(b.date AS DATE) = CAST(n.d AS DATE)"""
P0 = con.execute(q).fetchdf(); con.close()
P0 = P0.sort_values(["row", "ts"]); P0["bin"] = P0.groupby("row").cumcount().astype(np.int8); P0 = P0.drop(columns=["ts"])
parts.append(P0); log(f"hist bars {len(P0):,}")
new = need_df[need_df.d >= "2022-01-01"]
for t, g in new.groupby("ticker"):
    f = f"{NEW}/{t}.parquet"
    if not os.path.exists(f): continue
    x = pd.read_parquet(f, columns=["day", "b", "open", "high", "low", "close"]); x["day"] = x.day.astype(str).str[:10]
    x = x.merge(g[["d", "row"]], left_on="day", right_on="d")
    if len(x): parts.append(pd.DataFrame({"row": x.row.to_numpy(np.int64), "open": x.open, "high": x.high, "low": x.low, "close": x.close,
                                          "app": "NA", "bin": x.b.astype(np.int8)}))
P = pd.concat(parts, ignore_index=True).sort_values(["row", "bin"]).reset_index(drop=True); del parts, P0
log(f"bars total {len(P):,}")
# ── rescale to the lake basis ──
# Fix 2026-12-02 19:50 (before any outcome was read): a per-day factor (official close / last intraday close) differs by the auction
# gap every day and broke the open-vs-previous-close ties at each day's first bar (4H contract 95.1 %, Z12 37 %). The factor is now
# CARRIED along the chain and changes only on a jump ≥ 3 % (split / basis seam).
r = P.row.to_numpy(np.int64); lastc = P.groupby("row").close.transform("last").to_numpy(float)
ur, ui = np.unique(r, return_index=True); fu = lc[ur] / lastc[ui]


@njit(cache=False)
def carry(ur, fu, tid):
    fc = fu.copy()
    for k in range(1, len(ur)):
        if tid[ur[k]] == tid[ur[k - 1]] and ur[k] == ur[k - 1] + 1 and np.isfinite(fc[k - 1]) and fc[k - 1] > 0 and abs(fu[k] / fc[k - 1] - 1) < 0.03:
            fc[k] = fc[k - 1]
    return fc


fc = carry(ur, fu, tid)
fac = fc[np.searchsorted(ur, r)]; okf = np.isfinite(fac) & (fac > 0)
for c_ in ("open", "high", "low", "close"): P[c_] = P[c_].to_numpy(float) * np.where(okf, fac, np.nan)
P = P[okf & np.isfinite(P.open.to_numpy())].reset_index(drop=True); r = P.row.to_numpy(np.int64); bn = P.bin.to_numpy(np.int64)
# ── continuity: previous bar must be the immediately preceding one ──
prev_ok = np.zeros(len(P), bool)
prev_ok[1:] = ((r[1:] == r[:-1]) & (bn[1:] == bn[:-1] + 1)) | ((r[1:] == r[:-1] + 1) & (tid[r[1:]] == tid[r[:-1]]) & (bn[1:] == 0))
seg = np.cumsum(~prev_ok)                                               # continuous segment id
S = compute_signals(P[["open", "high", "low", "close"]])
code = S.sig_name.to_numpy().astype(object); code[~prev_ok] = "NONE"; del S
# ── contract vs stored hist codes ──
yr_ = dstr[day[r]]
cm = (P.app.to_numpy() != "NA") & uni[r] & (yr_ >= "2004-01-01") & prev_ok
agree = float((code[cm] == P.app.to_numpy()[cm]).mean()) if cm.any() else 0.0
pc = pd.DataFrame({"a": P.app.to_numpy()[cm], "m": code[cm]})
fb = cm & (bn == 0); ob = cm & (bn > 0)
CON = {"tf": TF, "compared_bars": int(cm.sum()), "agree": round(agree, 4),
       "agree_first_bin": round(float((code[fb] == P.app.to_numpy()[fb]).mean()), 4), "agree_other_bins": round(float((code[ob] == P.app.to_numpy()[ob]).mean()), 4),
       "per_code": {k: round(float((g.a == g.m).mean()), 3) for k, g in pc.groupby("a") if len(g) >= 1000}, "pass": agree >= 0.95,
       "bars_per_day": P.groupby("row").size().value_counts().head(6).to_dict()}
json.dump(CON, open(f"{H}/CONTRACT_{TF}.json", "w"), indent=1, default=str); log("contract", {k: CON[k] for k in ("compared_bars", "agree", "agree_first_bin", "agree_other_bins", "pass")})
if not CON["pass"]:
    sys.exit(1)
# ── outcome + phase features on the continuous segments ──
o = P.open.to_numpy(float); c = P.close.to_numpy(float)


@njit(cache=False)
def feats(o, c, seg):
    n = len(c); out = np.full((n, 6), np.nan)
    for i in range(n):
        if i + 20 < n and seg[i + 20] == seg[i] and o[i + 1] > 0:
            out[i, 0] = (c[i + 20] / o[i + 1] - 1) * 100
            mx = -1.0; at = 0; mn = 1e18
            for j in range(1, 21):
                if c[i + j] > mx:
                    mx = c[i + j]; at = j
                mn = min(mn, c[i + j])
            out[i, 3] = (mx / o[i + 1] - 1) * 100; out[i, 4] = (mn / o[i + 1] - 1) * 100; out[i, 5] = at
        if i >= 60 and seg[i - 60] == seg[i] and c[i - 20] > 0:
            out[i, 1] = (c[i] / c[i - 20] - 1) * 100
            lo = c[i - 60:i + 1].min(); hi = c[i - 60:i + 1].max()
            out[i, 2] = (c[i] - lo) / (hi - lo) * 100 if hi > lo else np.nan
    return out


F = feats(o, c, seg.astype(np.int64))
E = uni[r]                                                              # event bars = universe days only
ev = pd.DataFrame({"prev_row": (r[E] - 1).astype(np.int32), "day": day[r[E]].astype(np.int32), "bin": bn[E].astype(np.int8), "code": code[E],
                   "r20": F[E, 0].astype(np.float32), "pre20": F[E, 1].astype(np.float32), "pos60": F[E, 2].astype(np.float32),
                   "best20": F[E, 3].astype(np.float32), "worst20": F[E, 4].astype(np.float32), "peak20": F[E, 5].astype(np.float32)})
ev["r20"] = ev.r20.clip(-95, 300)                                        # bad prints only
k = ev.r20.notna().to_numpy(); key = ev.day.to_numpy(np.int64) * 10 + ev.bin.to_numpy(np.int64)
mu = pd.Series(ev.r20.to_numpy()[k]).groupby(key[k]).mean()
ev["EX"] = (ev.r20.to_numpy() - mu.reindex(key).to_numpy()).astype(np.float32)
ev.to_parquet(f"{H}/data/events_{TF}.parquet", index=False)
vc = ev.code.value_counts()
log(f"events {len(ev):,} · with outcome {int(k.sum()):,} · codes {dict(vc.head(8))} · last day {dstr[ev.day.max()]}")
