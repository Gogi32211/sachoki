"""Z10_1H (follow-up, user 2026-12-02 "1H △-c shevamowmot Z10-ze ufro detalurad").
Z10_SPLIT_V1 — DESCRIPTIVE (user 2026-12-01 "Z10 signali diferencireba … rsi, cci, BUY an 4H shemobruneba … gamovyot Z10
zrdis da Z10 klebis"). Z10 bars (zone_pcross daily tz == 'Z10', 2004-26; red bar after a gap up, close > prev close) split by:
RSI14 bin · CCI(20, hlc3) bin · BUY (v4 x_rev_buy_echo 🟢 / x_rev_buy_noecho ⚠️ / x_brk_buy 🔵) · 4H reversal today (x_h4_rev_today ▲)
· 1H (x_h1_rev_today △). Entry open t+1, plain win/loss h5/h10/h20, vs-mkt = minus same-day eligible mean; MFE/MAE 20 d.
Full eligible + liquid-500; eras 2004-12 / 2013-21 / 2022-26."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "high", "low", "close", "avg_vol_20d", "rsi_14"])
key = pd.DataFrame({"sym": Bx.sym.astype(str).to_numpy(), "d": Bx.d.astype(str).str[:10].to_numpy(), "i": np.arange(N)})
o, hi, lo, c, av, rsi = (Bx[k].to_numpy(float) for k in ("open", "high", "low", "close", "avg_vol_20d", "rsi_14")); del Bx
z = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz"])
z = z[z.tz.astype(str) == "Z10"]; z["sym"] = z.sym.astype(str); z["d"] = z.d.astype(str).str[:10]
j = key.merge(z[["sym", "d"]], on=["sym", "d"]); Z10 = np.zeros(N, bool); Z10[j.i.to_numpy()] = True
print("Z10 rows", len(z), "matched", len(j), flush=True)
tp = (hi + lo + c) / 3; g = pd.Series(tp).groupby(tid)
sma = g.transform(lambda s: s.rolling(20, min_periods=20).mean()).to_numpy()
mad = g.transform(lambda s: s.rolling(20, min_periods=20).apply(lambda x: np.abs(x - x.mean()).mean(), raw=True)).to_numpy()
cci = np.where(mad > 0, (tp - sma) / (0.015 * mad), np.nan)
def atom(n):
    m = np.zeros(N, bool)
    if n in st.idx: m[st.atom_rows(n)] = True
    else: print("missing", n)
    return m
GREEN, WARN, BRK, H4, H1 = (atom(f"v4:{k}") for k in ("x_rev_buy_echo", "x_rev_buy_noecho", "x_brk_buy", "x_h4_rev_today", "x_h1_rev_today"))
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
@njit(cache=False)
def path(o, hi, lo, tid, h):
    n = len(o); mfe = np.full(n, np.nan); mae = np.full(n, np.nan)
    for i in range(n - h):
        if tid[i + h] != tid[i] or o[i + 1] <= 0: continue
        e = o[i + 1]; mx = -1e9; mn = 1e9
        for k in range(i + 1, i + h + 1):
            if hi[k] / e - 1 > mx: mx = hi[k] / e - 1
            if lo[k] / e - 1 < mn: mn = lo[k] / e - 1
        mfe[i] = mx * 100; mae[i] = mn * 100
    return mfe, mae
R = {h: fwd(o, c, tid, h) for h in (5, 10, 20)}; MFE, MAE = path(o, hi, lo, tid, 20)
U = elig & np.isfinite(R[20])
def dm(x):
    ok = U & np.isfinite(x); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], x[ok], minlength=nd)
    return x - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
EX = {h: dm(R[h]) for h in R}
rk = pd.Series(c * av).where(U).groupby(day).rank(ascending=False, method="first").to_numpy(); UL = U & (rk <= 500)
rb = pd.cut(rsi, [-1, 30, 40, 50, 60, 70, 101], labels=["<30", "30-40", "40-50", "50-60", "60-70", "≥70"]).astype(str)
cb = pd.cut(cci, [-1e9, -200, -100, 0, 100, 200, 1e9], labels=["<-200", "-200..-100", "-100..0", "0..100", "100..200", "≥200"]).astype(str)
buy = np.where(GREEN, "🟢 REV+echo", np.where(WARN, "⚠️ REV no echo", np.where(BRK, "🔵 BRK", "no BUY")))
PER = {"2004-12": yr <= 2012, "2013-21": (yr >= 2013) & (yr <= 2021), "2022-26": yr >= 2022}
def st_(a):
    if len(a) < 30: return None
    r = R[20][a]; x = EX[20][a]
    return {"n": int(len(a)), "win%": round(float((r > 0).mean() * 100), 1), "PF": round(float(r[r > 0].sum() / max(-r[r <= 0].sum(), 1e-9)), 2),
            "med": round(float(np.median(r)), 2), "vsM20": round(float(x.mean()), 2), "vsM5": round(float(np.nanmean(EX[5][a])), 2),
            "vsM10": round(float(np.nanmean(EX[10][a])), 2), "up": round(float(np.nanmedian(MFE[a])), 1), "dn": round(float(np.nanmedian(MAE[a])), 1)}
samep = np.r_[False, tid[1:] == tid[:-1]]
def lag(m, k):
    out = np.zeros(N, bool); same = np.r_[np.zeros(k, bool), tid[k:] == tid[:-k]]; out[k:] = m[:-k]; return out & same
streak = H1.astype(int) + sum(lag(H1, k).astype(int) for k in (1, 2, 3))      # △ days in t-3..t
state = np.where(H4 & H1, "4H▲+1H△", np.where(H4, "4H▲ only", np.where(H1, "1H△ only", "neither")))
cc3 = np.where(cci <= -100, "CCI≤-100", np.where(cci >= 100, "CCI≥100", "CCI -100..100"))
rs3 = np.where(rsi < 40, "RSI<40", np.where(rsi >= 60, "RSI≥60", "RSI 40-60"))
GB = np.where(GREEN | WARN | BRK, "BUY", "noBUY")
def row(m):
    r = {pn: st_(np.flatnonzero(m & P)) for pn, P in PER.items()}
    yy = pd.Series(EX[20][m]).groupby(yr[m]).mean(); r["yrs>0"] = f"{int((yy > 0).sum())}/{len(yy)}"; return r
res = {"name": "Z10_1H", "tables": {}}
for un, UU in (("all", U), ("liquid500", UL)):
    base = Z10 & UU; T = {}
    for k in ("4H▲+1H△", "4H▲ only", "1H△ only", "neither"): T[f"A {k}"] = row(base & (state == k))
    for k in ("CCI≤-100", "CCI -100..100", "CCI≥100"): T[f"B 1H△ only · {k}"] = row(base & (state == "1H△ only") & (cc3 == k))
    for k in ("RSI<40", "RSI 40-60", "RSI≥60"): T[f"C 1H△ only · {k}"] = row(base & (state == "1H△ only") & (rs3 == k))
    for k in ("BUY", "noBUY"): T[f"D 1H△ only · {k}"] = row(base & (state == "1H△ only") & (GB == k))
    for k in (1, 2, 3, 4): T[f"E 1H△ streak {k} of t-3..t (no 4H)"] = row(base & ~H4 & H1 & (streak == k))
    T["F 1H△ yesterday, not today (no 4H)"] = row(base & ~H4 & ~H1 & lag(H1, 1))
    T["G 4H▲ yesterday, not today"] = row(base & ~H4 & lag(H4, 1))
    T["ALL Z10"] = row(base)
    res["tables"][un] = T
    print(f"\n######## {un}  (h20 vs mkt · win% · n per era | h5 h10 vs mkt (all eras) · yrs>0)")
    for k, r in T.items():
        cells = " | ".join(f"{r[p]['vsM20']:+.2f} {r[p]['win%']:.0f}% n{r[p]['n']}" if r.get(p) else "     n<30     " for p in PER)
        m5 = np.nanmean([r[p]['vsM5'] for p in PER if r.get(p)]); m10 = np.nanmean([r[p]['vsM10'] for p in PER if r.get(p)])
        print(f"  {k:38} {cells} | h5 {m5:+.2f} h10 {m10:+.2f} | {r['yrs>0']}")
json.dump(res, open(f"{H}/RESULT_1H.json", "w"), indent=1, ensure_ascii=False); print("wrote")
