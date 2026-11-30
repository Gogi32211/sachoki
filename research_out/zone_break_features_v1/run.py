"""ZONE_BREAK_FEATURES_V1 (descriptive discovery, 2026-11-30, user "ki, daiwye").
HV-zone breakout (causal): zone = [low, high] of a trigger bar j with volume >= 3 x avg_vol_20d within the last 120 bars; every close in (j, i)
<= high[j] and i - j >= 6; breakout = close[i] > high[j] (most recent qualifying j). Liquid lake rows (Book21-eligible).
Features: every lake atom with enough hits — on t, and 'any of t-5..t-1'; dense P:/C: values; 🎚 A/B/C deciles; zone/bar properties (quintiles cut on MINE).
Outcome: h20 market-excess M (primary), Book60 M, A2 (ATR-matched), hold-above (close[t+10] > zone top).
MINE 2004-12 discovers (BH-FDR q < 0.05 on day-cluster t), VERIFY 2013-21 confirms (same sign, >= half, |lift| >= 0.5 both), 2022-26 descriptive.
Survivor = |lift| >= 0.5 vs the breakout base in MINE and VERIFY, FDR, >= 12/18 years same sign (2004-21), >= 100 tickers."""
import os, sys, json, time
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
t0 = time.time(); st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days)
YR = np.array([int(x[:4]) for x in st.days]); yr = YR[day]
B = pd.read_parquet(paths.BARS, columns=["open", "high", "low", "close", "volume", "avg_vol_20d", "atr_14"])
o, h, l, c, v, av, atr = (B[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume", "avg_vol_20d", "atr_14")); del B
O = pd.read_parquet(paths.OUTCOMES, columns=["R_h20", "R_book60", "A_h20", "eligible"]); elig = O.eligible.to_numpy(bool)
def mkt(r):
    ok = elig & np.isfinite(r); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], r[ok], minlength=nd)
    return r - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
Mh = mkt(O.R_h20.to_numpy(float)); M60 = mkt(O.R_book60.to_numpy(float)); A2 = O.A_h20.to_numpy(float); del O

@njit(cache=False)
def detect(o, h, l, c, v, av, tid, LB, MINGAP, VX):
    n = len(c); zj = np.full(n, -1, np.int64)
    for i in range(1, n):
        lo = max(i - LB, 0)
        while lo < i and tid[lo] != tid[i]: lo += 1
        best = -1; runmax = -1e300                                   # walk back: runmax = max close in (j, i)
        for j in range(i - 1, lo - 1, -1):
            if i - j >= MINGAP and av[j] > 0 and v[j] >= VX * av[j] and runmax <= h[j] and c[i] > h[j]:
                best = j; break
            if c[j] > runmax: runmax = c[j]
        zj[i] = best
    return zj
zj = detect(o, h, l, c, v, av, tid, 120, 6, 3.0)
ev = np.flatnonzero((zj >= 0) & elig & np.isfinite(Mh)); j = zj[ev]
print("breakouts", len(ev), f"[{time.time()-t0:.0f}s]", flush=True)
@njit(cache=False)
def zone_props(ev, zj, h, l, c, tid):
    k = len(ev); touch = np.zeros(k); hold = np.full(k, np.nan)
    for q in range(k):
        i = ev[q]; j = zj[i]; t = 0
        for b in range(j + 1, i):
            if h[b] >= l[j]: t += 1
        touch[q] = t
        if i + 10 < len(c) and tid[i + 10] == tid[i]: hold[q] = 1.0 if c[i + 10] > h[j] else 0.0
    return touch, hold
touch, hold = zone_props(ev, zj, h, l, c, tid)
ed = day[ev]; ey = yr[ev]; et = tid[ev]
E = pd.DataFrame({"d": ed, "y": ey, "M": Mh[ev], "M60": M60[ev], "A2": A2[ev], "hold": hold})
P = {"MINE": (ey >= 2004) & (ey <= 2012), "VERIFY": (ey >= 2013) & (ey <= 2021), "HOLD": ey >= 2022}
# custom continuous properties → quintiles cut on MINE
cont = {"zone_age": ev - j, "touches": touch, "trig_volx": v[j] / av[j], "break_volx": v[ev] / av[ev],
        "gap_pct": (o[ev] / c[ev - 1] - 1) * 100, "range_atr": (h[ev] - l[ev]) / atr[ev], "dist_above_top": (c[ev] / h[j] - 1) * 100,
        "zone_width": (h[j] - l[j]) / c[j] * 100, "close_pos": (c[ev] - l[ev]) / np.maximum(h[ev] - l[ev], 1e-9)}
z = np.load(f"{ROOT}/research_out/row_score3/data_scores_freeze_v3.npz"); SC = {}
for k in "ABC":
    a = np.full(N, np.nan); a[z["el"]] = z[k]; s = pd.Series(a[ev]); cont[f"🎚{k}"] = s.groupby(ed).rank(pct=True).to_numpy()
FEAT = {}
for nm, x in cont.items():
    x = np.asarray(x, float); cuts = np.nanpercentile(x[P["MINE"]], [20, 40, 60, 80])
    qq = np.digitize(x, cuts); qq[~np.isfinite(x)] = -1
    for b in range(5): FEAT[f"{nm} q{b+1}"] = qq == b
for dn in [n for n in st.meta["dense"]] if isinstance(st.meta.get("dense"), list) else []:
    pass
for dn in ("P:ret5", "P:ret20", "P:ret60", "P:dd60", "P:pos20", "P:volr", "P:atrchg", "P:e20", "P:e50", "P:e200", "P:rsi", "C:band", "C:atrq", "C:rs", "C:spy"):
    a = np.asarray(st.dense_arr(dn))[ev]
    for val in np.unique(a[a >= 0]): FEAT[f"{dn}={int(val)}"] = a == val
mark = np.zeros(N, bool); prevok = [(ev - k >= 0) & (tid[np.maximum(ev - k, 0)] == et) for k in range(1, 6)]
nA = 0
for name, jdx in st.idx.items():
    if name.startswith(("P:", "C:")) or st.nrows[jdx] < 20000: continue
    r = st.atom_rows(name); mark[r] = True
    f0 = mark[ev]
    fw = np.zeros(len(ev), bool)
    for k in range(1, 6): fw |= prevok[k - 1] & mark[np.maximum(ev - k, 0)]
    mark[r] = False
    if f0[P["MINE"]].sum() >= 300: FEAT[f"{name} @t"] = f0
    if fw[P["MINE"]].sum() >= 300 and (fw != f0).sum() > 300: FEAT[f"{name} @t-5..t-1"] = fw
    nA += 1
print("features", len(FEAT), "atoms scanned", nA, f"[{time.time()-t0:.0f}s]", flush=True)

def lift(f, m, y="M"):
    """mean(y | f) − mean(y | ¬f) inside window m; day-cluster SE (conservative: ignores the within-day covariance)."""
    x = E[y].to_numpy(); ok = m & np.isfinite(x); a = ok & f; b = ok & ~f
    if a.sum() < 30 or b.sum() < 30: return np.nan, np.nan, int(a.sum())
    def var_mean(s):
        n = s.sum(); mu = x[s].mean(); dd = np.bincount(ed[s] , weights=x[s] - mu, minlength=nd); return mu, (dd ** 2).sum() / n ** 2
    ma, va = var_mean(a); mb, vb = var_mean(b)
    return ma - mb, (ma - mb) / np.sqrt(va + vb), int(a.sum())
rows = []
for nm, f in FEAT.items():
    lm, tm, nm_ = lift(f, P["MINE"]); lv, tv, nv = lift(f, P["VERIFY"]); lh, th, nh = lift(f, P["HOLD"])
    rows.append({"feature": nm, "n_mine": nm_, "lift_mine": lm, "t_mine": tm, "lift_verify": lv, "t_verify": tv, "n_verify": nv, "lift_hold": lh, "n_hold": nh})
R = pd.DataFrame(rows).dropna(subset=["t_mine"])
from math import erf, sqrt
R["p_mine"] = [2 * (1 - 0.5 * (1 + erf(abs(t) / sqrt(2)))) for t in R.t_mine]
R = R.sort_values("p_mine"); m_ = len(R); R["bh"] = (R.p_mine * m_ / np.arange(1, m_ + 1))[::-1].cummin()[::-1].clip(upper=1)
cand = R[(R.bh < 0.05) & (R.lift_mine.abs() >= 0.5) & (np.sign(R.lift_verify) == np.sign(R.lift_mine)) & (R.lift_verify.abs() >= np.maximum(0.5, R.lift_mine.abs() / 2))].copy()
out = []
for _, r in cand.iterrows():
    f = FEAT[r.feature]; s = np.sign(r.lift_mine); yy = []
    for y_ in range(2004, 2022):
        lm_, _, _ = lift(f, ey == y_)
        if np.isfinite(lm_): yy.append(np.sign(lm_) == s)
    tk = int(len(np.unique(et[f & (ey <= 2021)])))
    l60, _, _ = lift(f, ey <= 2021, "M60"); la2, _, _ = lift(f, ey <= 2021, "A2"); lho, _, _ = lift(f, ey <= 2021, "hold")
    out.append({**r.to_dict(), "years_same": f"{sum(yy)}/{len(yy)}", "years_ok": sum(yy) >= 12, "tickers": tk, "book60_lift_0421": l60,
                "A2_lift_0421": la2, "hold_lift_0421_pp": lho * 100 if np.isfinite(lho) else None, "share_events": float(f.mean())})
C = pd.DataFrame(out)
C["survivor"] = C.years_ok & (C.tickers >= 100) if len(C) else []
base = {p: {"n": int(m.sum()), "days": int(len(np.unique(ed[m]))), "M": round(float(E.M[m].mean()), 3), "M_med": round(float(E.M[m].median()), 3),
            "M60": round(float(E.M60[m].mean()), 3), "A2": round(float(E.A2[m].mean()), 3), "hold%": round(float(E.hold[m].mean() * 100), 1)} for p, m in P.items()}
print("BASE", json.dumps(base), flush=True)
print("tested", len(R), "FDR<0.05", int((R.bh < 0.05).sum()), "candidates", len(C), "survivors", int(C.survivor.sum()) if len(C) else 0, flush=True)
R.to_csv(f"{H}/all_features.csv", index=False); C.to_csv(f"{H}/candidates.csv", index=False)
json.dump({"base": base, "tested": int(len(R)), "fdr": int((R.bh < 0.05).sum()), "candidates": int(len(C)),
           "survivors": int(C.survivor.sum()) if len(C) else 0}, open(f"{H}/SUMMARY.json", "w"), indent=1)
pd.set_option("display.width", 250); pd.set_option("display.max_colwidth", 60)
if len(C):
    print(C[C.survivor].sort_values("lift_mine")[["feature", "n_mine", "lift_mine", "lift_verify", "lift_hold", "n_hold", "years_same", "tickers", "book60_lift_0421", "A2_lift_0421", "hold_lift_0421_pp", "share_events"]].round(3).to_string())
print(f"done [{time.time()-t0:.0f}s]")
# ── audit frame (post-hoc multivariate check of the survivor clusters; descriptive)
keep = ["C:atrq=4", "C:atrq=0", "zone_width q5", "dist_above_top q5", "P:ret20=4", "P:atrchg=4", "v4:_gt_ema20 @t", "v4:_gt_ema200 @t",
        "wyc_phase:MARKUP @t", "PHYS:S3U @t", "combo_sig:CONSO @t", "close_suffix:A @t", "T|v2|BUY @t", "T|v2|WATCH @t",
        "T|UDN★|lbal_star @t-5..t-1", "T|BUY|buy<40 @t", "C:band=2", "C:band=0", "GOG:G1P @t-5..t-1", "T|ACC-exit|NOT_ACC @t", "🎚A q5", "🎚A q1"]
AF = E.copy(); AF["tk"] = et
for k in keep:
    if k in FEAT: AF[k] = FEAT[k]
    else: print("no feature", k)
AF.to_parquet(f"{H}/audit_frame.parquet", index=False); print("audit frame saved")
