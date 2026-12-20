"""TOUCH_CAL_V1 test — run: test.py <seal16>. Touch odds + P(up) calibration (see SPEC.md). Feature code copied from CONE_CAL_V1."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1")
import numpy as np, pandas as pd
from numba import njit
from scipy.stats import norm
import logging; logging.disable(logging.WARNING)
import hbook
from book2 import block_bound, STITCHED
from traded_price import traded_close
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; HS = SPEC["horizons"]; XS = SPEC["levels_X"]
T0 = time.time()
def log(*a): print(f"[{time.time()-T0:6.0f}s]", *a, flush=True)

B = pd.read_parquet(STITCHED, columns=["ticker", "sym", "d", "open", "high", "low", "close", "avg_vol_20d"])
B = B.sort_values(["ticker", "d"]).reset_index(drop=True)
n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy().astype(str)
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts).astype(np.int64); start_of = np.repeat(starts, ends - starts).astype(np.int64)
o, h, l, c = (B[x].to_numpy(float) for x in ("open", "high", "low", "close"))
dv = c * B.avg_vol_20d.to_numpy(float)
c_px, _ = traded_close(B.sym.to_numpy(), D, c, ends_of, frame_path=STITCHED)
log("frame", n, "rows", len(starts), "series")

# bad prints (HBook rule) in t..t+62
same = np.r_[False, tk[1:] == tk[:-1]]; pc = np.r_[np.nan, c[:-1]]; pc[~same] = np.nan
lo_ref = np.fmin(pc, c); hi_ref = np.fmax(pc, c)
bad = same & ((o < 0.5 * lo_ref) | (o > 2 * hi_ref) | (l < 0.5 * lo_ref) | (h > 2 * hi_ref))
cs = np.r_[0, np.cumsum(bad)]; j1 = np.minimum(np.arange(n) + 63, ends_of); badw = (cs[j1] - cs[np.arange(n)]) > 0
recon = np.isin(D, [str(x) for x in hbook.russell_recon_days(2003, 2026)])

lr = np.log(c / pc); lr[~same] = np.nan
bigjump = np.abs(lr) > np.log(2)

def rv(N):
    x = np.nan_to_num(lr); S1 = np.r_[0, np.cumsum(x)]; S2 = np.r_[0, np.cumsum(x * x)]
    i = np.arange(n); j = i + 1 - N                       # window rows j..i (lr defined from start+1)
    ok = j >= start_of + 1; jj = np.maximum(j, 0)
    s1 = S1[i + 1] - S1[jj]; s2 = S2[i + 1] - S2[jj]
    v = (s2 - s1 * s1 / N) / (N - 1); out = np.sqrt(np.clip(v, 0, None)); out[~ok] = np.nan; return out
rv20, rv60, rv120 = rv(20), rv(60), rv(120)
sig = np.sqrt(0.5 * rv20 ** 2 + 0.3 * rv60 ** 2 + 0.2 * rv120 ** 2)

@njit(cache=False)
def roll_max(c, starts, ends, W):
    out = np.empty(len(c))
    for s, e in zip(starts, ends):
        for i in range(s, e):
            m = -1.0
            for k in range(max(s, i - W + 1), i + 1):
                if c[k] > m: m = c[k]
            out[i] = m
    return out
hi250 = roll_max(c, starts, ends, 250)
Sc = np.r_[0, np.cumsum(c)]; ii = np.arange(n); jj = np.maximum(ii - 199, start_of)
sma200 = (Sc[ii + 1] - Sc[jj]) / (ii + 1 - jj)
hist_n = ii - start_of
log("features")

days = np.unique(D); dix = np.searchsorted(days, D)
VB = np.searchsorted([0.01, 0.015, 0.025, 0.04], sig, side="right")
dd = c / hi250 - 1; ddb = np.where(dd > -0.10, 0, np.where(dd > -0.35, 1, 2))
band4 = np.searchsorted([8, 21, 89], c_px, side="right")
STATE = (ddb * 2 + (c > sma200).astype(int)) * 4 + band4          # 0..23
base = (dix % 5 == 0) & (c_px >= 1) & (dv >= 1e6) & (hist_n >= 130) & np.isfinite(sig) & (sig > 0) & np.isfinite(rv20) \
       & ~badw & ~recon & (D >= "2004-01-01")

@njit(cache=False)
def path_ext(el, hi, lo, hz):
    mx = np.empty(len(el)); mn = np.empty(len(el))
    for k in range(len(el)):
        i = el[k]; a = -1e300; b = 1e300
        for j in range(i + 1, i + hz + 1):
            if hi[j] > a: a = hi[j]
            if lo[j] < b: b = lo[j]
        mx[k] = a; mn[k] = b
    return mx, mn

cj = np.r_[0, np.cumsum(bigjump)]
def brier(p, o): return (p - o) ** 2
out = {"seal": SEAL, "censored_share": {}, "h": {}}
for hz in HS:
    has = ii + hz < ends_of
    out["censored_share"][hz] = float(1 - (base & has).sum() / base.sum())
    el = np.flatnonzero(base & has).astype(np.int64)
    mx, mn = path_ext(el, h, l, hz)
    s = sig[el] * np.sqrt(hz); zmax = np.log(mx / c[el]) / s; zmin = np.log(mn / c[el]) / s
    up = (c[el + hz] > c[el]).astype(float)
    dend = D[el + hz]; dt = D[el]; yr = dt.astype("U4").astype(int); vb = VB[el]; st = STATE[el]
    jf = (cj[el + hz + 1] - cj[el + 1]) > 0
    TU = {X: (mx >= c[el] * (1 + X)).astype(float) for X in XS}
    TD = {X: (mn <= c[el] * (1 - X)).astype(float) for X in XS}
    thrU = {X: np.log(1 + X) / s for X in XS}; thrD = {X: np.log(1 - X) / s for X in XS}
    PU = {X: np.full(len(el), np.nan) for X in XS}; PD = {X: np.full(len(el), np.nan) for X in XS}
    PUc = {X: np.full(len(el), np.nan) for X in XS}; PDc = {X: np.full(len(el), np.nan) for X in XS}
    UC = np.full(len(el), np.nan); UB = np.full(len(el), np.nan)
    def tail_ge(sorted_tr, thr): return 1 - np.searchsorted(sorted_tr, thr, side="left") / len(sorted_tr)
    def tail_le(sorted_tr, thr): return np.searchsorted(sorted_tr, thr, side="right") / len(sorted_tr)
    for Y in range(2005, 2027):
        tr = dend < f"{Y}-01-01"; te = yr == Y
        if not te.any(): continue
        UB[te] = up[tr].mean()
        for v in range(5):
            mtr = tr & (vb == v); mte = te & (vb == v)
            if not mte.any(): continue
            sx = np.sort(zmax[mtr]); sn = np.sort(zmin[mtr]); uv = up[mtr].mean()
            for X in XS:
                PU[X][mte] = tail_ge(sx, thrU[X][mte]); PD[X][mte] = tail_le(sn, thrD[X][mte])
            for k in range(24):
                mt = mtr & (st == k); me = mte & (st == k)
                if not me.any(): continue
                if mt.sum() >= 2000:
                    sxc = np.sort(zmax[mt]); snc = np.sort(zmin[mt]); UC[me] = up[mt].mean()
                    for X in XS:
                        PUc[X][me] = tail_ge(sxc, thrU[X][me]); PDc[X][me] = tail_le(snc, thrD[X][me])
                else:
                    UC[me] = uv
                    for X in XS: PUc[X][me] = PU[X][me]; PDc[X][me] = PD[X][me]
    ok = np.isfinite(UB) & np.isfinite(PU[XS[0]])
    def cal(p, o, m):
        if m.sum() == 0: return None
        pm, om = p[m], o[m]; bins = np.minimum((pm * 10).astype(int), 9); ece = 0.0
        for b in range(10):
            mb = bins == b
            if mb.any(): ece += mb.mean() * abs(pm[mb].mean() - om[mb].mean())
        return {"pred": float(pm.mean() * 100), "real": float(om.mean() * 100), "diff_pp": float((pm.mean() - om.mean()) * 100),
                "ece_pp": float(ece * 100), "brier": float(brier(pm, om).mean()), "n": int(m.sum())}
    res = {}
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        lo_, hi_ = WIN[w]; mw = ok & (dt >= lo_) & (dend <= hi_)
        r = {"n": int(mw.sum()), "days": int(len(np.unique(dt[mw]))), "tickers": int(len(np.unique(tk[el][mw]))), "touch": {}}
        for X in XS:
            for side, P, Pc, O in (("up", PU[X], PUc[X], TU[X]), ("dn", PD[X], PDc[X], TD[X])):
                key = f"{side}{int(X*100)}"
                r["touch"][key] = {"VB_engine": cal(P, O, mw), "C_descr": cal(Pc, O, mw), "no_jump": cal(P, O, mw & ~jf),
                                   "VB": {v: cal(P, O, mw & (vb == v)) for v in range(5)},
                                   "band": {b: cal(P, O, mw & (band4[el] == b)) for b in range(4)}}
                e = r["touch"][key]["VB_engine"]
                log(hz, w, key, "pred", round(e["pred"], 2), "real", round(e["real"], 2), "ece", round(e["ece_pp"], 2),
                    "| C brier", round(r["touch"][key]["C_descr"]["brier"], 5), "VB brier", round(e["brier"], 5))
        bB, bC = brier(UB[mw], up[mw]), brier(UC[mw], up[mw])
        r["dir"] = {"up_rate": float(up[mw].mean() * 100), "brier_base": float(bB.mean()), "brier_C": float(bC.mean()),
                    "gain": float((bB - bC).mean()), "skill": float(1 - bC.mean() / bB.mean()),
                    "pUC_p5_p50_p95": [float(x) for x in np.percentile(UC[mw], [5, 50, 95])],
                    "share_48_52": float(((UC[mw] >= 0.48) & (UC[mw] <= 0.52)).mean())}
        if w != "HOLDOUT": r["dir"]["gain_block"] = block_bound(bB - bC, dt[mw], 0.025, +1)
        log(hz, w, "DIR", {k: (round(v, 5) if isinstance(v, float) else v) for k, v in r["dir"].items()})
        res[w] = r
    yrs = {}
    for Y in range(2005, 2027):
        m = ok & (yr == Y)
        if m.any(): yrs[Y] = {f"{sd}20": cal(P, O, m)["diff_pp"] for sd, P, O in (("up", PU[0.2], TU[0.2]), ("dn", PD[0.2], TD[0.2]))}
    res["years"] = yrs
    out["h"][hz] = res

h20 = out["h"][20]
share = h20["MINE"]["dir"]["share_48_52"]; STOP2 = share >= 0.90
fails = []
for hz in HS:
    for key, t in out["h"][hz]["VERIFY"]["touch"].items():
        for v, cv in t["VB"].items():
            if cv and cv["n"] >= 500 and abs(cv["diff_pp"]) > 2: fails.append(f"h{hz} {key} VB{v} {cv['diff_pp']:+.2f}")
ece_ok = all(t["VB_engine"]["ece_pp"] <= 2 for hz in HS for t in out["h"][hz]["VERIFY"]["touch"].values())
yok = sum(all(abs(h20["years"][Y][k]) <= 4 for k in ("up20", "dn20")) for Y in range(2005, 2022))
v1 = "CALIBRATED" if (not fails and ece_ok and yok >= 14) else "PARTIAL" if ece_ok else "FAIL"
dM, dV = h20["MINE"]["dir"], h20["VERIFY"]["dir"]
v2 = "STOP" if STOP2 else ("PASS" if dM["gain"] > 0 and dV["gain"] > 0 and dV["gain_block"] > 0 and dV["skill"] >= 0.005 else "NULL")
out["first_test_share_48_52"] = share; out["STOP_H2"] = STOP2
out["final"] = {"H1_TOUCH_CAL": {"verdict": v1, "vb_fails": fails, "ece_ok": ece_ok, "years_ok": yok},
                "H2_DIRECTION": {"verdict": v2, "MINE_gain": dM["gain"], "VERIFY_gain": dV["gain"], "VERIFY_block": dV["gain_block"],
                                 "VERIFY_skill": dV["skill"], "share_48_52_MINE": share}}
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, default=lambda x: int(x) if isinstance(x, np.integer) else float(x))
log("FINAL", json.dumps(out["final"], default=float))
