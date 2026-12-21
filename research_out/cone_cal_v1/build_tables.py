"""CONE_CAL_V1 test — run: test.py <seal16>. Calibration of a 20/30-session price cone (see SPEC.md)."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = "build"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1")
import numpy as np, pandas as pd
from numba import njit
from scipy.stats import norm
import logging; logging.disable(logging.WARNING)
import hbook
from book2 import block_bound, STITCHED
from traded_price import traded_close
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; QS = np.array(SPEC["quantiles"]); HS = SPEC["horizons"]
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
# --- production tables: train on ALL matured eligible rows (method C with B fallback) ---
LAST = days[-1]; tables = {"built": time.strftime("%Y-%m-%d"), "frame_last": str(LAST), "quantiles": QS.tolist(),
          "vb_cuts": [0.01, 0.015, 0.025, 0.04], "dd_cuts": [-0.10, -0.35], "band_cuts": [8, 21, 89],
          "sigma_w": [0.5, 0.3, 0.2], "min_cell": 2000, "validated_h": [20, 30], "seal": "497a0b6e888e235e", "h": {}}
for hz in [5, 10, 15, 20, 25, 30]:
    el = np.flatnonzero(base & (ii + hz < ends_of)); y = np.log(c[el + hz] / c[el]); z = y / (sig[el] * np.sqrt(hz))
    vb = VB[el]; st = STATE[el]; t = {"B": {}, "C": {}}
    for v in range(5):
        m = vb == v; t["B"][str(v)] = {"q": np.quantile(z[m], QS).round(4).tolist(), "n": int(m.sum())}
        for k in range(24):
            mk = m & (st == k)
            if mk.sum() >= 2000: t["C"][f"{v}_{k}"] = {"q": np.quantile(z[mk], QS).round(4).tolist(), "n": int(mk.sum())}
    tables["h"][str(hz)] = t; log("h", hz, len(el), "C cells", len(t["C"]))
# --- touch tables (TOUCH_CAL_V1 seal 725fb325367899b1, method T_VB): quantile grid of sigma-normalised path max / min ---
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
GRID = np.linspace(0, 1, 1001); tables["touch"] = {"grid_n": 1001, "seal": "725fb325367899b1", "validated_h": [20, 30],
                                                   "warn_vb": [4], "h": {}}
for hz in (20, 30):
    el = np.flatnonzero(base & (ii + hz < ends_of)).astype(np.int64); mx, mn = path_ext(el, h, l, hz)
    s_ = sig[el] * np.sqrt(hz); zmax = np.log(mx / c[el]) / s_; zmin = np.log(mn / c[el]) / s_; vb = VB[el]
    tables["touch"]["h"][str(hz)] = {str(v): {"zmax": np.quantile(zmax[vb == v], GRID).round(4).tolist(),
                                              "zmin": np.quantile(zmin[vb == v], GRID).round(4).tolist(), "n": int((vb == v).sum())}
                                     for v in range(5)}
    log("touch", hz, len(el))
json.dump(tables, open(sys.argv[2], "w"))
log("wrote", sys.argv[2])
