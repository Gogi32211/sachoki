"""CONE_CAL_V1 test — run: test.py <seal16>. Calibration of a 20/30-session price cone (see SPEC.md)."""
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
cens = {}
R = {}
for hz in HS:
    has = ii + hz < ends_of
    cens[hz] = float(1 - (base & has).sum() / base.sum())
    el = np.flatnonzero(base & has)
    y = np.log(c[el + hz] / c[el]); dend = D[el + hz]
    R[hz] = dict(el=el, y=y, dend=dend)
log("eligible", {hz: len(R[hz]["el"]) for hz in HS}, "censored share", cens)

# split-seam sensitivity flag: any |lr| > ln2 in t+1..t+h
cj = np.r_[0, np.cumsum(bigjump)]
def jumpflag(el, hz): return (cj[el + hz + 1] - cj[el + 1]) > 0

def pin(y, Q):  # y (n,), Q (n,7) in log units -> mean pinball x100 per row
    u = y[:, None] - Q; return (np.maximum(QS * u, (QS - 1) * u)).mean(1) * 100

out = {"seal": SEAL, "censored_share": cens, "h": {}}
for hz in HS:
    el, y, dend = R[hz]["el"], R[hz]["y"], R[hz]["dend"]
    s = sig[el] * np.sqrt(hz); z = y / s; vb = VB[el]; st = STATE[el]; dt = D[el]; yr = dt.astype("U4").astype(int)
    QA = (rv20[el] * np.sqrt(hz))[:, None] * norm.ppf(QS)[None, :]
    QB = np.full((len(el), len(QS)), np.nan); QC = QB.copy(); fb = 0
    for Y in range(2005, 2027):
        tr = dend < f"{Y}-01-01"; te = yr == Y
        if not te.any(): continue
        for v in range(5):
            m_tr = tr & (vb == v); qv = np.quantile(z[m_tr], QS)
            m_te = te & (vb == v); QB[m_te] = s[m_te, None] * qv[None, :]
            for k in range(24):
                mt = m_tr & (st == k); me = m_te & (st == k)
                if not me.any(): continue
                if mt.sum() >= 2000: QC[me] = s[me, None] * np.quantile(z[mt], QS)[None, :]
                else: QC[me] = QB[me]; fb += int(me.sum())
    ok = np.isfinite(QB).all(1)
    jf = jumpflag(el, hz)
    def cov(Q, m, lo, hi): return float(((y[m] >= Q[m, lo]) & (y[m] <= Q[m, hi])).mean() * 100)
    def block(Q, m):
        return {"cov50": cov(Q, m, 2, 4), "cov80": cov(Q, m, 1, 5), "cov90": cov(Q, m, 0, 6),
                "below10": float((y[m] < Q[m, 1]).mean() * 100), "above90": float((y[m] > Q[m, 5]).mean() * 100),
                "pinball": float(pin(y[m], Q[m]).mean()), "n": int(m.sum())}
    res = {"fallback_C_rows": fb}
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        lo, hi = WIN[w]
        mw = ok & (dt >= lo) & (dend <= hi)
        r = {"n": int(mw.sum()), "days": int(len(np.unique(dt[mw]))), "tickers": int(len(np.unique(tk[el][mw]))),
             "median_y_pct": float(np.median(y[mw]) * 100), "mean_y_pct": float(np.mean(y[mw]) * 100)}
        for nm, Q in (("A", QA), ("B", QB), ("C", QC)):
            r[nm] = block(Q, mw)
            r[nm]["VB"] = {v: block(Q, mw & (vb == v)) for v in range(5)}
            r[nm]["band"] = {b: block(Q, mw & (band4[el] == b)) for b in range(4)}
            r[nm]["no_jump"] = block(Q, mw & ~jf)
        pa, pb, pc_ = pin(y[mw], QA[mw]), pin(y[mw], QB[mw]), pin(y[mw], QC[mw])
        r["dAB"] = float((pa - pb).mean()); r["dBC"] = float((pb - pc_).mean())
        if w != "HOLDOUT":
            r["dAB_block"] = block_bound(pa - pb, dt[mw], 0.025, +1); r["dBC_block"] = block_bound(pb - pc_, dt[mw], 0.025, +1)
        res[w] = r
        log(hz, w, r["n"], "B cov50/80/90", round(r["B"]["cov50"], 2), round(r["B"]["cov80"], 2), round(r["B"]["cov90"], 2),
            "A cov80", round(r["A"]["cov80"], 2), "C cov80", round(r["C"]["cov80"], 2), "dAB", round(r["dAB"], 4), "dBC", round(r["dBC"], 4))
    yrs = {}
    for Y in range(2005, 2027):
        m = ok & (yr == Y)
        if m.any(): yrs[Y] = {nm: {"cov50": cov(Q, m, 2, 4), "cov80": cov(Q, m, 1, 5)} for nm, Q in (("A", QA), ("B", QB), ("C", QC))}
    res["years"] = yrs
    out["h"][hz] = res

# verdicts
h20, h30 = out["h"][20], out["h"][30]
first = {hz: out["h"][hz]["MINE"]["B"]["cov80"] for hz in HS}
STOP = any(not (78 <= v <= 82) for v in first.values())
def h1(meth):
    full = all(abs(out["h"][hz]["VERIFY"][meth]["VB"][v]["cov80"] - 80) <= 2 and abs(out["h"][hz]["VERIFY"][meth]["VB"][v]["cov50"] - 50) <= 2
               for hz in HS for v in range(5))
    ygood = sum(abs(h20["years"][Y][meth]["cov80"] - 80) <= 4 for Y in range(2005, 2022))
    pooled = all(abs(out["h"][hz]["VERIFY"][meth]["cov80"] - 80) <= 2 for hz in HS)
    return ("CALIBRATED" if full and ygood >= 14 else "PARTIAL" if pooled else "FAIL"), ygood
v1, yg = h1("B")
def hcomp(k, bk):
    m, v = h20["MINE"][k], h20["VERIFY"][k]; b = h20["VERIFY"][bk]
    return ("PASS" if m > 0 and v > 0 and b > 0 else "NULL"), {"MINE": m, "VERIFY": v, "VERIFY_block": b, "MINE_block": h20["MINE"][bk]}
v2, d2 = hcomp("dAB", "dAB_block"); v3, d3 = hcomp("dBC", "dBC_block")
if STOP: v1, v2, v3 = "STOP", "STOP", "STOP"
out["first_test_MINE_B_cov80"] = first; out["STOP"] = STOP
out["H1_C_descr"] = h1("C")
out["final"] = {"H1_CAL": {"verdict": v1, "years_ok": yg}, "H2_FAT": {"verdict": v2, **d2}, "H3_STATE": {"verdict": v3, **d3}}
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, default=lambda x: int(x) if isinstance(x, np.integer) else float(x))
log("FINAL", json.dumps(out["final"], default=float), "first", first)
