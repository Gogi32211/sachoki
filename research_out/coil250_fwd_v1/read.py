"""COIL250_FWD_V1 — the forward read (ONCE). usage (repo root):
    backend/.venv/bin/python research_out/coil250_fwd_v1/read.py <seal16>          (refuses before read_on_or_after; writes READ_LEDGER.json)
    backend/.venv/bin/python research_out/coil250_fwd_v1/read.py --dry LO HI        (pre-seal dry run on PAST fires: power / code check)"""
import os, sys, json, hashlib, time
H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_); ROOT = os.path.dirname(RO)
DRY = sys.argv[1] == "--dry"
if DRY:
    LO, HI = sys.argv[2], sys.argv[3]; HALVES = None
else:
    SEAL = hashlib.sha256(open(f"{H_}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
    SPEC = json.load(open(f"{H_}/spec.json")); W = SPEC["windows"]; LO, HI = W["FORWARD"]; HALVES = W["halves"]
    assert time.strftime("%Y-%m-%d") >= W["read_on_or_after"], "too early"
    assert not os.path.exists(f"{H_}/READ_LEDGER.json"), "already read"
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd
from numba import njit
from analytics.engine import Store
from analytics import paths
from hbook import S_


@njit(cache=False)
def trail_T(o, h, l, c, atrp, idx, ends_of, S, T):                     # = research_out/hold_horizon_v1/test.py trail_T (Book exit, time stop T)
    out = np.full(len(idx), np.nan); xb = np.full(len(idx), -1)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend: continue
        e = o[b + 1] * (1 + S)
        if not (e > 0): continue
        tr = atrp[b] * 12.0
        if not (tr == tr): continue
        tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + T + 1, jend); r = np.nan; q = b + 1
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd: r = o[q] / e - 1 - S; break
            if l[q] <= hd: r = -0.15 - S; break
            ts = pk * (1 - tr)
            if q > b + 1 and o[q] <= ts: r = o[q] / e - 1 - S; break
            if l[q] <= ts: r = ts / e - 1 - S; break
            pk = max(pk, h[q])
        if r != r: r = c[end - 1] / e - 1 - S; q = end - 1
        out[k] = r; xb[k] = q
    return out, xb


st = Store.get(); N = st.N; days = np.asarray(st.days); day = np.asarray(st.day).astype(np.int64); elig = np.asarray(st.elig)
B = pd.read_parquet(paths.BARS, columns=["ticker", "open", "high", "low", "close", "atr_14"])
assert len(B) == N
o, h, l, c = (B[x].to_numpy(float) for x in ("open", "high", "low", "close")); atrp = B.atr_14.to_numpy(float) / c
tkr = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tkr[1:] != tkr[:-1]) + 1]; ends = np.r_[starts[1:], N]
ends_of = np.repeat(ends, ends - starts).astype(np.int64)
last_day = len(days) - 1; ended = day[ends_of - 1] < last_day - 10                # series that stopped trading (exit at its last close)
lo, hi = np.searchsorted(days, LO), np.searchsorted(days, HI, side="right")
idx = np.arange(N)
base = elig & (day >= lo) & (day < hi) & ((idx + 251 <= ends_of) | ended)           # 250-bar exit determined (not right-censored)
el = np.flatnonzero(base).astype(np.int64)
R, HB = {}, {}
for T in (60, 250):
    r, xb = trail_T(o, h, l, c, atrp, el, ends_of, S_, T)
    R[T] = r * 100; HB[T] = np.where(xb >= 0, xb - el, np.nan)
D = day[el]; M = {T: R[T] - pd.Series(R[T]).groupby(D).transform("mean").to_numpy() for T in R}
fr = st.atom_rows("EDGEP:🧊CF"); isf = np.isin(el, fr)
x = (M[250] - M[60])[isf]; dd = D[isf]; k = np.isfinite(x); x, dd = x[k], dd[k]
s = pd.DataFrame({"d": dd, "x": x}).groupby("d").x.agg(["sum", "count"])
mean = float(s["sum"].sum() / s["count"].sum()) if len(s) else float("nan")
rng = np.random.default_rng(20261124); T_ = len(s); sv, cv = s["sum"].to_numpy(), s["count"].to_numpy(float); bs = []
for _ in range(2000):
    ix = np.empty(T_, np.int64); j = 0
    while j < T_:
        a = rng.integers(T_); L = rng.geometric(1 / 20); kk = min(L, T_ - j); ix[j:j + kk] = (a + np.arange(kk)) % T_; j += kk
    bs.append(sv[ix].sum() / cv[ix].sum())
lb = float(np.percentile(bs, 5)); se = float(np.std(bs))
ce = {T: float(np.nansum(M[T][isf]) / np.nansum(HB[T][isf]) * 60) for T in (60, 250)}
hv = []
for hh in (HALVES or []):
    a_, b_ = np.searchsorted(days, hh[0]), np.searchsorted(days, hh[1], side="right"); m_ = (s.index >= a_) & (s.index < b_)
    hv.append(float(s["sum"][m_].sum() / s["count"][m_].sum()) if m_.any() else float("nan"))
v = None if DRY else ("NULL" if not mean > 0 else
                      "CONFIRMED" if mean >= 0.19 and lb > 0 and T_ >= 150 and all(y > 0 for y in hv) and ce[250] >= ce[60] else
                      "WEAK" if all(y > 0 for y in hv) else "NULL")
Rz = {"window": [LO, HI], "lake_built": st.built, "fires": int(isf.sum()), "fire_days": T_, "delta_250_minus_60": round(mean, 3),
      "block_lb_5pct": round(lb, 3), "boot_se": round(se, 3), "mde_80pct": round(se * (1.645 + 0.84), 3),
      "M60": round(float(np.nanmean(M[60][isf])), 3), "M250": round(float(np.nanmean(M[250][isf])), 3),
      "R60_median": round(float(np.nanmedian(R[60][isf])), 3), "R250_median": round(float(np.nanmedian(R[250][isf])), 3),
      "CE60": round(ce[60], 3), "CE250": round(ce[250], 3), "held60": round(float(np.nanmean(HB[60][isf])), 1), "held250": round(float(np.nanmean(HB[250][isf])), 1),
      "halves": [round(y, 3) for y in hv], "verdict": v}
print(json.dumps(Rz, indent=1))
if not DRY:
    Rz["seal"] = SEAL; Rz["read"] = time.strftime("%FT%T"); json.dump(Rz, open(f"{H_}/READ_LEDGER.json", "w"), indent=1)
