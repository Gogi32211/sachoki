"""WEEKLY_SPRING_DESC — DESCRIPTIVE only (not sealed, no verdict). User 2026-11-28: AMD 1W 23-Mar (upthrust) → 30-Mar (spring, close at
the high, weekly close above the base). How often does that weekly pair occur on 2004-26 and what follows?
Definitions fixed before any outcome was computed (base length 7 w was fitted to AMD's base — sensitivity 12 w / 20 % reported):
  base(t)  = weekly closes t-8..t-2 ; TIGHT = max/min-1 <= SPAN and close(t-1) <= base max (still inside at t-1)
  UT(t-1)  = high(t-1) > 1.02 * base max close  and close position(t-1) <= 0.33
  SPR(t)   = low(t) < low(t-1) and close position(t) >= 0.80
  WCB(t)   = close(t) > base max close
Stamp = the week's last trading day; entry next open (Monday). h20/h60 = close[t+h]/open[t+1]-1 in %; M = minus the same-day
liquid-500 mean; A2 = Book21 Book60 cell excess (date x price band x ATR quintile)."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/hist_1d_v1")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; B = bk.B
log("frame", n)
o, h, l, c = bk.o.astype(float), bk.h.astype(float), bk.l.astype(float), bk.c.astype(float); v = B.volume.to_numpy(float)
ent = o[np.minimum(np.arange(n) + 1, n - 1)]
def hz(k):
    i = np.arange(n); j = i + k; g = j < bk.ends_of; x = np.full(n, np.nan); x[g] = (c[j[g]] / ent[g] - 1) * 100; return x
H20, H60 = hz(20), hz(60)
dv = c * B.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
def dm(y, base):
    k = base & np.isfinite(y); s = pd.Series(y[k]).groupby(D[k]).mean(); return y - s.reindex(D).to_numpy()
M20, M60 = dm(H20, L500), dm(H60, L500)
# ── weekly bars ──
dayN = D.astype("datetime64[D]").astype(np.int64); wk = (dayN + 3) // 7
newg = np.r_[True, (tk[1:] != tk[:-1]) | (wk[1:] != wk[:-1])]; gid = np.cumsum(newg) - 1
G = pd.DataFrame({"g": gid, "o": o, "h": h, "l": l, "c": c, "v": v, "row": np.arange(n), "tk": tk})
W = G.groupby("g").agg(tk=("tk", "first"), o=("o", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), v=("v", "sum"), row=("row", "last"), nd=("row", "size"))
W["cp"] = ((W.c - W.l) / (W.h - W.l)).where(W.h > W.l)
gb = W.groupby("tk")
def sh(col, k): return gb[col].shift(k)
W["vr"] = W.v / gb["v"].transform(lambda s: s.shift(1).rolling(10, min_periods=10).mean())
out = {}
def arms(L, SPAN):
    cl = pd.concat([sh("c", k) for k in range(2, 2 + L)], axis=1)
    bmax, bmin = cl.max(axis=1, skipna=False), cl.min(axis=1, skipna=False)
    tight = (bmax / bmin - 1 <= SPAN) & (sh("c", 1) <= bmax)
    ut = (sh("h", 1) > 1.02 * bmax) & (sh("cp", 1) <= 0.33)
    spr = (W.l < sh("l", 1)) & (W.cp >= 0.80)
    wcb = W.c > bmax
    return {"TIGHT_base_week": tight, "WCB": tight & wcb, "SPR_inside": tight & spr & ~wcb, "SPR∧WCB": tight & spr & wcb,
            "UT_prev": tight & ut, "UT→SPR∧WCB (AMD)": tight & ut & spr & wcb, "UT→WCB (no spring)": tight & ut & wcb & ~spr}
yr = D.astype("U4").astype(int)
ERAS = [(2004, 2007), (2008, 2012), (2013, 2017), (2018, 2021), (2022, 2026)]
def stats(rows):
    rows = rows[np.isfinite(M20[rows])]
    if len(rows) < 15: return {"n": int(len(rows))}
    d = pd.Series(M20[rows]).groupby(D[rows]).mean()
    rng = np.random.default_rng(20261124); bs = [rng.choice(d.values, len(d)).mean() for _ in range(1000)]
    yy = pd.Series(M20[rows]).groupby(yr[rows]).mean(); yh = yy[(yy.index >= 2004) & (yy.index <= 2021)]
    pb = np.where(c[rows] < 21, "<21", np.where(c[rows] < 89, "21-89", ">=89"))
    return {"n": int(len(rows)), "days": int(len(d)), "tickers": int(len(np.unique(tk[rows]))),
            "raw20": round(float(np.nanmean(H20[rows])), 2), "raw20_med": round(float(np.nanmedian(H20[rows])), 2),
            "up20": round(float((H20[rows] > 0).mean() * 100), 1),
            "M20": round(float(M20[rows].mean()), 2), "M20_daymean": round(float(d.mean()), 2),
            "M20_ci": [round(float(np.percentile(bs, 2.5)), 2), round(float(np.percentile(bs, 97.5)), 2)],
            "M60": round(float(np.nanmean(M60[rows])), 2), "A2_book60": round(float(np.nanmean(bk.A2[rows])), 2),
            "yrs_pos_04_21": f"{int((yh > 0).sum())}/{len(yh)}",
            "eras": {f"{a}-{b}": (round(float(M20[rows][(yr[rows] >= a) & (yr[rows] <= b)].mean()), 2) if ((yr[rows] >= a) & (yr[rows] <= b)).sum() >= 15 else None) for a, b in ERAS},
            "bands": {k: (round(float(M20[rows][pb == k].mean()), 2), int((pb == k).sum())) for k in ("<21", "21-89", ">=89")}}
for tag, L, SPAN in (("primary_7w_15", 7, 0.15), ("sens_12w_20", 12, 0.20)):
    A = arms(L, SPAN); res = {}
    for name, m in A.items():
        r = W.row[m.fillna(False)].to_numpy()
        for uni, U in (("L500", L500), ("all_liquid", bk.ok)):
            rr = r[U[r]]
            res[f"{name} | {uni}"] = stats(rr)
        if name in ("WCB", "SPR∧WCB", "UT→SPR∧WCB (AMD)"):
            vr = W.vr[m.fillna(False)].to_numpy(); rr = r[L500[r]]; vv = vr[L500[r]]
            res[f"{name} | L500 vol<1x"] = stats(rr[vv < 1]); res[f"{name} | L500 vol>=1.5x"] = stats(rr[vv >= 1.5])
    out[tag] = res
    log(tag, "done")
# AMD check
ia = np.flatnonzero((B.sym.to_numpy() == "AMD") & (D == "2026-04-02"))
A = arms(7, 0.15); ga = gid[ia[0]] if len(ia) else None
out["AMD_2026-04-02_flags"] = {k: bool(A[k].fillna(False).iloc[ga]) for k in A} if ga is not None else "not found"
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
for tag in ("primary_7w_15", "sens_12w_20"):
    print("\n==", tag)
    for k, s in out[tag].items():
        if s.get("n", 0) < 15: print(f"{k:45s} n={s['n']}"); continue
        print(f"{k:45s} n={s['n']:6d} d={s['days']:5d} tk={s['tickers']:5d} raw20 {s['raw20']:+.2f} med {s['raw20_med']:+.2f} up {s['up20']:.0f}% | M20 {s['M20']:+.2f} dm {s['M20_daymean']:+.2f} {s['M20_ci']} | M60 {s['M60']:+.2f} A2 {s['A2_book60']:+.2f} | yrs {s['yrs_pos_04_21']} | eras {list(s['eras'].values())} | bands {s['bands']}")
print("\nAMD flags", out["AMD_2026-04-02_flags"]); log("end")
