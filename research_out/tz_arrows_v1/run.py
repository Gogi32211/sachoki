"""TZ_ARROWS_V1 — DESCRIPTIVE with an honest split (user 2026-12-02: "yvela T da Z signalze gavaketot … isari zemot an qvemot").
For every TZ code (zone_pcross daily tz, 2004-26): 27 cells = MTF (4H ▲ x_h4_rev_today / 1H △ x_h1_rev_today / none) × CCI(20, hlc3)
(≤ −100 / mid / ≥ 100) × RSI14 (< 40 / 40-60 / ≥ 60). Arrow RULE chosen on 2004-12 ONLY (full eligible universe): cell mean h20
market-excess − the code's own 2004-12 mean ≥ +0.3 → ↑, ≤ −0.3 → ↓ (cell n ≥ 300). TEST on 2013-21 and 2022-26: pooled ↑ / neutral /
↓ means per code; KEEP the code's arrows only if ↑ > neutral > ↓ in BOTH test eras and (↑ − ↓) ≥ 0.3 in both. Liquid-500 descriptive."""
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
zz = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz"])
zz = zz[zz.tz.notna()]; zz["sym"] = zz.sym.astype(str); zz["d"] = zz.d.astype(str).str[:10]; zz["tz"] = zz.tz.astype(str)
j = key.merge(zz, on=["sym", "d"]); TZ = np.full(N, "", object); TZ[j.i.to_numpy()] = j.tz.to_numpy(); del key, zz, j
@njit(cache=False)
def cci20(h, l, c, tid):
    n = len(c); out = np.full(n, np.nan); tp = (h + l + c) / 3.0
    for i in range(n):
        if i < 19 or tid[i - 19] != tid[i]: continue
        m = 0.0
        for k in range(i - 19, i + 1): m += tp[k]
        m /= 20.0; md = 0.0
        for k in range(i - 19, i + 1): md += abs(tp[k] - m)
        md /= 20.0
        if md > 0: out[i] = (tp[i] - m) / (0.015 * md)
    return out
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
cci = cci20(hi, lo, c, tid); r20 = fwd(o, c, tid, 20); U = elig & np.isfinite(r20)
n_ = np.bincount(day[U], minlength=nd); s_ = np.bincount(day[U], r20[U], minlength=nd); EX = r20 - np.divide(s_, n_, out=np.full(nd, np.nan), where=n_ > 0)[day]
rk = pd.Series(c * av).where(U).groupby(day).rank(ascending=False, method="first").to_numpy(); UL = U & (rk <= 500)
def atom(n):
    m = np.zeros(N, bool); m[st.atom_rows(n)] = True; return m
H4, H1 = atom("v4:x_h4_rev_today"), atom("v4:x_h1_rev_today")
mtf = np.where(H4, "4H▲", np.where(H1, "1H△", "none"))
cc = np.where(cci <= -100, "CCI≤-100", np.where(cci >= 100, "CCI≥100", "CCImid"))
rs = np.where(rsi < 40, "RSI<40", np.where(rsi >= 60, "RSI≥60", "RSI40-60"))
cell = np.char.add(np.char.add(np.char.add(np.char.add(mtf.astype(str), "|"), cc.astype(str)), "|"), rs.astype(str))
ERA = np.where(yr <= 2012, 0, np.where(yr <= 2021, 1, 2))
codes = sorted(set(TZ[U]) - {""})
res = {"name": "TZ_ARROWS_V1", "codes": {}}
print(f"{'code':5} {'n04-12':>7} | rule ↑/↓ cells | TEST 2013-21 ↑ / 0 / ↓        | TEST 2022-26 ↑ / 0 / ↓        | keep | liquid ↑−↓ 13-21 / 22-26")
for code in codes:
    base = U & (TZ == code)
    if base.sum() < 3000: continue
    b0 = base & (ERA == 0); mu0 = float(EX[b0].mean())
    df = pd.DataFrame({"cell": cell[b0], "x": EX[b0]}).groupby("cell").x.agg(["mean", "size"])
    up = set(df[(df["size"] >= 300) & (df["mean"] - mu0 >= 0.3)].index); dn = set(df[(df["size"] >= 300) & (df["mean"] - mu0 <= -0.3)].index)
    arrow = np.where(np.isin(cell, list(up)), 1, np.where(np.isin(cell, list(dn)), -1, 0))
    out = {"n0": int(b0.sum()), "up_cells": sorted(up), "dn_cells": sorted(dn), "test": {}, "liquid": {}}
    ok = True
    for e in (1, 2):
        be = base & (ERA == e); t = {}
        for a in (1, 0, -1):
            m = be & (arrow == a); t[a] = (float(EX[m].mean()) if m.sum() >= 100 else np.nan, int(m.sum()))
        out["test"][e] = {"up": t[1], "neutral": t[0], "dn": t[-1]}
        if not (np.isfinite(t[1][0]) and np.isfinite(t[-1][0]) and t[1][0] > t[0][0] > t[-1][0] and t[1][0] - t[-1][0] >= 0.3): ok = False
        bl = UL & (TZ == code) & (ERA == e)
        u, d_ = bl & (arrow == 1), bl & (arrow == -1)
        out["liquid"][e] = round(float(EX[u].mean() - EX[d_].mean()), 2) if u.sum() >= 50 and d_.sum() >= 50 else None
    out["keep"] = ok; res["codes"][code] = out
    f = lambda t: f"{t[0]:+.2f}(n{t[1]})" if np.isfinite(t[0]) else "  n/a  "
    T1, T2 = out["test"][1], out["test"][2]
    print(f"{code:5} {out['n0']:7d} | {len(up):2d}/{len(dn):2d} | {f(T1['up'])} {f(T1['neutral'])} {f(T1['dn'])} | {f(T2['up'])} {f(T2['neutral'])} {f(T2['dn'])} | {'KEEP' if ok else '  - '} | {out['liquid'][1]} / {out['liquid'][2]}", flush=True)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); print("wrote")
