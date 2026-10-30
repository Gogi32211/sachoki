"""SEQ14_ZT1011_V1 — the sealed run (SPEC.md, 858e513). Stage A description + Stage B onsets; one run, HOLDOUT descriptive."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book2, verdict_v2                                              # noqa: E402
F26 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
MINE, VER, HOLD = ("2004-01-02", "2012-12-31"), ("2013-01-02", "2021-12-31"), ("2022-01-03", "2026-10-28")
ALPHA = 0.05 / 6; W14 = 14
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

# ---- stitched DB (sorted by ticker, date)
con = duckdb.connect(); con.execute("SET memory_limit='7GB'"); con.execute("SET threads=6")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = ("ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl, avg_vol_20d av, "
       "rsi_14 rsi, swing_type_3 sw, vol_bucket vb, (l_sig IS NOT NULL AND l_sig <> '') lflag")
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-09-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) ORDER BY ticker, d""").fetchdf()
con.close()
N = len(X); TKN, TID = np.unique(X.ticker.to_numpy(), return_inverse=True); DD = X.d.to_numpy()
CMAP = {"Z11": 1, "Z10": 2, "T10": 3, "T11": 4}
code = X.code.map(CMAP).fillna(0).astype(np.int8).to_numpy(); side = np.where(code == 0, 0, np.where(code <= 2, 1, 2)).astype(np.int8)
SWM = {"LL": 1, "HL": 2, "HH": 3, "LH": 4}; sw3 = X.sw.map(SWM).fillna(0).astype(np.int8).to_numpy()
rsi = X.rsi.to_numpy(float); vb = X.vb.fillna("").to_numpy(); lflag = X.lflag.fillna(False).to_numpy(bool)
dbo, dbh, dbl, dbc = (X[k].to_numpy(float) for k in ("o", "hi", "lo", "cl"))
liq = (dbc >= 8) & (dbc * X.av.to_numpy(float) >= 3e6)
del X
log("db rows", N, "tickers", len(TKN))


def same(k):          # row i and row i-k same ticker
    m = np.zeros(N, bool); m[k:] = TID[k:] == TID[:-k]; return m


# ---- window features
isQ = code > 0
n4 = isQ.astype(np.int16).copy(); cnt = {c_: (code == c_).astype(np.int16) for c_ in (1, 2, 3, 4)}
full = np.ones(N, bool)
for k in range(1, W14):
    s = same(k); full &= s
    n4[k:] += np.where(s[k:], isQ[:-k], 0)
    for c_ in cnt: cnt[c_][k:] += np.where(s[k:], code[:-k] == c_, 0).astype(np.int16)
rep = np.max(np.stack([cnt[c_] for c_ in (1, 2, 3, 4)]), axis=0)
pos = np.where(isQ, np.arange(N), -1); lastQ = np.maximum.accumulate(pos); prevQ = np.r_[-1, lastQ[:-1]]
okp = isQ & (prevQ >= 0); okp[okp] &= TID[prevQ[okp]] == TID[okp]
flip = np.zeros(N, bool); flip[okp] = side[prevQ[okp]] != side[okp]
swc = np.zeros(N, np.int16)
for k in range(0, W14 - 1):                       # j = t - k; count flip[j] if its previous Q bar is inside t-13..t
    j_ok = np.zeros(N, bool); j_ok[k:] = (flip[:N - k] & ((np.arange(k, N) - 13) <= prevQ[:N - k])) if k > 0 else (flip & (np.arange(N) - 13 <= prevQ))
    if k > 0: j_ok[k:] &= same(k)[k:]
    swc += j_ok
win_ok = full                                         # all 14 rows exist for the ticker
log("features done")

# ---- Stage A
ERA = np.select([DD < "2013-01-01", DD < "2022-01-01"], ["2004-12", "2013-21"], "2022-26"); A = liq & win_ok & (DD >= "2004-01-02")
zone = np.select([rsi < 30, rsi < 50, rsi < 70], ["<30", "30-50", "50-70"], ">=70")
stA = {"bars": int(A.sum())}
for nm, arr in (("n4", n4), ("rep", rep), ("sw", swc)):
    s = pd.Series(arr[A]); stA[f"{nm}_dist"] = {int(k): round(float(v), 4) for k, v in s.value_counts(normalize=True).sort_index().items()}
    stA[f"{nm}_by_era_mean"] = {e: round(float(arr[A & (ERA == e)].mean()), 3) for e in ("2004-12", "2013-21", "2022-26")}
    stA[f"{nm}_by_zone_mean"] = {z: round(float(arr[A & (zone == z)].mean()), 3) for z in ("<30", "30-50", "50-70", ">=70")}
for nm, cond in (("H1 n4>=4", n4 >= 4), ("H2 rep>=3", rep >= 3), ("H3 sw>=3", swc >= 3)):
    stA[f"share_{nm}"] = {e: round(float(cond[A & (ERA == e)].mean()), 4) for e in ("2004-12", "2013-21", "2022-26")}
    stA[f"share_{nm}_by_zone"] = {z: round(float(cond[A & (zone == z)].mean()), 4) for z in ("<30", "30-50", "50-70", ">=70")}
sel = np.flatnonzero(A & (n4 >= 3)); CH = np.array(["", "Z11", "Z10", "T10", "T11"])
parts = []
for k in range(W14 - 1, -1, -1):
    cc = code[sel - k]; parts.append(np.where(cc > 0, CH[cc], ""))
seq = pd.Series([" ".join(x for x in row if x) for row in zip(*parts)])
vc = seq.value_counts(); stA["n_windows_n4ge3"] = int(len(sel))
stA["top30_orderings"] = [[k, int(v), round(float(v / len(seq)), 4)] for k, v in vc.head(30).items()]
del parts, seq
log("stage A", {k: v for k, v in stA.items() if k.startswith("share_H")})

# ---- Book2 frame + join
bk = Book2(first="2004-01-02", last="2026-10-28", hist=F26)
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; o, h, l, c = bk.o, bk.h, bk.l, bk.c
FTK = np.unique(tk); FTC = np.searchsorted(FTK, tk); FD = np.unique(D); FDC = np.searchsorted(FD, D)
KEYS = FTC.astype(np.int64) * 10000 + FDC; ORD = np.argsort(KEYS, kind="stable"); SK = KEYS[ORD]
tkn = TKN[TID]; xt = np.searchsorted(FTK, tkn); ok = xt < len(FTK); ok[ok] &= FTK[xt[ok]] == tkn[ok]
xdc = np.searchsorted(FD, DD); okd = xdc < len(FD); okd[okd] &= FD[xdc[okd]] == DD[okd]
q = xt.astype(np.int64) * 10000 + xdc; pp = np.minimum(np.searchsorted(SK, q), len(SK) - 1); hit = ok & okd & (SK[pp] == q)
FI = np.where(hit, ORD[pp], -1); j = np.maximum(FI, 0)
shape = hit & (np.abs(dbc / dbo - c[j] / o[j]) < 1e-3) & (np.abs(dbh / dbl - h[j] / l[j]) < 1e-3)
FI = np.where(shape, FI, -1); del tkn, xt, xdc, q, pp, KEYS, SK, ORD
el_db = (FI >= 0) & win_ok; el_db[el_db] &= bk.ok[FI[el_db]] & np.isfinite(A2[FI[el_db]])
WM = np.zeros(N, bool); WV = WM.copy(); WH = WM.copy()
ii = np.flatnonzero(el_db)
WM[ii] = bk.in_window(FI[ii], *MINE); WV[ii] = bk.in_window(FI[ii], *VER); WH[ii] = bk.in_window(FI[ii], *HOLD)
log("joined eligible rows", int(el_db.sum()), "shape-ok share of DB rows", round(float(shape.mean()), 4))

CTRL = el_db & (n4 <= 1)
cm = {}
for wn, Wm in (("MINE", WM), ("VERIFY", WV), ("HOLDOUT", WH)):
    for z in ("<30", "30-50", "50-70", ">=70"):
        m = CTRL & Wm & (zone == z); cm[(wn, z)] = float(A2[FI[m]].mean())
res = {"spec": "SPEC.md (858e513)", "stageA": stA, "control_A2_by_window_zone": {f"{a}|{b}": round(v, 3) for (a, b), v in cm.items()}, "tests": {}}


def onset(cond):
    prev = np.r_[False, cond[:-1]] & same(1); on = cond & ~prev
    idx = np.flatnonzero(on); keep = np.zeros(N, bool); last_t, last_i = -1, -10**9
    for i in idx:
        if TID[i] == last_t and i - last_i < W14: continue
        keep[i] = True; last_t, last_i = TID[i], i
    return keep


xval = np.full(N, np.nan)
for wn, Wm in (("MINE", WM), ("VERIFY", WV), ("HOLDOUT", WH)):
    for z in ("<30", "30-50", "50-70", ">=70"):
        m = el_db & Wm & (zone == z); xval[m] = A2[FI[m]] - cm[(wn, z)]
HYP = {"H1_density": n4 >= 4, "H2_repetition": rep >= 3, "H3_alternation": swc >= 3}
EVM = {k: onset(v) & el_db for k, v in HYP.items()}
ft = {k: round(float(np.nanmean(xval[m & WM])), 3) for k, m in EVM.items()}
stop = all(abs(v) < 0.5 for v in ft.values())
res["first_test"] = {"MINE_mean_x": ft, "n_MINE": {k: int((m & WM).sum()) for k, m in EVM.items()}, "STOP": bool(stop)}; log("first test", res["first_test"])
Yd = DD.astype("U4")
for k, m in EVM.items():
    mv = m & (WM | WV); s = int(np.sign(ft[k]) or 1)
    r = verdict_v2(xval[mv], DD[mv], TID[mv], ALPHA, mine_sign=np.sign(ft[k]), side=s)
    r["MINE"] = ft[k]; r["VERIFY"] = round(float(np.nanmean(xval[m & WV])), 3); r["HOLDOUT"] = round(float(np.nanmean(xval[m & WH])), 3)
    r["n_HOLDOUT"] = int((m & WH).sum()); r["side"] = s
    r["yearly"] = {kk: round(float(v), 2) for kk, v in pd.Series(xval[mv]).groupby(Yd[mv]).mean().items()}
    if stop or np.sign(r["VERIFY"]) != s:
        r["verdict"] = "NULL" if stop else ("WEAK" if r["verdict"] in ("SUPPORTED", "WEAK") else "NULL")
    res["tests"][k] = r; log(k, r["verdict"], "mean", r["mean"], "M/V/H", r["MINE"], r["VERIFY"], r["HOLDOUT"], "bound", r["block_bound"], "yrs", r["years_sign"], "n", r["n"])

# ---- descriptive: pivots ahead, forward returns, MFE/MAE, breakdowns
nxt_low = np.zeros(N, bool); nxt_high = np.zeros(N, bool)
for k in range(1, 6):
    s = np.zeros(N, bool); s[:-k] = TID[:-k] == TID[k:]
    lo_k = np.zeros(N, bool); hi_k = np.zeros(N, bool); lo_k[:-k] = np.isin(sw3[k:], (1, 2)); hi_k[:-k] = np.isin(sw3[k:], (3, 4))
    nxt_low |= s & lo_k; nxt_high |= s & hi_k
rng = np.random.default_rng(20261030); csamp = CTRL & (rng.random(N) < 0.15)
fi_need = np.unique(FI[(csamp | np.logical_or.reduce(list(EVM.values()))) & el_db])
ends = bk.ends_of; FW = {}
el = np.flatnonzero(bk.ok)
for kf in (5, 10, 20):
    jj = np.minimum(np.arange(n) + kf, n - 1); okj = (np.arange(n) + kf < ends)
    fr = np.where(okj, (c[jj] / np.r_[o[1:], np.nan] - 1) * 100, np.nan)
    fx = np.full(n, np.nan); fx[el] = fr[el] - pd.Series(fr[el]).groupby([D[el], bk.band[el], bk.aq(el)]).transform("mean").to_numpy()
    FW[kf] = (fr, fx)
mfe = np.full(n, np.nan); mae = np.full(n, np.nan)
for i in fi_need:
    e_ = o[i + 1]; jend = min(i + 21, ends[i])
    if i + 1 < jend and e_ > 0: mfe[i] = (h[i + 1:jend].max() / e_ - 1) * 100; mae[i] = (l[i + 1:jend].min() / e_ - 1) * 100
log("descriptive arrays done")


def dstats(m):
    f = FI[m]
    return {"n": int(m.sum()), "pivot_low_5": round(float(nxt_low[m].mean()), 4), "pivot_high_5": round(float(nxt_high[m].mean()), 4),
            "pivot_any_5": round(float((nxt_low | nxt_high)[m].mean()), 4),
            **{f"fwd{kf}_raw": round(float(np.nanmean(FW[kf][0][f])), 3) for kf in FW}, **{f"fwd{kf}_x": round(float(np.nanmean(FW[kf][1][f])), 3) for kf in FW},
            "mfe20": round(float(np.nanmean(mfe[f])), 3), "mae20": round(float(np.nanmean(mae[f])), 3), "A2": round(float(np.nanmean(A2[f])), 3),
            "x_mean": round(float(np.nanmean(xval[m])), 3)}


desc = {}
for wn, Wm in (("MINE", WM), ("VERIFY", WV), ("HOLDOUT", WH)):
    desc[wn] = {"control_sample": dstats(csamp & Wm), **{k: dstats(m & Wm) for k, m in EVM.items()}}
res["descriptive"] = desc
brk = {}
for k, m in EVM.items():
    mv = m & (WM | WV); b = {}
    b["rsi_zone"] = {z: [int((mv & (zone == z)).sum()), round(float(np.nanmean(xval[mv & (zone == z)])), 3)] for z in ("<30", "30-50", "50-70", ">=70")}
    b["vol_bucket"] = {v: [int((mv & (vb == v)).sum()), round(float(np.nanmean(xval[mv & (vb == v)])), 3)] for v in ("W", "L", "N", "B", "VB")}
    b["L_present"] = {str(v): [int((mv & (lflag == v)).sum()), round(float(np.nanmean(xval[mv & (lflag == v)])), 3)] for v in (True, False)}
    bandv = np.full(N, -1); bandv[mv] = bk.band[FI[mv]]
    b["price_band"] = {bl: [int((mv & (bandv == bb)).sum()), round(float(np.nanmean(xval[mv & (bandv == bb)])), 3)] for bb, bl in ((0, "$8-21"), (1, "$21-89"), (2, ">=$89"))}
    brk[k] = b
res["breakdowns_MV"] = brk
res["verdict_summary"] = {k: v["verdict"] for k, v in res["tests"].items()} | {"first_test": "STOP" if stop else "pass"}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
