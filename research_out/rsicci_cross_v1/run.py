"""RSICCI_CROSS_V1 — the sealed run (SPEC.md, 9eb26ed). One run; HOLDOUT descriptive."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21, verdict_v2                                              # noqa: E402
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
ALPHA = 0.05 / 3
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; R2 = b.R2; tk = b.tk
o, h, l, c = b.o, b.h, b.l, b.c
log("Book21 eligible", int(b.ok.sum()))

# ---- codes (for H2)
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-12-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IS NOT NULL""").fetchdf()
con.close()
fi = b.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
shp = k & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - h[j] / l[j]) < 1e-3)
CODE = np.full(n, "", dtype=object); CODE[fi[shp]] = X.code.to_numpy()[shp]; del X
CODE = CODE.astype("U4"); log("codes", int((CODE != "").sum()))

# ---- RSI / CCI(20) app formula per chain
rsi = b.rsi.astype(float)
tp = pd.Series((h + l + c) / 3.0); g = pd.Series(tk)
sma = tp.groupby(g).transform(lambda s: s.rolling(20, min_periods=20).mean())
md = (tp - sma).abs().groupby(g).transform(lambda s: s.rolling(20, min_periods=20).mean())
cci = ((tp - sma) / (0.015 * md.replace(0, 1e-10))).to_numpy()
sp = np.r_[False, tk[1:] == tk[:-1]]
prsi = np.where(sp, np.r_[np.nan, rsi[:-1]], np.nan); pcci = np.where(sp, np.r_[np.nan, cci[:-1]], np.nan)
IN = (rsi > 50) & (cci > 0); PIN = (prsi > 50) & (pcci > 0)
U = b.ok & np.isfinite(A2) & np.isfinite(rsi) & np.isfinite(cci) & np.isfinite(prsi) & np.isfinite(pcci)
X1 = U & IN & ~PIN
# deep oversold in t-20..t-1 of the same chain
OS = ((rsi < 40) & (cci < -100)).astype(np.int32)
cs = np.cumsum(OS); start = np.r_[0, np.flatnonzero(~sp[1:]) + 1]; chain_start = np.repeat(start, np.diff(np.r_[start, n]))
idx = np.arange(n); lo_ = np.maximum(idx - 20, chain_start)
cnt = (np.r_[0, cs][idx] - np.r_[0, cs][lo_])           # OS count over [lo_, t-1]
AFT = cnt > 0
FAM = {"H1_X": X1, "H2_X_T6": X1 & (CODE == "T6"), "H3_X_after_oversold": X1 & AFT}
WIN = {w: b.in_window(idx, *r) for w, r in W.items()}
MV = WIN["MINE"] | WIN["VERIFY"]
log("events", {f: {w: int((E & M).sum()) for w, M in WIN.items()} for f, E in FAM.items()})

mA = lambda m: round(float(A2[m].mean()), 3) if m.any() else None
res = {"spec": "SPEC.md (9eb26ed)", "protocol": b.protocol, "shape_check_pass_share": round(float(shp.sum() / max(k.sum(), 1)), 4),
       "U": {w: int((U & M).sum()) for w, M in WIN.items()}, "U_A2": {w: mA(U & M) for w, M in WIN.items()}}

# ---- deciding first test
ft = {f: mA(E & WIN["MINE"]) for f, E in FAM.items()}
STOP = all((v is None) or v < 0.3 for v in ft.values())
res["first_test"] = {"MINE_A2": ft, "STOP": bool(STOP)}; log("first test", res["first_test"])

# ---- verdicts
Y = D.astype("U4"); res["tests"] = {}
for f, E in FAM.items():
    m = E & MV; r = verdict_v2(A2[m], D[m], tk[m], ALPHA, mine_sign=np.sign(A2[E & WIN["MINE"]].mean()))
    r.update({w: mA(E & M) for w, M in WIN.items()}); r["n_HOLDOUT"] = int((E & WIN["HOLDOUT"]).sum())
    r["median_A2_MV"] = round(float(np.nanmedian(A2[m])), 3)
    r["yearly"] = {k_: round(float(v), 2) for k_, v in pd.Series(A2[m]).groupby(Y[m]).mean().items()}
    if STOP:
        r["verdict"] = "NULL"
    elif not (r["MINE"] > 0 and r["VERIFY"] > 0):
        r["verdict"] = "WEAK" if r["verdict"] in ("SUPPORTED", "WEAK") and r["mean"] >= 0.3 else "NULL"
    pb = {}
    for bnd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89")):
        pb[bl] = {w: mA(E & M & (b.band == bnd)) for w, M in WIN.items()}
    r["price_bands"] = pb
    res["tests"][f] = r
    log(f, r["verdict"], "mean", r["mean"], "bound", r["block_bound"], "M/V/H", r["MINE"], r["VERIFY"], r["HOLDOUT"], "yrs", r["years_sign"])

# ---- controls (descriptive)
rsi_x = U & (rsi > 50) & (prsi <= 50) & (cci <= 0)
cci_x = U & (cci > 0) & (pcci <= 0) & (rsi <= 50)
same_bar = X1 & (prsi <= 50) & (pcci <= 0)
rsi_first = X1 & (prsi > 50) & (pcci <= 0)
cci_first = X1 & (pcci > 0) & (prsi <= 50)
ctrl = {"in_zone_not_transition": U & IN & PIN, "RSI_only_cross": rsi_x, "CCI_only_cross": cci_x,
        "X_both_same_bar": same_bar, "X_RSI_already_CCI_completes": rsi_first, "X_CCI_already_RSI_completes": cci_first,
        "T6_in_zone_not_transition": U & IN & PIN & (CODE == "T6"), "T6_all": U & (CODE == "T6"),
        "zone_after_oversold_not_transition": U & IN & PIN & AFT, "after_oversold_any_bar": U & AFT}
res["controls"] = {k_: {w: {"n": int((m & M).sum()), "A2": mA(m & M)} for w, M in WIN.items()} for k_, m in ctrl.items()}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
