"""T6_MID_DESC_V1 (user 2026-10-31 "t*-T6, cci>0 da rsi>50 magram <65") — DESCRIPTIVE, no verdict: the region was already
visible in the T6_RSICCI_V1 grid (cells R50-60/R60-70 × C0..100/C>=100), so a seal would be contaminated."""
import os, sys, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21                                                          # noqa: E402
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; R2 = b.R2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2003-12-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IS NOT NULL""").fetchdf()
fi = b.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
shp = k & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - h[j] / l[j]) < 1e-3)
CODE = np.full(n, "", dtype=object); CODE[fi[shp]] = X.code.to_numpy()[shp]; del X; CODE = CODE.astype("U4")
sp = np.r_[False, tk[1:] == tk[:-1]]; PREV = np.where(sp, np.r_[[""], CODE[:-1]], "")
rsi = b.rsi.astype(float); tp = pd.Series((h + l + c) / 3.0); g = pd.Series(tk)
sma = tp.groupby(g).transform(lambda s: s.rolling(20, min_periods=20).mean())
md = (tp - sma).abs().groupby(g).transform(lambda s: s.rolling(20, min_periods=20).mean())
cci = ((tp - sma) / (0.015 * md.replace(0, 1e-10))).to_numpy()
U = b.ok & (CODE != "") & np.isfinite(A2) & np.isfinite(rsi) & np.isfinite(cci)
ZONE = (rsi > 50) & (rsi < 65) & (cci > 0)
T6x = U & (CODE == "T6") & np.char.startswith(PREV, "T")
WIN = {w: b.in_window(np.arange(n), *r) for w, r in W.items()}
Y = D.astype("U4")
def s(m):
    return {w: {"n": int((m & M).sum()), "A2": round(float(A2[m & M].mean()), 3), "medA2": round(float(np.nanmedian(A2[m & M])), 3),
                "R2": round(float(R2[m & M].mean()), 3), "win_A2>0": round(float((A2[m & M] > 0).mean() * 100), 1)} for w, M in WIN.items()}
E = T6x & ZONE
res = {"E_T6_in_zone": s(E), "T6_all": s(T6x), "T6_outside_zone": s(T6x & ~ZONE), "zone_any_bar": s(U & ZONE),
       "T5_T6_in_zone": s(E & (PREV == "T5")), "T9_T6_in_zone": s(E & (PREV == "T9")), "T2G_T6_in_zone": s(E & (PREV == "T2G"))}
for nm, lo_, hi_ in (("rsi50-55", 50, 55), ("rsi55-60", 55, 60), ("rsi60-65", 60, 65)):
    res[f"E_{nm}"] = s(T6x & (cci > 0) & (rsi > lo_) & (rsi < hi_) if lo_ == 50 else T6x & (cci > 0) & (rsi >= lo_) & (rsi < hi_))
for nm, lo_, hi_ in (("cci0-50", 0, 50), ("cci50-100", 50, 100), ("cci100-200", 100, 200), ("cci200+", 200, 1e9)):
    res[f"E_{nm}"] = s(T6x & (rsi > 50) & (rsi < 65) & (cci > lo_) & (cci <= hi_))
for bnd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89")):
    res[f"E_{bl}"] = s(E & (b.band == bnd))
m = E & (WIN["MINE"] | WIN["VERIFY"] | WIN["HOLDOUT"])
res["E_yearly"] = {k_: round(float(v), 2) for k_, v in pd.Series(A2[m]).groupby(Y[m]).mean().items()}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1)
for k_, v in res.items():
    if k_ == "E_yearly": print(k_, v); continue
    print(k_.ljust(18), "  ".join(f"{w[:4]} {x['A2']:+.2f} md{x['medA2']:+.1f} ({x['n']})" for w, x in v.items()))
