"""T6_PREV_DESC_V1 (user 2026-10-31 "marto t*-T6 barebi, yvela varianti"): Book21 A2 of T6 by the previous bar's T code. Descriptive."""
import os, sys, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21                                                          # noqa: E402
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c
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
U = b.ok & (CODE != "") & np.isfinite(A2)
WIN = {w: b.in_window(np.arange(n), *r) for w, r in W.items()}; Y = D.astype("U4")
E = U & (CODE == "T6") & np.char.startswith(PREV, "T")
res = {}
for pc in ["ALL"] + sorted(set(PREV[E])):
    m = E if pc == "ALL" else E & (PREV == pc)
    r = {w: {"n": int((m & M).sum()), "A2": round(float(A2[m & M].mean()), 3), "medA2": round(float(np.nanmedian(A2[m & M])), 3)} for w, M in WIN.items()}
    yy = pd.Series(A2[m]).groupby(Y[m]).mean(); r["years_pos"] = f"{int((yy > 0).sum())}/{len(yy)}"
    res[pc] = r
    print(pc.ljust(4), "  ".join(f"{w[:4]} {x['A2']:+.2f} md{x['medA2']:+.1f} ({x['n']})" for w, x in r.items() if w in W), r["years_pos"])
res["_all_U"] = {w: round(float(A2[U & M].mean()), 3) for w, M in WIN.items()}; print("all bars", res["_all_U"])
json.dump(res, open(f"{H}/PREV_RESULT.json", "w"), indent=1)
