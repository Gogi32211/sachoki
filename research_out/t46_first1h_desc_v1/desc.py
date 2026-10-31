"""T46_FIRST1H_DESC_V1 (user 2026-10-31 "daakavshire pirveli 1H kodebit") — DESCRIPTIVE: Book21 A2 of 1D T4 (after Z) / T6 (after T)
days split by the code of the day's first 1H bar. Same joins as T4_SAME_V1 / T6_H1RS_V1. No verdict."""
import os, sys, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21                                                          # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"
W = {"21-23": ("2021-07-02", "2023-12-29"), "24-26": ("2024-01-02", "2026-10-28")}
b = Book21(first="2021-01-04", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; o, h, l, c = b.o, b.h, b.l, b.c; idx = np.arange(n)
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute(f"ATTACH '{APP}/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2020-12-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IS NOT NULL""").fetchdf()
con.close()
fi = b.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
shp = k & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - c[j] / o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - h[j] / l[j]) < 1e-3)
CODE = np.full(n, "", dtype=object); CODE[fi[shp]] = X.code.to_numpy()[shp]; del X; CODE = CODE.astype("U4")
sp = np.r_[False, tk[1:] == tk[:-1]]; PREV = np.where(sp, np.r_[[""], CODE[:-1]], "")
x = duckdb.connect(f"{APP}/studio_1h.duckdb", read_only=True)
Hh = x.execute("""WITH b AS (SELECT ticker, date ts, CAST(date AS DATE) d, open, close, coalesce(nullif(t_sig,''), nullif(z_sig,''), '·') code
                             FROM bars QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe)=1)
                  SELECT ticker, CAST(d AS VARCHAR) d, arg_min(code, ts) c_first, arg_min(open, ts) o_first, arg_max(close, ts) cl_last
                  FROM b GROUP BY ticker, d""").fetchdf()
x.close()
fi = b.rows_of("sym", Hh.ticker.to_numpy(), Hh.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
ok1 = k & (np.abs(Hh.o_first.to_numpy() / o[j] - 1) < 0.01) & (np.abs(Hh.cl_last.to_numpy() / c[j] - 1) < 0.01)
F1 = np.full(n, "", dtype=object); F1[fi[ok1]] = Hh.c_first.to_numpy()[ok1]; F1 = F1.astype("U4"); del Hh
U = b.ok & (CODE != "") & np.isfinite(A2) & (F1 != "")
WIN = {w: b.in_window(idx, *r) for w, r in W.items()}
FAM = {"T4": U & (CODE == "T4") & np.char.startswith(PREV, "Z"), "T6": U & (CODE == "T6") & np.char.startswith(PREV, "T")}
res = {"all_days_with_1H": {w: round(float(A2[U & M].mean()), 3) for w, M in WIN.items()}}
for f, E in FAM.items():
    rows = []
    for fc in pd.Series(F1[E]).value_counts().index:
        m = E & (F1 == fc); r = {"first1H": fc, "share%": round(100 * m.sum() / E.sum(), 1)}
        for w, M in WIN.items():
            r[f"n {w}"] = int((m & M).sum()); r[f"A2 {w}"] = round(float(A2[m & M].mean()), 2) if (m & M).sum() else None
        mm = m & (WIN["21-23"] | WIN["24-26"]); r["A2 all"] = round(float(A2[mm].mean()), 2); r["med"] = round(float(np.nanmedian(A2[mm])), 2)
        r["first1H_all_days"] = round(float(A2[U & (F1 == fc) & (WIN["21-23"] | WIN["24-26"])].mean()), 2)
        rows.append(r)
    T = pd.DataFrame(rows); res[f] = {"family_A2": {w: round(float(A2[E & M].mean()), 3) for w, M in WIN.items()}, "n": int(E.sum()), "table": rows}
    print(f"\n== {f}: n {int(E.sum())}  family A2 {res[f]['family_A2']}")
    print(T[T["share%"] >= 1].to_string(index=False))
print("all 1H days", res["all_days_with_1H"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1)
