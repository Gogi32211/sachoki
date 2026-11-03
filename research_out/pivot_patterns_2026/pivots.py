"""PIVOT_PATTERNS_2026 — descriptive (user 2026-11-03): which 3-bar TZ+L patterns END on an LL pivot (turn up) and on an LH pivot
(turn down) in 2026, and how reliable they were in 2021-25. Williams 3-3 swing labels from the production Studio DB (one row per
ticker-day). For a pattern ending on bar t: precision = P(bar t is an LL / LH pivot | pattern) — usable in real time only as a
probability, because the pivot itself is known 3 bars later — lift = precision / base rate. 2026 = bars up to 2026-10-28 (labels
need 3 bars after)."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, f"{ROOT}/backend")
import pandas as pd
from studio.db import get_conn

for _ in range(120):
    try:
        c = get_conn(read_only=True); break
    except Exception:
        time.sleep(10)
c.execute("""CREATE TEMP TABLE s AS
WITH b AS (SELECT ticker, date, COALESCE(NULLIF(t_sig,''), NULLIF(z_sig,'')) tz_0, NULLIF(l_sig,'') lc_0, COALESCE(swing_type_3,'') sw
           FROM bars WHERE universe <> 'index' AND date <= DATE '2026-10-28'
           QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1),
w AS (SELECT ticker, date, sw, tz_0, lc_0, lag(tz_0,1) OVER p tz_1, lag(lc_0,1) OVER p lc_1, lag(tz_0,2) OVER p tz_2, lag(lc_0,2) OVER p lc_2
      FROM b WINDOW p AS (PARTITION BY ticker ORDER BY date))
SELECT CASE WHEN date >= DATE '2026-01-01' THEN '2026' WHEN date >= DATE '2021-07-01' THEN '2021-25' END per, sw, tz_0 AS tz,
       tz_2||lc_2||' → '||tz_1||lc_1||' → '||tz_0||lc_0 AS seq
FROM w WHERE tz_2 IS NOT NULL AND tz_1 IS NOT NULL AND tz_0 IS NOT NULL AND lc_2 IS NOT NULL AND lc_1 IS NOT NULL AND lc_0 IS NOT NULL
  AND date >= DATE '2021-07-01'""")
res = {}
for kind in ("LL", "LH"):
    base = c.execute(f"SELECT per, avg((sw='{kind}')::int) FROM s GROUP BY 1").df().set_index("per").iloc[:, 0]
    g = c.execute(f"SELECT per, seq, count(*) n, sum((sw='{kind}')::int) k FROM s GROUP BY 1,2").df()
    p26 = g[g.per == "2026"].set_index("seq"); p21 = g[g.per == "2021-25"].set_index("seq")
    t = p26.join(p21[["n", "k"]], rsuffix="_21", how="left").fillna({"n_21": 0, "k_21": 0})
    t["prec"] = t.k / t.n * 100; t["lift"] = t.prec / (base["2026"] * 100)
    t["prec_21"] = (t.k_21 / t.n_21 * 100).where(t.n_21 > 0); t["lift_21"] = t.prec_21 / (base["2021-25"] * 100)
    t["share_of_pivots"] = t.k / t.k.sum() * 100
    top_prec = t[t.n >= 30].sort_values(["prec", "n"], ascending=False).head(10)
    top_common = t.sort_values("k", ascending=False).head(10)
    # does 2026 precision rank carry over? rank corr over patterns with n >= 30 in both
    j = t[(t.n >= 30) & (t.n_21 >= 100)]
    ic = float(j.prec.corr(j.prec_21, method="spearman")) if len(j) > 20 else None
    # how the 2026 top-10-by-precision did in 2021-25 (pooled)
    tp = top_prec[top_prec.n_21 > 0]
    pooled21 = float(tp.k_21.sum() / tp.n_21.sum() * 100) if len(tp) else None
    # placebo-ish: top-10 by precision chosen on 2021-25 → pooled precision in 2026
    t21 = p21[p21.n >= 100].assign(prec=lambda d: d.k / d.n * 100).sort_values("prec", ascending=False).head(10)
    back = p26.reindex(t21.index).dropna()
    fwd26 = float(back.k.sum() / back.n.sum() * 100) if len(back) else None
    tz1 = c.execute(f"SELECT per, tz, count(*) n, avg((sw='{kind}')::int)*100 prec FROM s GROUP BY 1,2 HAVING count(*) >= 500").df()
    tzt = tz1[tz1.per == "2026"].set_index("tz").join(tz1[tz1.per == "2021-25"].set_index("tz")[["prec"]], rsuffix="_21").sort_values("prec", ascending=False)
    res[kind] = {"base_rate_2026": round(base["2026"] * 100, 2), "base_rate_2021_25": round(base["2021-25"] * 100, 2), "pivots_2026": int(t.k.sum()),
                 "top10_precision_2026": top_prec[["n", "k", "prec", "lift", "n_21", "prec_21", "lift_21"]].round(2).reset_index().to_dict("records"),
                 "top10_most_common_2026": top_common[["n", "k", "share_of_pivots", "prec", "lift", "prec_21"]].round(2).reset_index().to_dict("records"),
                 "rank_corr_precision_2026_vs_2021_25": round(ic, 3) if ic is not None else None, "patterns_compared": int(len(j)),
                 "2026_top10_pooled_precision_in_2021_25": round(pooled21, 2) if pooled21 else None,
                 "2021_25_top10_pooled_precision_in_2026": round(fwd26, 2) if fwd26 else None,
                 "single_bar_tz_2026_vs_2021_25": tzt.round(2).head(8).reset_index().to_dict("records")}
    print(f"\n=== {kind}: base 2026 {base['2026']*100:.2f} % · 2021-25 {base['2021-25']*100:.2f} % · pivots 2026 {int(t.k.sum())} · rank corr {res[kind]['rank_corr_precision_2026_vs_2021_25']} ({len(j)})")
    print("top by precision 2026:\n", top_prec[["n", "k", "prec", "lift", "n_21", "prec_21", "lift_21"]].round(1).to_string())
    print("2026 top-10 pooled precision in 2021-25:", res[kind]["2026_top10_pooled_precision_in_2021_25"], "| 2021-25 top-10 → 2026:", res[kind]["2021_25_top10_pooled_precision_in_2026"])
    print("most common at the pivot 2026:\n", top_common[["n", "k", "share_of_pivots", "prec", "lift", "prec_21"]].round(1).to_string())
    print("single bar TZ:\n", tzt.round(1).head(8).to_string())
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
