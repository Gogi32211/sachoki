"""HL_TO_HH — descriptive (user 2026-11-03): HL pivot lows (a higher low) whose NEXT pivot HIGH is a HH (the up-trend continues)
vs the next high is a LH (it fails). Williams 3-3, production Studio DB, one row per ticker-day, 2021-07..2026-10-28; HLs without a
next pivot high yet are dropped. Same layout as LL_TO_HL: base share, profile (bars to the high, rise HL → high, how far above the
previous high), 3-bar TZ+L pattern ending on the HL bar → P(HH), stability 2026 vs 2021-25, trade at the HL confirmation (t+3)."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from studio.db import get_conn

for _ in range(120):
    try:
        c = get_conn(read_only=True); break
    except Exception:
        time.sleep(10)
L = c.execute("""
WITH b AS (SELECT ticker, date, low, high, COALESCE(NULLIF(t_sig,''), NULLIF(z_sig,'')) tz_0, NULLIF(l_sig,'') lc_0, COALESCE(swing_type_3,'') sw,
                  COALESCE(is_pivot_high_3, 0) ph
           FROM bars WHERE universe <> 'index' AND date >= DATE '2021-06-01' AND date <= DATE '2026-10-28'
           QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1),
w AS (SELECT *, row_number() OVER p rn, lag(tz_0,1) OVER p tz_1, lag(lc_0,1) OVER p lc_1, lag(tz_0,2) OVER p tz_2, lag(lc_0,2) OVER p lc_2
      FROM b WINDOW p AS (PARTITION BY ticker ORDER BY date)),
hi AS (SELECT ticker, rn AS hrn, high AS hhigh, sw AS hsw, lag(high) OVER (PARTITION BY ticker ORDER BY rn) prev_high
       FROM w WHERE sw IN ('HH','LH')),
lo AS (SELECT ticker, date, rn, low, tz_2||lc_2||' → '||tz_1||lc_1||' → '||tz_0||lc_0 seq, rn + 1 AS rn1 FROM w WHERE sw = 'HL' AND date >= DATE '2021-07-01')
SELECT lo.ticker, CAST(lo.date AS VARCHAR) date, lo.seq, hi.hsw nsw, hi.hrn - lo.rn bars_to_high,
       (hi.hhigh / lo.low - 1) * 100 rise_pct, (hi.hhigh / hi.prev_high - 1) * 100 vs_prev_high_pct
FROM lo ASOF JOIN hi ON lo.ticker = hi.ticker AND hi.hrn >= lo.rn1""").df()
L = L[L.nsw.notna()].copy()
L["per"] = np.where(L.date >= "2026-01-01", "2026", "2021-25"); L["hl"] = (L.nsw == "HH").astype(float)
print("HLs", len(L), L.groupby("per").hl.agg(["size", "mean"]).round(3).to_dict())
res = {"n_HL": L.groupby("per").size().to_dict(), "share_next_HH": L.groupby("per").hl.mean().round(4).to_dict()}
res["profile"] = L.groupby(["per", "nsw"]).agg(n=("hl", "size"), bars_to_high_med=("bars_to_high", "median"), rise_med=("rise_pct", "median"),
                                               vs_prev_high_med=("vs_prev_high_pct", "median")).round(2).reset_index().to_dict("records")
print(pd.DataFrame(res["profile"]).to_string())
g = L.groupby(["per", "seq"]).hl.agg(["size", "sum"]).reset_index()
a = g[g.per == "2026"].set_index("seq"); b = g[g.per == "2021-25"].set_index("seq")
t = a.join(b, rsuffix="_21", how="left").fillna({"size_21": 0, "sum_21": 0})
t["p26"] = t["sum"] / t["size"] * 100; t["p21"] = (t.sum_21 / t.size_21 * 100).where(t.size_21 > 0)
j = t[(t["size"] >= 20) & (t.size_21 >= 50)]
res["rank_corr_2026_vs_2021_25"] = round(float(j.p26.corr(j.p21, method="spearman")), 3) if len(j) > 20 else None
res["patterns_compared"] = int(len(j))
top = t[t["size"] >= 20].sort_values(["p26", "size"], ascending=False).head(10)
bot = t[t["size"] >= 20].sort_values(["p26", "size"]).head(10)
tp = top[top.size_21 > 0]; bp = bot[bot.size_21 > 0]
res["top10_2026_pooled_in_2021_25"] = round(float(tp.sum_21.sum() / tp.size_21.sum() * 100), 1)
res["bottom10_2026_pooled_in_2021_25"] = round(float(bp.sum_21.sum() / bp.size_21.sum() * 100), 1)
b21 = b[b["size"] >= 50].assign(p=lambda d: d["sum"] / d["size"]).sort_values("p", ascending=False)
fw = a.reindex(b21.index[:10]).dropna(); res["top10_2021_25_pooled_in_2026"] = round(float(fw["sum"].sum() / fw["size"].sum() * 100), 1)
bw = a.reindex(b21.index[-10:]).dropna(); res["bottom10_2021_25_pooled_in_2026"] = round(float(bw["sum"].sum() / bw["size"].sum() * 100), 1)
res["base"] = {"2026": round(L[L.per == "2026"].hl.mean() * 100, 1), "2021-25": round(L[L.per == "2021-25"].hl.mean() * 100, 1)}
res["top10"] = top[["size", "p26", "size_21", "p21"]].round(1).reset_index().to_dict("records")
res["bottom10"] = bot[["size", "p26", "size_21", "p21"]].round(1).reset_index().to_dict("records")
print("base HH share", res["base"], "| rank corr", res["rank_corr_2026_vs_2021_25"], f"({len(j)})",
      "| 2026 top10 → 21-25", res["top10_2026_pooled_in_2021_25"], "| bottom10 → 21-25", res["bottom10_2026_pooled_in_2021_25"],
      "| 21-25 top10 → 2026", res["top10_2021_25_pooled_in_2026"], "| 21-25 bottom10 → 2026", res["bottom10_2021_25_pooled_in_2026"])
print("TOP (most often → HH)\n", top[["size", "p26", "size_21", "p21"]].round(1).to_string())
print("BOTTOM (most often → LH)\n", bot[["size", "p26", "size_21", "p21"]].round(1).to_string())
from book2 import Book21
bk = Book21(first="2021-07-01", last="2026-10-28"); el = bk.ok & np.isfinite(bk.A2)
r = bk.rows_of("sym", L.ticker.to_numpy(), L.date.to_numpy())
L["r"] = r; L = L[r >= 0].copy(); L["rc"] = L.r + 3; L = L[L.rc < bk.ends_of[L.r]].copy()
L = L[el[L.rc]].copy(); L["A2"] = bk.A2[L.rc]; L["win"] = (bk.R2[L.rc] > 0).astype(float); L["R2"] = bk.R2[L.rc]
L = L[bk.in_window(L.rc.to_numpy(), "2021-07-01", "2026-10-28")]
st = lambda m: {"n": int(m.sum()), "win": round(float(L.win[m].mean() * 100), 1), "A2": round(float(L.A2[m].mean()), 2), "R2_med": round(float(L.R2[m].median()), 2)}
topset, botset = set(top.index), set(bot.index); t21 = set(b21.index[:10])
res["trade_at_confirmation"] = {per: {"all_HL": st(L.per == per), "HL_then_HH (hindsight)": st((L.per == per) & (L.hl == 1)),
                                      "HL_then_LH (hindsight)": st((L.per == per) & (L.hl == 0)), "2026_top10_patterns": st((L.per == per) & L.seq.isin(topset)),
                                      "2026_bottom10_patterns": st((L.per == per) & L.seq.isin(botset)), "2021_25_top10_patterns": st((L.per == per) & L.seq.isin(t21))}
                                for per in ("2021-25", "2026")}
print(json.dumps(res["trade_at_confirmation"], indent=1, ensure_ascii=False))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
