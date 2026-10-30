"""DELIST_V1 step 1 — AUDIT (no outcome): how do series end in bars_hist_2026, how many are renames (same SEC CIK continues under a
new symbol within 10 calendar days), and how many otherwise-eligible signal bars does Book2's 61-bars-ahead rule drop."""
import os, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__))
F = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"; LAST = "2026-10-28"
c = duckdb.connect(); c.execute("SET memory_limit='6GB'")
S = c.execute(f"""SELECT ticker, any_value(sym) sym, min(d) s, max(d) e, count(*) n,
    arg_max(close, d) last_close, arg_max(volume, d) last_vol FROM '{F}' GROUP BY 1""").fetchdf()
R = pd.read_parquet(f"{H}/data/ref_tickers.parquet"); R["del_d"] = R.delisted_utc.astype(str).str[:10].where(R.delisted_utc.notna())
S["ended"] = S.e < "2026-10-01"
# CIK at the END of a series: ref entry with ticker == sym and delisted within ±10 days of the series end
end_map = {}
for t, g in R[R.del_d.notna()].groupby("ticker"):
    end_map[t] = list(zip(g.del_d, g.cik))
def cik_end(sym, e):
    best = None
    for dd, ck in end_map.get(sym, []):
        gap = abs((pd.Timestamp(dd) - pd.Timestamp(e)).days)
        if gap <= 10 and (best is None or gap < best[0]): best = (gap, ck)
    return best[1] if best else None
# CIK at the START of a series: ref entry with ticker == sym that is active or delisted after the start
start_map = {}
for t, g in R.groupby("ticker"):
    start_map[t] = list(zip(g.del_d, g.cik, g.active))
def cik_start(sym, s):
    cands = [(dd, ck) for dd, ck, act in start_map.get(sym, []) if (dd is None or dd != dd or dd >= s)]
    if not cands: return None
    cands.sort(key=lambda x: "9999" if (x[0] is None or x[0] != x[0]) else x[0]); return cands[0][1]
S["cik_end"] = [cik_end(a, b) if en else None for a, b, en in zip(S.sym, S.e, S.ended)]
S["cik_start"] = [cik_start(a, b) for a, b in zip(S.sym, S.s)]
# rename link: same CIK starts a different series within 10 calendar days after the end
st = S[S.cik_start.notna()].sort_values("s")
by_cik = {k: g[["ticker", "s"]].values.tolist() for k, g in st.groupby("cik_start")}
succ = []
for t, sym, e, ck, en in zip(S.ticker, S.sym, S.e, S.cik_end, S.ended):
    nxt = None
    if en and ck:
        for t2, s2 in by_cik.get(ck, []):
            if t2 != t and 0 < (pd.Timestamp(s2) - pd.Timestamp(e)).days <= 10: nxt = t2; break
    succ.append(nxt)
S["successor"] = succ
# shape of the last 20 bars of ended, non-renamed series
B = c.execute(f"""WITH x AS (SELECT ticker, d, close, high, low, volume, row_number() OVER (PARTITION BY ticker ORDER BY d DESC) rk FROM '{F}')
  SELECT ticker, max(high) h20, min(low) l20, arg_min(close, rk) c_last, arg_max(close, rk) c_first20, avg(volume) v20 FROM x WHERE rk <= 20 GROUP BY 1""").fetchdf()
S = S.merge(B, on="ticker", how="left")
S["range20"] = (S.h20 - S.l20) / S.c_last; S["chg20"] = S.c_last / S.c_first20 - 1
cat = np.select([~S.ended, S.successor.notna(), (S.c_last < 1) | (S.chg20 <= -0.5), S.range20 <= 0.03],
                ["active", "rename", "distress-like", "pinned (deal-like)"], "other end")
S["end_cat"] = cat
out = {"series": int(len(S)), "end_categories": S.end_cat.value_counts().to_dict(),
       "ended_with_cik": int(S.cik_end.notna().sum()), "ended": int(S.ended.sum())}
# signal bars dropped by the 61-bars-ahead rule (liquid bars, in an ended series, within the last 61 rows)
D = c.execute(f"""WITH x AS (SELECT ticker, d, close, avg_vol_20d av, row_number() OVER (PARTITION BY ticker ORDER BY d DESC) rk FROM '{F}')
  SELECT ticker, year(CAST(d AS DATE)) y, count(*) n FROM x WHERE rk <= 61 AND close >= 8 AND close*av >= 3e6 GROUP BY 1,2""").fetchdf()
D = D.merge(S[["ticker", "end_cat"]], on="ticker")
tot = c.execute(f"SELECT count(*) FROM '{F}' WHERE close >= 8 AND close*avg_vol_20d >= 3e6").fetchone()[0]
out["liquid_bars_total"] = int(tot)
out["liquid_bars_dropped_by_end_rule"] = D[D.end_cat != "active"].groupby("end_cat").n.sum().to_dict()
out["dropped_share_of_liquid"] = round(float(D[D.end_cat != "active"].n.sum() / tot), 4)
out["examples_rename"] = S[S.end_cat == "rename"][["ticker", "e", "successor"]].head(12).values.tolist()
out["examples_distress"] = S[S.end_cat == "distress-like"][["ticker", "e", "c_last", "chg20"]].head(8).values.tolist()
out["examples_pinned"] = S[S.end_cat == "pinned (deal-like)"][["ticker", "e", "c_last", "range20"]].head(8).values.tolist()
S.to_parquet(f"{H}/data/series_audit.parquet", index=False)
json.dump(out, open(f"{H}/AUDIT.json", "w"), indent=1, default=str)
for k, v in out.items(): print(k, v)
