"""DELIST_V1 step 1b — price-continuity rename links (no outcome). Final rule (tuned in renames_tune.py vs its control: 629 links,
100 control links ≈ 16 % false): a non-pinned series A that ends on day E is linked to the UNIQUE series B that starts on the next
session with |open_B,first / close_A,last − 1| <= 2 % and volume ratio (B first 5 days / A last 20 days) in [0.5, 2].
False-match control: the same rule applied with B's start shifted by +40 sessions (a pairing that cannot be a rename)."""
import os, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); F = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet"
c = duckdb.connect(); c.execute("SET memory_limit='6GB'")
S = pd.read_parquet(f"{H}/data/series_audit.parquet")
S = S.drop(columns=[x for x in S.columns if x.startswith(("o_first", "v5", "si", "ei", "succ_"))])
first = c.execute(f"""WITH x AS (SELECT ticker, d, open, volume, row_number() OVER (PARTITION BY ticker ORDER BY d) rk FROM '{F}')
   SELECT ticker, arg_min(open, rk) o_first, avg(volume) v5 FROM x WHERE rk <= 5 GROUP BY 1""").fetchdf()
S = S.merge(first, on="ticker", how="left")
days = np.array(sorted(c.execute(f"SELECT DISTINCT d FROM '{F}'").fetchdf().d)); di = {d: i for i, d in enumerate(days)}
S["si"] = S.s.map(di); S["ei"] = S.e.map(di)
starts = S[["ticker", "si", "o_first", "v5"]].sort_values("si").reset_index(drop=True)
st_si = starts.si.to_numpy()


def link(shift):
    out = {}
    for t, ei, cl, v20, en, rg in zip(S.ticker, S.ei, S.c_last, S.v20, S.ended, S.range20):
        if not en or not (cl > 0) or rg <= 0.03: continue
        lo, hi = np.searchsorted(st_si, ei + 1 + shift), np.searchsorted(st_si, ei + 1 + shift, side="right")
        cands = []
        for k in range(lo, hi):
            r = starts.iloc[k]
            if r.ticker == t or not (r.o_first > 0) or not (v20 > 0): continue
            dp = abs(r.o_first / cl - 1); vr = r.v5 / v20
            if dp <= 0.02 and 0.5 <= vr <= 2: cands.append(r.ticker)
        if len(cands) == 1: out[t] = cands[0]
    return out


real = link(0); ctrl = link(40)
S["succ_price"] = S.ticker.map(real)
both = S.successor.notna() & S.succ_price.notna()
res = {"price_links": len(real), "false_match_control_links": len(ctrl),
       "cik_links": int(S.successor.notna().sum()), "agree_when_both": int((S.successor[both] == S.succ_price[both]).sum()), "both": int(both.sum()),
       "union_links": int((S.successor.notna() | S.succ_price.notna()).sum()),
       "FB": S.loc[S.ticker == "FB", ["e", "successor", "succ_price"]].values.tolist()}
S["succ_final"] = S.successor.where(S.successor.notna(), S.succ_price)
S.loc[S.succ_final.notna() & (S.end_cat != "active"), "end_cat"] = "rename"
res["end_categories_after"] = S.end_cat.value_counts().to_dict()
S.to_parquet(f"{H}/data/series_audit.parquet", index=False)
json.dump(res, open(f"{H}/RENAMES.json", "w"), indent=1, default=str); print(res)
