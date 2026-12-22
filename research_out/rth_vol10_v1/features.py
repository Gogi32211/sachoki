"""RTH_VOL10_V1 / RTH_VOL10_SUB8_V1 — features WITHOUT outcomes. Session split of each daily bar (1m archive, backend/session_volume.py):
B = listed names (research store), C = delisted names (scratch build 2026-12-22, same code). B wins on the 1 overlapping key.
Writes data/svol.parquet: sym, d, rth_ratio (RTH vol / previous session's RTH vol), close_share (1 − ah_pct), ah_pct, ah_price_pct.
Knowable: RTH at 16:00 (or 13:00 on half days), AH by 20:00 of day t; Book21 enters at open t+1 → no lookahead."""
import os, pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
S = "/Volumes/QUANT_RESEARCH/source_data/research_features/session_volume"
cols = ["ticker", "date", "rth_v", "ah_pct", "rth_vol_ratio", "ah_price_pct"]
b = pd.read_parquet(f"{S}/daily.parquet", columns=cols).assign(src="B")
c = pd.read_parquet(f"{S}/daily_C.parquet", columns=cols).assign(src="C")
x = pd.concat([b, c], ignore_index=True).drop_duplicates(["ticker", "date"], keep="first")
x = x.rename(columns={"ticker": "sym", "date": "d", "rth_vol_ratio": "rth_ratio"})
x["close_share"] = 1 - x.ah_pct
x = x[["sym", "d", "src", "rth_v", "rth_ratio", "close_share", "ah_pct", "ah_price_pct"]]
x.to_parquet(f"{H}/data/svol.parquet", index=False)
print("rows", len(x), "syms", x.sym.nunique(), "B", int((x.src == "B").sum()), "C", int((x.src == "C").sum()), x.d.min(), x.d.max())
print("rth_ratio quantiles", x.rth_ratio.quantile([.5, .9, .99, .999]).round(2).to_dict(), "≥10:", int((x.rth_ratio >= 10).sum()))
