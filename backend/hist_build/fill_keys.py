"""hist_build/fill_keys.py — the last inputs of the FILL era that are keyed by the raw symbol.
  edges  data/fill/edge_codes_hist.parquet (chain) → data/fill/edge_fires_fill.parquet (symbol; fill days only, from the first day of the app's own
         data/brain_edge_fires.parquet) — read by analytics/n21_atoms.py as EDGEP:* fires
  tz     the TZ 1D / W / M / 4H / 1H tokens of the fill symbols from cooccur_v3 table_parts/tzrows_000.parquet (the arrow stores read the lake, so they
         cover these symbols once the lake holds the fill marks) → table_parts_fill/tzrows_000.parquet (chain)
usage: HIST_ERA=fill .venv/bin/python hist_build/fill_keys.py edges|tz"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
from hist_build import era
assert era.FILL
if sys.argv[1] == "edges":
    first = str(pd.read_parquet(f"{era._ROOT}/data/brain_edge_fires.parquet", columns=["d"]).d.min())[:10]
    E = pd.read_parquet(f"{era.DIR}/edge_codes_hist.parquet"); E["d"] = E.d.astype(str).str[:10]
    m = pd.read_parquet(f"{era.R1D}/missing.parquet"); E = E[E.d >= first].merge(m, left_on=["ticker", "d"], right_on=["chain", "d"])
    E = E[["sym", "d", "codes"]].rename(columns={"sym": "ticker"}).sort_values(["ticker", "d"]); assert not E.duplicated(["ticker", "d"]).any()
    E.to_parquet(f"{era.DIR}/edge_fires_fill.parquet", index=False); print("edge fires", len(E), E.d.min(), E.d.max(), E.ticker.nunique())
else:
    T = pd.read_parquet(f"{era.X3}/table_parts/tzrows_000.parquet"); T["date"] = T.date.astype(str).str[:10]
    T = era.to_chain(T)[["ticker", "date", "row", "token"]]; T.to_parquet(f"{era.TABLE}/tzrows_000.parquet", index=False)
    print("tz tokens", T.groupby("row").agg(n=("token", "size"), syms=("ticker", "nunique"), first=("date", "min"), last=("date", "max")).to_string())
