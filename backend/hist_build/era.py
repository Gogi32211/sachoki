"""hist_build/era.py — which long history the 20-year builders write (2026-12-26, user "ki, sheavse aklebuli nishnebi").

  default          the 20-year DB, 2003-09 … 2021-12 → data/hist/, cooccur_v3 table_parts_hist
  HIST_ERA=fill    the symbols the app DB lacks, 2021-07-02 … 2025-12-31 (hist_build/fill_input.py) → data/fill/, table_parts_fill
Same builders, same rules; only the roots and the date window change. Nothing here touches the app DB or the nightly's files."""
import os
FILL = os.environ.get("HIST_ERA") == "fill"
_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SD = "/Volumes/QUANT_RESEARCH/source_data"
R1D = f"{SD}/fill_1d" if FILL else f"{SD}/hist_1d"
HDB = f"{R1D}/studio_analytics_{'fill' if FILL else 'hist'}.duckdb"
HI = f"{R1D}/intraday"                                                   # hist_{15m,1h,4h}.duckdb
NAME = "fill" if FILL else "hist"
DIR = os.path.join(_ROOT, "data", NAME)
LO, HI_D = ("2021-07-01", "2025-12-31") if FILL else ("2004-01-02", "2021-12-31")
X3 = os.path.join(_ROOT, "research_out", "cooccur_v3", "data_extra")
TABLE = os.path.join(X3, f"table_parts_{NAME}")
INDEX_HDB = f"{SD}/hist_1d/studio_analytics_hist.duckdb"                  # SPY / sector ETF rows ≤ 2021 (the fill DB has none)


def index_closes(Z):
    """append the app DB's SPY / sector-ETF closes from 2022-01 to the 20-year ones (ticker, d, c)."""
    import duckdb, pandas as pd
    c = duckdb.connect(os.path.join(_ROOT, "data", "studio_analytics.duckdb"), read_only=True)
    A = c.execute("SELECT ticker, CAST(date AS VARCHAR)[:10] d, any_value(close) c FROM bars WHERE universe = 'index' AND date >= '2021-12-01' GROUP BY 1, 2").fetchdf(); c.close()
    A = A[A.ticker.isin(set(Z.ticker))]
    j = Z.merge(A, on=["ticker", "d"], suffixes=("", "_a")); dev = float((j.c / j.c_a - 1).abs().max()) if len(j) else 9.0
    assert len(j) and dev < 0.01, f"index closes of the two DBs disagree on the overlap: {dev:.4f}"
    return pd.concat([Z, A[A.d > Z.d.max()]], ignore_index=True)


def to_chain(df):
    """fill era: rows keyed by the raw symbol (ticker, date) → keyed by the lake chain, only on the days the fill covers (+ the parity sample)."""
    import pandas as pd
    m = pd.concat([pd.read_parquet(f"{R1D}/{x}.parquet") for x in ("missing", "parity")]).rename(columns={"sym": "ticker", "d": "date"})
    x = df.merge(m, on=["ticker", "date"], how="inner"); x["ticker"] = x.chain
    return x.drop(columns="chain")
