"""TZ_ROWS_LAKE — the Superchart rows TZ 4H · TZ 1H · TZ W · TZ M and the daily ↑ ↓ arrows as lake marks (user 2026-12-14, after
REVERSAL_ANATOMY_V1: "exla Seiyvane yvela kvlevaSi" — these rows were on the chart but in no study, because the lake did not hold them).

Sources (the app's own stores — nothing is recomputed here):
  daily arrows  data/hist/tz_arrows_hist.parquet (2004 … 2020)        + data/tz_arrows.parquet (2021 →)        backend/tz_arrows.py
  TZ W / TZ M   data/hist/tz_arrows_tf_hist.parquet (2004 … 2017)     + data/tz_arrows_tf.parquet (2018 →)     backend/tz_arrows_tf.py
  TZ 4H / 1H    data/hist/tz_arrows_intra_hist.parquet (2004 … 2025-05) + data/tz_arrows_intra.parquet (2025-06 →) backend/tz_arrows_intra.py
Tokens (the (ticker, date, row, token) parts N0.3 reads; lake mark name = 'T|<row>|<token>'):
  row 'TZ 1D'          '↑' '↓' (any code)  and  '<code>↑' '<code>↓'                       — the arrow the Z / T/D chip carries
  row 'TZ W' / 'TZ M'  '<code>' on the period's LAST trading day, '<code>↑' '<code>↓', '↑' '↓'
  row 'TZ 4H' / 'TZ 1H' '↑' '↓' (any arrow bar of the day) and '<code>↑' '<code>↓'          — the bar's hour is not kept
The ★ / ☆ on a chip is the 🎚 row score A, not part of the arrow → not a token.
Knowability: a daily arrow uses lake atoms of bars ≤ t; a 4H / 1H arrow the PREVIOUS day's atoms + the day's own intraday bar; a W / M
code only complete periods, stamped on their last day. All are known at the close of t. The stores are built AFTER the nightly lake
(they read it), so the newest day enters the lake one night later.
Keys: hist era → the lake's `series` id of that (symbol, day); prod era → the raw symbol (what N0.3's key files carry).
usage (repo root): backend/.venv/bin/python research_out/tz_rows_lake/build.py hist|prod
  hist → research_out/cooccur_v3/data_extra/table_parts_hist/tzrows_000.parquet   (dates 2004-01-02 … 2021-12-31)
  prod → research_out/cooccur_v3/data_extra/table_parts/tzrows_000.parquet        (dates ≥ 2021-07-01; nightly, N0.2)"""
import os, sys, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); D = f"{ROOT}/data"
ERA = sys.argv[1]; assert ERA in ("hist", "prod")
LO, HI = ("2004-01-02", "2021-12-31") if ERA == "hist" else ("2021-07-01", "2100-01-01")
OUT = f"{ROOT}/research_out/cooccur_v3/data_extra/" + ("table_parts_hist" if ERA == "hist" else "table_parts")
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
AR = {"up": "↑", "dn": "↓"}


def read(files, cols):
    """files = [(path, first date it may hold, last date it may hold)]; only stores that can hold days of this era are read, and every
    one of them must exist and return rows (fail closed: a missing store must not silently empty the lake's TZ columns)."""
    parts = []
    for f, lo_, hi_ in files:
        if hi_ < LO or lo_ > HI:
            continue
        assert os.path.exists(f), f"store missing: {f}"
        X = pd.read_parquet(f, columns=cols); X["date"] = X.date.astype(str).str[:10]; X = X[(X.date >= LO) & (X.date <= HI)]
        assert len(X), f"store has no row in {LO} … {HI}: {f}"
        log("  read", os.path.basename(f), len(X), "rows", X.date.min(), "…", X.date.max()); parts.append(X)
    return pd.concat(parts, ignore_index=True)


def tokens(X, row, with_code):
    """→ (ticker, date, row, token), one line per distinct token of the day."""
    out = []
    a = X[X.arrow.isin(AR)]
    if len(a):
        s = a.arrow.map(AR)
        out.append(pd.DataFrame({"ticker": a.ticker.to_numpy(), "date": a.date.to_numpy(), "token": s.to_numpy()}))
        out.append(pd.DataFrame({"ticker": a.ticker.to_numpy(), "date": a.date.to_numpy(), "token": (a.code.astype(str) + s).to_numpy()}))
    if with_code and len(X):
        out.append(pd.DataFrame({"ticker": X.ticker.to_numpy(), "date": X.date.to_numpy(), "token": X.code.astype(str).to_numpy()}))
    if not out:
        return pd.DataFrame(columns=["ticker", "date", "row", "token"])
    T = pd.concat(out, ignore_index=True).drop_duplicates(); T["row"] = row
    return T[["ticker", "date", "row", "token"]]


parts = []
X = read([(f"{D}/hist/tz_arrows_hist.parquet", "2004-01-01", "2020-12-31"), (f"{D}/tz_arrows.parquet", "2021-01-01", "2100-01-01")], ["ticker", "date", "code", "arrow"])
parts.append(tokens(X, "TZ 1D", False)); log("TZ 1D", len(parts[-1]))
X = read([(f"{D}/hist/tz_arrows_tf_hist.parquet", "2004-01-01", "2018-01-01"), (f"{D}/tz_arrows_tf.parquet", "2018-01-02", "2100-01-01")], ["ticker", "date", "tf", "code", "arrow"])
nd = int(X.duplicated(["ticker", "date", "tf"]).sum()); assert nd == 0, f"{nd} duplicate (ticker, date, tf) rows in the W / M stores"
for tf, row in (("1w", "TZ W"), ("1m", "TZ M")):
    parts.append(tokens(X[X.tf == tf], row, True)); log(row, len(parts[-1]))
X = read([(f"{D}/hist/tz_arrows_intra_hist.parquet", "2004-01-01", "2025-05-31"), (f"{D}/tz_arrows_intra.parquet", "2025-06-01", "2100-01-01")], ["ticker", "date", "tf", "code", "arrow"])
for tf, row in (("4h", "TZ 4H"), ("1h", "TZ 1H")):
    parts.append(tokens(X[X.tf == tf], row, False)); log(row, len(parts[-1]))
T = pd.concat(parts, ignore_index=True)
if ERA == "hist":
    # hist DB rows are keyed by the series id; the stores carry the raw symbol with any '~' suffix dropped → resolve through the lake bars
    sys.path.insert(0, f"{ROOT}/backend")
    from analytics import paths
    L = pd.read_parquet(paths.BARS, columns=["sym", "series", "d"]); L = L[(L.d >= LO) & (L.d <= HI)]
    L["t"] = L.sym.astype(str).str.split("~").str[0]
    L = L.drop_duplicates(["t", "d"], keep="last")
    n0 = len(T); T = T.merge(L[["t", "d", "series"]], left_on=["ticker", "date"], right_on=["t", "d"], how="left")
    log("hist rows matched to a lake series %", round(100 * float(T.series.notna().mean()), 2), "| a series id differs from the symbol on", int((T.series.notna() & (T.series != T.ticker)).sum()))
    T = T[T.series.notna()]; T["ticker"] = T.series.astype(str); T = T[["ticker", "date", "row", "token"]].drop_duplicates()
T = T.sort_values(["ticker", "date", "row", "token"]).reset_index(drop=True)
for row_ in ("TZ 1D", "TZ W", "TZ M", "TZ 4H", "TZ 1H"):
    assert (T["row"] == row_).any(), f"no token for row {row_}"
T.to_parquet(f"{OUT}/tzrows_000.parquet.tmp", index=False); os.replace(f"{OUT}/tzrows_000.parquet.tmp", f"{OUT}/tzrows_000.parquet")   # one part, replaced atomically
log(ERA, "rows", len(T), "| dates", T.date.min(), "…", T.date.max(), "| tickers", T.ticker.nunique(), "| marks", T.groupby("row").token.nunique().to_dict())
