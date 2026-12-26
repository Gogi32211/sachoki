"""hist_build/fill_tz_intra.py — 4H / 1H T/Z arrows of the FILL days (2021-07 … 2025-05) added to data/hist/tz_arrows_intra_hist.parquet.
Same code path as hist_arrows_rowscore.py (intra: bars_from_1m from 2022; intra_hist: hist_{tf}.duckdb for 2021), first
from the 4H / 1H bars of the fill (fill_1d/intraday), which hold 92 % of the missing days. Only days of missing.parquet
are added; every existing row stays as it is. Needs the lake atoms WITH the fill marks (an arrow reads the previous day's atoms)."""
import os, sys
os.environ.setdefault("HIST_ERA", "fill")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import duckdb, pandas as pd
from hist_build import hist_arrows_rowscore as H
import tz_arrows_intra as TI
st = H.Store.get(); P = os.path.join(H.OUT, "tz_arrows_intra_hist.parquet")
old = pd.read_parquet(P); last = str(old.date.max())[:10]
miss = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/fill_1d/missing.parquet"); miss["d"] = miss.d.astype(str)
ms = pd.MultiIndex.from_frame(miss[["sym", "d"]]); new = []
F = "/Volumes/QUANT_RESEARCH/source_data/fill_1d"; name = lambda f: os.path.basename(f)[:-8]; src = lambda f: isinstance(f, str) and f.startswith(TI.SRC)
sym = pd.concat([miss, pd.read_parquet(f"{F}/parity.parquet").assign(d=lambda x: x.d.astype(str))])[["chain", "sym", "d"]].drop_duplicates(["chain", "d"])


def with_bars(tf, bars, since):
    rp, ex = pd.read_parquet, os.path.exists
    TI.pd.read_parquet = lambda f, columns=None, **k: bars[name(f)] if src(f) else rp(f, columns=columns, **k)
    TI.os.path.exists = lambda f: name(f) in bars if src(f) else ex(f)
    try:
        return TI.compute(st, H.paths, tf, since)
    finally:
        TI.pd.read_parquet = rp; TI.os.path.exists = ex


def fill_bars(tf):
    """the 4H / 1H bars built for the fill (key: chain) as {raw symbol: bars}; a day without a raw symbol of its own is the app's (kept for the previous bar)"""
    with duckdb.connect(f"{F}/intraday/hist_{tf}.duckdb", read_only=True) as con:
        b = con.execute("SELECT ticker AS chain, date, open, high, low, close FROM bars WHERE date >= '2021-06-01' ORDER BY ticker, date").df()
    b["day"] = pd.to_datetime(b.date).dt.tz_localize("UTC").dt.tz_convert("America/New_York").dt.strftime("%Y-%m-%d")
    b["b"] = b.groupby(["chain", "day"]).cumcount(); b = b.merge(sym, left_on=["chain", "day"], right_on=["chain", "d"])
    assert not b.duplicated(["sym", "day", "b"]).any()
    return {t: g[["day", "b", "open", "high", "low", "close"]].reset_index(drop=True) for t, g in b.groupby("sym", sort=False)}


for tf in ("4h", "1h"):
    a = TI.compute(st, H.paths, tf, "2022-01-01"); b = [a]
    with duckdb.connect(f"/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_{tf}.duckdb", read_only=True) as con:
        a = with_bars(tf, H._year_bars(con, "2020-12-01", "2021-12-31"), "2021-07-01"); b.append(a[a.date <= "2021-12-31"])
    b = pd.concat(b, ignore_index=True); bars = fill_bars(tf); a = with_bars(tf, bars, "2021-07-01")
    have = pd.MultiIndex.from_frame(pd.concat([g[["day"]].assign(t=t) for t, g in bars.items()])[["t", "day"]].drop_duplicates())
    k = b.merge(a, on=["ticker", "date", "tf", "bin", "code"], suffixes=("", "_n")); H.log(tf, "app source", len(b), "fill source", len(a), "in both", len(k), f"same arrow {(k.arrow == k.arrow_n).mean():.4f}")
    b = b[~pd.MultiIndex.from_frame(b[["ticker", "date"]]).isin(have)]        # the fill bars where they exist, the app's source elsewhere
    new += [a, b]
A = pd.concat(new, ignore_index=True)[list(old.columns)]; A = A[A.date <= last]
key = ["ticker", "date", "tf", "bin", "code"]
c = old[old.date >= "2021-07-01"].merge(A, on=key, suffixes=("", "_n")); ok = float((c.arrow == c.arrow_n).mean())
H.log("rows both", len(c), f"same arrow {ok:.4f}"); assert len(c) > 100_000 and ok > .99
A = A[pd.MultiIndex.from_frame(A[["ticker", "date"]]).isin(ms)]
A = A[~pd.MultiIndex.from_frame(A[key]).isin(pd.MultiIndex.from_frame(old[key]))]
H.log("added", len(A), A.groupby([A.date.str[:4], "tf"]).size().unstack().to_dict(), "stocks", A.ticker.nunique())
H.write(pd.concat([old, A], ignore_index=True).sort_values(["ticker", "date", "tf", "bin"]).reset_index(drop=True), "tz_arrows_intra_hist.parquet")
