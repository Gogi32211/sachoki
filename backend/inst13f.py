"""inst13f.py — 13F institutional holders per ticker for the ticker drawer.

Built from the 13F panel (research_out/_tools/build_form13f_panel.py → holdings_q.parquet: only filings dated on or before the
event day, one per filer and period) and the CUSIP mapping (map_cusip_pit.py: CUSIP → issuer CIK by name vote vs Form 3/4/5;
map_cusip_openfigi.py: OpenFIGI current ticker as fallback).
Per (ticker, quarter): holders = distinct 13F filers holding it, filers = all 13F filers that quarter, share = holders / filers,
public_from = quarter end + 45 days (statutory deadline). Ticker = the issuer's latest Form 3/4/5 symbol (else OpenFIGI ticker).

    backend/.venv/bin/python backend/inst13f.py        # rebuild panel/inst13f_by_sym.parquet (after a new 13F quarter)
"""
import os
import threading

import numpy as np
import pandas as pd

P = "/Volumes/QUANT_RESEARCH/source_data/sec/form13f/panel"
OUT = f"{P}/inst13f_by_sym.parquet"
_lock = threading.Lock()
_cache = {"mtime": None, "df": None}


def build() -> pd.DataFrame:
    G = pd.read_parquet(f"{P}/holdings_q.parquet", columns=["per", "CUSIP", "holders", "filers"])
    G = G[(G.per >= "2013-06-30") & (G.holders >= 10)]
    CC = pd.read_parquet(f"{P}/cusip_cik.parquet")[["CUSIP", "cik", "votes"]]
    CS = pd.read_parquet(f"{P}/cik_sym_q.parquet")
    last = CS.sort_values(["q", "n"]).drop_duplicates("cik", keep="last")[["cik", "sym"]]     # latest quarter's most used symbol
    MP = pd.read_parquet(f"{P}/cusip_map.parquet")
    MP = MP[MP.ticker.notna() & MP.sectype.fillna("").str.contains("Common|REIT|ADR|Ordinary", case=False)][["CUSIP", "ticker"]]
    G = G.merge(CC, on="CUSIP", how="left")
    top = G[G.cik.notna()].sort_values(["votes", "holders"]).drop_duplicates(["cik", "per"], keep="last").index   # identity first
    G.loc[G.cik.notna() & ~G.index.isin(top), "cik"] = np.nan
    G = G.merge(last, on="cik", how="left").merge(MP, on="CUSIP", how="left")
    G["sym"] = G.sym.fillna(G.ticker)
    G = G.dropna(subset=["sym"]).sort_values("holders").drop_duplicates(["sym", "per"], keep="last")
    G = G.sort_values(["sym", "per"]).reset_index(drop=True)
    G["share"] = G.holders / G.filers
    prev = G.groupby("sym").per.shift(1); same = (G.groupby("sym").CUSIP.shift(1) == G.CUSIP) & ((G.per - prev).dt.days.between(80, 100))
    G["d_share"] = np.where(same, G.share - G.groupby("sym").share.shift(1), np.nan)
    G["d_holders"] = np.where(same, G.holders - G.groupby("sym").holders.shift(1), np.nan)
    G["public_from"] = G.per + pd.Timedelta(days=45)
    O = G[["sym", "per", "public_from", "CUSIP", "holders", "filers", "share", "d_share", "d_holders"]]
    O.to_parquet(OUT, index=False)
    return O


def _load() -> pd.DataFrame | None:
    try:
        mt = os.path.getmtime(OUT)
    except OSError:
        return None
    with _lock:
        if _cache["mtime"] != mt:                      # reload when the file changes (no process-lifetime cache)
            _cache["df"] = pd.read_parquet(OUT); _cache["mtime"] = mt
        return _cache["df"]


def for_ticker(ticker: str, n: int = 12) -> list[dict]:
    df = _load()
    if df is None:
        return []
    t = df[df.sym == ticker.upper()].tail(n)
    out = []
    for r in t.itertuples(index=False):
        out.append({"quarter": r.per.strftime("%Y-%m-%d"), "public_from": r.public_from.strftime("%Y-%m-%d"),
                    "holders": int(r.holders), "filers": int(r.filers), "share_pct": round(100 * r.share, 2),
                    "d_share_pp": None if pd.isna(r.d_share) else round(100 * r.d_share, 2),
                    "d_holders": None if pd.isna(r.d_holders) else int(r.d_holders)})
    return out[::-1]


if __name__ == "__main__":
    o = build()
    print("rows", len(o), "tickers", o.sym.nunique(), "last quarter", o.per.max().date())
    for s in ("NVDA", "MU", "AAPL"):
        print(s, for_ticker(s, 3))
