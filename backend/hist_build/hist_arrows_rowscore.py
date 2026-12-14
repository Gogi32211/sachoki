"""hist_build/hist_arrows_rowscore.py — history of the Superchart rows that were stored only from a recent date
(user 2026-12-10 "gaakete mere da db bazashi sheinaxe rom arsebobdes"):
  arrows1d  1D T/Z arrows (tz_arrows.compute, the app's own rules) for 2004-01-01 … 2020-12-31 → data/hist/tz_arrows_hist.parquet
            (the live store data/tz_arrows.parquet keeps 2021+ and is rebuilt nightly — same columns)
  rowscore  🎚 row scores A / B / C (+ same-day deciles; ★ = a 1D ↑ arrow with A ≥ 20, ☆ 15-19) for 2004-01-02 … 2017-12-29 →
            data/hist/row_score_hist.parquet, via analytics.n61_rowscore.scores() UNCHANGED (frozen points, liquid mask as build())
  intra     4H / 1H T/Z arrows (tz_arrows_intra.compute) for 2022-01-01 … the live store's first day → data/hist/tz_arrows_intra_hist.parquet
  intra_hist  4H / 1H arrows 2004-2021 from the research intraday code tables (same rules) → merged into the same file
Every part checks parity against the live store on an overlap window before writing. Research caveat: the arrow families were selected
on 2004-12 and the row-score points on 2004-21 — history inside those windows is in-sample for any study.
usage (from backend/): nice -n 10 .venv/bin/python hist_build/hist_arrows_rowscore.py arrows1d rowscore [intra]"""
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__)); BK = os.path.dirname(HERE)
sys.path.insert(0, BK)
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from analytics import paths  # noqa: E402
from analytics.engine import Store  # noqa: E402

ROOT = os.path.dirname(BK)
OUT = os.path.join(ROOT, "data", "hist")
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def write(df, name):
    os.makedirs(OUT, exist_ok=True); p = os.path.join(OUT, name); tmp = p + ".tmp"
    df.to_parquet(tmp, index=False); os.replace(tmp, p); log("wrote", p, len(df), "rows")


def arrows1d():
    import tz_arrows
    A = tz_arrows.compute(Store.get(), paths, since="2004-01-01")
    out = A[["sym", "d", "code", "arrow", "score", "n_up", "n_dn"]].rename(columns={"sym": "ticker", "d": "date"})
    live = pd.read_parquet(tz_arrows.STORE)
    ov = out[(out.date >= "2021-01-01") & (out.date <= "2021-06-30")].merge(
        live[(live.date >= "2021-01-01") & (live.date <= "2021-06-30")], on=["ticker", "date", "code"], how="outer", suffixes=("", "_live"), indicator=True)
    both = ov[ov._merge == "both"]
    agree = float((both.arrow.fillna("") == both.arrow_live.fillna("")).mean()) if len(both) else 0.0
    log(f"1D arrows parity 2021-H1: rows both {len(both)}, only-new {int((ov._merge == 'left_only').sum())}, only-live {int((ov._merge == 'right_only').sum())}, arrow agreement {agree:.4f}")
    if len(both) < 1000 or agree < 0.999:
        raise SystemExit("1D arrows parity FAILED — not writing")
    h = out[out.date < "2021-01-01"].reset_index(drop=True)
    log("1D arrows history", len(h), "coded bars", h.date.min(), "→", h.date.max(), "| ↑", int((h.arrow == "up").sum()), "↓", int((h.arrow == "dn").sum()))
    write(h, "tz_arrows_hist.parquet")


def rowscore():
    from analytics import n61_rowscore as N
    st = Store.get()
    B = pd.read_parquet(paths.BARS, columns=["sym", "d", "close", "avg_vol_20d", "atr_14"]); assert len(B) == st.N
    c = B.close.to_numpy(float); liq = (c >= 8) & (c * B.avg_vol_20d.to_numpy(float) >= 3e6) & np.isfinite(B.atr_14.to_numpy(float))
    el, sc = N.scores(st, log, mask=liq)
    df = pd.DataFrame({"sym": B.sym.to_numpy()[el], "d": B.d.astype(str).to_numpy()[el],
                       "A": sc["A"].astype(np.int16), "B": sc["B"].astype(np.int16), "C": sc["C"].astype(np.int16)})
    for k in ("A", "B", "C"):
        df[f"{k}_dec"] = np.minimum((df.groupby("d")[k].rank(pct=True, method="average") * 10).apply(np.ceil), 10).astype(np.int8)
    live = pd.read_parquet(N.APP_OUT)
    ov = df[(df.d >= "2018-01-02") & (df.d <= "2018-06-29")].merge(live[(live.d >= "2018-01-02") & (live.d <= "2018-06-29")], on=["sym", "d"], suffixes=("", "_live"))
    agree = float(((ov.A == ov.A_live) & (ov.B == ov.B_live) & (ov.C == ov.C_live)).mean()) if len(ov) else 0.0
    log(f"row score parity 2018-H1: {len(ov)} rows, A/B/C identical {agree:.4f}")
    if len(ov) < 10000 or agree < 0.999:
        raise SystemExit("row score parity FAILED — not writing")
    h = df[df.d < "2018-01-02"].reset_index(drop=True)
    log("row score history", len(h), "rows", h.d.min(), "→", h.d.max(), "| A ≥ 20 share", round(float((h.A >= 20).mean()) * 100, 2), "%")
    write(h, "row_score_hist.parquet")


def intra():
    import tz_arrows_intra as TI
    live = pd.read_parquet(TI.STORE)
    first = str(live.date.min())[:10]
    st = Store.get()
    A = pd.concat([TI.compute(st, paths, tf, "2022-01-01") for tf in ("4h", "1h")], ignore_index=True)
    out = A.rename(columns={"sym": "ticker", "d": "date"}) if "sym" in A.columns else A
    cols = [c for c in ("ticker", "date", "tf", "bin", "code", "arrow", "score", "n_up", "n_dn") if c in out.columns]
    out = out[cols]
    lo = live[(live.date >= first) & (live.date <= (pd.Timestamp(first) + pd.Timedelta(days=60)).strftime("%Y-%m-%d"))]
    key = [c for c in ("ticker", "date", "tf", "bin", "code") if c in out.columns and c in lo.columns]
    ov = out[(out.date >= lo.date.min()) & (out.date <= lo.date.max())].merge(lo, on=key, suffixes=("", "_live"))
    agree = float((ov.arrow.fillna("") == ov.arrow_live.fillna("")).mean()) if len(ov) else 0.0
    log(f"4H/1H arrows parity {lo.date.min()}…{lo.date.max()}: {len(ov)} rows, arrow agreement {agree:.4f} (live arrow bars {len(lo)})")
    if len(ov) < 200 or agree < 0.99:
        raise SystemExit("4H/1H arrows parity FAILED — not writing")
    h = out[out.date < first].reset_index(drop=True)
    log("4H/1H arrows history", len(h), "rows", h.date.min(), "→", h.date.max())
    write(h, "tz_arrows_intra_hist.parquet")


def _year_bars(con, lo, hi):
    """all tickers' regular-session bars between two ET days from a hist duckdb, as {ticker: frame(day, b, open, high, low, close)}."""
    h = con.execute(f"""SELECT ticker, date, open, high, low, close FROM bars
                        WHERE date >= TIMESTAMP '{lo} 00:00:00' AND date <= TIMESTAMP '{hi} 23:59:59'
                        QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1""").fetchdf()
    ts = pd.to_datetime(h.date).dt.tz_localize("UTC").dt.tz_convert("America/New_York")
    # 2026-12-14: the hist DB ticker is the SERIES id ('MS~1'); tz_arrows_intra.compute looks bars up by the lake's raw symbol ('MS'),
    # so every recycled-symbol series had no 4H / 1H arrows at all. Key by the raw symbol; two series never share a symbol on one bar.
    h["day"] = ts.dt.strftime("%Y-%m-%d"); h["sym"] = h.ticker.astype(str).str.split("~").str[0]
    h = h.sort_values(["sym", "date", "ticker"]); dup = h.duplicated(["sym", "date"], keep=False)   # two series on one (symbol, bar): ambiguous →
    if dup.any():                                                                                   # no bar at all rather than the other company's
        log("  ambiguous (symbol, bar) rows dropped", int(dup.sum()), "of", len(h)); h = h[~dup]
    h["b"] = h.groupby(["sym", "day"]).cumcount()
    return {t: g[["day", "b", "open", "high", "low", "close"]].reset_index(drop=True) for t, g in h.groupby("sym", sort=False)}


def intra_hist(until="2021-12-31"):
    """4H / 1H arrows 2004-01 … 2021-12 with tz_arrows_intra.compute's own code path, the bars read year by year from hist_{tf}.duckdb
    (UTC → ET day, bins by time order) instead of bars_from_1m (the research tables' prev_row ids belong to an older lake build and cannot
    be re-mapped). Merged into data/hist/tz_arrows_intra_hist.parquet (which already holds 2022-01 … 2025-05). No overlap exists for a
    parity check (the duckdb ends 2021-12); checked instead: arrow bars per day 2021 vs 2022."""
    import duckdb
    import tz_arrows_intra as TI
    st = Store.get()
    out = []
    orig_read, orig_exists = TI.pd.read_parquet, TI.os.path.exists
    for tf in ("4h", "1h"):
        con = duckdb.connect(f"/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_{tf}.duckdb", read_only=True)
        for y in range(2004, int(until[:4]) + 1):
            bars = _year_bars(con, f"{y - 1}-12-01", f"{y}-12-31")
            empty = pd.DataFrame(columns=["day", "b", "open", "high", "low", "close"])
            def fake_read(f, columns=None, **k):
                if isinstance(f, str) and f.startswith(TI.SRC):
                    return bars.get(os.path.basename(f)[:-8], empty)
                return orig_read(f, columns=columns, **k)
            def fake_exists(f):
                if isinstance(f, str) and f.startswith(TI.SRC):
                    return os.path.basename(f)[:-8] in bars
                return orig_exists(f)
            TI.pd.read_parquet = fake_read; TI.os.path.exists = fake_exists
            try:
                A = TI.compute(st, paths, tf, f"{y}-01-01")
            finally:
                TI.pd.read_parquet = orig_read; TI.os.path.exists = orig_exists
            if len(A):
                A = A[A.date <= f"{y}-12-31"].drop(columns=["row"])
                out.append(A)
            log(tf, y, "arrow bars", len(A), "tickers with bars", len(bars))
            del bars
        con.close()
    A = pd.concat(out, ignore_index=True)
    H = pd.read_parquet(os.path.join(OUT, "tz_arrows_intra_hist.parquet"))
    H = H[H.date >= "2022-01-01"]
    r21 = (A[A.date >= "2021-01-01"].groupby("tf").size() / 252).round(0).to_dict(); r22 = (H[H.date < "2023-01-01"].groupby("tf").size() / 252).round(0).to_dict()
    log("arrow bars per day 2021 (duckdb) vs 2022 (bars_from_1m):", r21, r22)
    write(pd.concat([A, H], ignore_index=True).sort_values(["ticker", "date", "tf", "bin"]).reset_index(drop=True), "tz_arrows_intra_hist.parquet")

if __name__ == "__main__":
    for part in sys.argv[1:]:
        {"arrows1d": arrows1d, "rowscore": rowscore, "intra": intra, "intra_hist": intra_hist}[part]()
    log("done")
