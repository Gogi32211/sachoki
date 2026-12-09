"""SWING_LAWS_MTF phase 2/3 — intraday timeframes (4h · 1h · 15m) with the same laws as 1D.
Bars: 2003-09 … 2021-12 hist_{tf}.duckdb (UTC timestamps, deduped per ticker × timestamp) + 2022-01 … today bars_from_1m/{tf}/<sym>.parquet
(regular session). Universe: symbols that were in the daily top-500 by dollar volume (Book21 ok) on ≥ 60 days of some calendar year,
2004-2026; optional cap (15m) = the N symbols with the most liquid days. Basis: every intraday day is rescaled to the split-adjusted daily
close of Book21 (factor = daily close / the day's last intraday close; volume ÷ factor) — removes corporate-action seams; days without a
Book21 close are dropped. Liquid flag of a bar = its day is a top-500 day of the symbol (the event filter, as on 1D).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/swing_laws_mtf/run_intraday.py 4h [cap]"""
import gc
import json
import os
import sys
import time

import duckdb
import numpy as np
import pandas as pd

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_)
sys.path.insert(0, H_); sys.path.insert(0, f"{RO}/ll_count_turn_v1")
import analyze as AN  # noqa: E402

SRC = "/Volumes/QUANT_RESEARCH/source_data"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def daily_reference(cap=None):
    import run as LLC
    bk = LLC.Book21(first="2004-01-02", last="2026-10-28")
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
    sym = bk.B["sym"].to_numpy() if "sym" in bk.B.columns else bk.tk
    ref = pd.DataFrame({"sym": sym, "d": bk.D, "close": bk.c.astype(float), "liq": bk.ok & (rk <= 500)})
    del bk; gc.collect()
    ref["y"] = ref.d.str[:4]
    per_year = ref[ref.liq].groupby(["sym", "y"]).size()
    keep = per_year[per_year >= 60].index.get_level_values(0).unique()
    if cap:
        tot = ref[ref.liq & ref.sym.isin(keep)].groupby("sym").size().sort_values(ascending=False)
        keep = tot.head(cap).index
    ref = ref[ref.sym.isin(keep)][["sym", "d", "close", "liq"]].reset_index(drop=True)
    return ref, sorted(keep)


def load_sym(con, tf, s):
    h = con.execute("""SELECT date, open, high, low, close, volume FROM bars WHERE ticker = ?
                       QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe) = 1 ORDER BY date""", [s]).fetchdf()
    parts = []
    if len(h):
        ts = pd.to_datetime(h.date).dt.tz_localize("UTC").dt.tz_convert("America/New_York")
        h = h.assign(d=ts.dt.strftime("%Y-%m-%d"), k=ts.dt.strftime("%H%M").astype(int))
        parts.append(h[["d", "k", "open", "high", "low", "close", "volume"]])
    fp = f"{SRC}/massive/bars_from_1m/{tf}/{s}.parquet"
    if os.path.exists(fp):
        p = pd.read_parquet(fp, columns=["day", "b", "open", "high", "low", "close", "volume"]).rename(columns={"day": "d", "b": "k"})
        p["d"] = p.d.astype(str).str[:10]
        p = p[p.d >= "2022-01-01"]
        parts.append(p[["d", "k", "open", "high", "low", "close", "volume"]])
    if not parts:
        return None
    x = pd.concat(parts, ignore_index=True)
    x = x[(x.d < "2022-01-01") | (x.d >= "2022-01-01")].sort_values(["d", "k"]).drop_duplicates(["d", "k"]).reset_index(drop=True)
    return x


def main(tf, cap=None):
    ref, syms = daily_reference(cap)
    log(tf, "universe", len(syms), "symbols")
    con = duckdb.connect(f"{SRC}/hist_1d/intraday/hist_{tf}.duckdb", read_only=True)
    arrs = {k: [] for k in ("o", "h", "l", "c", "v", "year", "liquid")}
    starts, ends, stick = [], [], []; n = 0; dropped = 0
    refg = dict(tuple(ref.groupby("sym")))
    for i, s in enumerate(syms):
        x = load_sym(con, tf, s)
        if x is None or len(x) < 200:
            continue
        r = refg.get(s)
        if r is None:
            continue
        last = x.groupby("d").close.last()
        rc = r.set_index("d")
        f = (rc.close.reindex(last.index) / last).replace([np.inf, -np.inf], np.nan)
        x["f"] = x.d.map(f); x["liq"] = x.d.map(rc.liq).fillna(False).astype(bool)
        before = len(x); x = x[np.isfinite(x.f) & (x.f > 0)]; dropped += before - len(x)
        if len(x) < 200:
            continue
        for col in ("open", "high", "low", "close"):
            x[col] = x[col] * x.f
        x["volume"] = x.volume / x.f
        m = len(x)
        arrs["o"].append(x.open.to_numpy(float)); arrs["h"].append(x.high.to_numpy(float)); arrs["l"].append(x.low.to_numpy(float))
        arrs["c"].append(x.close.to_numpy(float)); arrs["v"].append(x.volume.to_numpy(float))
        arrs["year"].append(x.d.str[:4].astype(np.int16).to_numpy()); arrs["liquid"].append(x.liq.to_numpy(bool))
        starts.append(n); ends.append(n + m); stick.append(s); n += m
        if (i + 1) % 200 == 0:
            log(f"  {i + 1}/{len(syms)} symbols, {n:,} bars")
    con.close()
    A = {k: np.concatenate(v) for k, v in arrs.items()}
    A["starts"] = np.array(starts, np.int64); A["ends"] = np.array(ends, np.int64); A["series_ticker"] = np.array(stick)
    log(tf, "arrays", n, "bars,", len(starts), "series, liquid bars", int(A["liquid"].sum()), "| dropped bars (no daily close)", dropped)
    R = AN.analyze(tf.upper(), A)
    R["universe_symbols"] = len(starts); R["cap"] = cap
    json.dump(R, open(f"{H_}/laws_{tf.upper()}.json", "w"), indent=1, ensure_ascii=False, default=str)
    log(tf, "done")


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else None)
