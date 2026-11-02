"""One universe per ticker in the intraday stores.

THE DEFECT (found 2026-11-02). MRVL, FLEX and FDXF were stored under two universe labels from 2026-06-29:
the backfill took the label from the 1D DB with `LIMIT 1` (nasdaq / russell2k) while the store held them
as sp500. The nightly then read `any_value(universe)` and scoped its DELETE to (ticker, universe), so on
nights it picked the other label the store's rows survived and a second copy of the overlap went in:
133 duplicate 1H bars, 38 on 4H, 11 of them with different OHLCV. Every count and invariant still passed,
because each label on its own was consistent.

THE CONTRACT. The label is chosen deterministically (sp500 > nasdaq > russell2k), the overlap DELETE
covers the ticker in every universe, and repair_universe_splits() folds a split to one row per bar with
the newest write kept. Hermetic: in-memory DuckDB with the real store's primary key, no network.
"""
from __future__ import annotations

import os
import sys

import duckdb
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import update_intraday_db as U   # noqa: E402


def _store(rows):
    c = duckdb.connect(":memory:")
    c.execute("CREATE TABLE bars (id BIGINT, ticker VARCHAR, date TIMESTAMP, universe VARCHAR, close DOUBLE, "
              "PRIMARY KEY (ticker, date, universe))")
    c.execute("CREATE INDEX idx_bars_tk ON bars(ticker, universe, date)")
    c.executemany("INSERT INTO bars VALUES (?, ?, ?, ?, ?)", rows)
    return c


def _split_store():
    """The MRVL shape: sp500 history, a nasdaq-only stretch (the backfilled days), then an overlap
    where both labels hold the same bars and the newer copy differs."""
    rows, i = [], 1
    for d in ("2026-06-26", "2026-06-29", "2026-06-30", "2026-07-01"):
        if d == "2026-06-26":
            rows.append((i, "MRVL", f"{d} 13:30", "sp500", 100.0)); i += 1
        else:
            rows.append((i, "MRVL", f"{d} 13:30", "nasdaq", 101.0)); i += 1
    rows.append((i, "MRVL", "2026-07-02 13:30", "nasdaq", 102.0)); i += 1          # older copy
    rows.append((i, "MRVL", "2026-07-02 13:30", "sp500", 102.5)); i += 1           # newer copy wins
    rows.append((i, "AAPL", "2026-07-02 13:30", "nasdaq", 200.0)); i += 1          # clean, untouched
    return _store(rows)


def test_canonical_universe_is_deterministic_and_follows_priority():
    c = _split_store()
    assert U.canonical_universes(c) == {"MRVL": "sp500", "AAPL": "nasdaq"}


def test_repair_leaves_one_row_per_bar_under_one_label():
    c = _split_store()
    U.repair_universe_splits(c, U.canonical_universes(c))
    assert c.execute("SELECT count(*) - count(DISTINCT (ticker, date)) FROM bars").fetchone()[0] == 0
    assert c.execute("SELECT DISTINCT universe FROM bars WHERE ticker='MRVL'").fetchall() == [("sp500",)]


def test_repair_keeps_the_newest_copy_and_loses_no_session():
    c = _split_store()
    days_before = c.execute("SELECT count(DISTINCT date) FROM bars WHERE ticker='MRVL'").fetchone()[0]
    out = U.repair_universe_splits(c, U.canonical_universes(c))
    assert out == {"MRVL": (1, 3)}                       # 1 duplicate removed, 3 nasdaq-only bars relabelled
    assert c.execute("SELECT count(DISTINCT date) FROM bars WHERE ticker='MRVL'").fetchone()[0] == days_before
    assert c.execute("SELECT close FROM bars WHERE ticker='MRVL' AND date='2026-07-02 13:30'").fetchone()[0] == 102.5


def test_repair_is_idempotent_and_does_not_touch_clean_tickers():
    c = _split_store()
    canon = U.canonical_universes(c)
    U.repair_universe_splits(c, canon)
    snap = c.execute("SELECT * FROM bars ORDER BY ticker, date").fetchall()
    assert U.repair_universe_splits(c, canon) == {}
    assert c.execute("SELECT * FROM bars ORDER BY ticker, date").fetchall() == snap
    assert c.execute("SELECT universe, close FROM bars WHERE ticker='AAPL'").fetchall() == [("nasdaq", 200.0)]


def test_overlap_write_replaces_the_window_in_every_universe():
    """The write path itself: a store still split (repair not run) must not gain a second copy."""
    c = _split_store()
    en = pd.DataFrame({"ticker": "MRVL", "date": pd.to_datetime(["2026-07-01 13:30", "2026-07-02 13:30"]),
                       "universe": "sp500", "close": [111.0, 112.0]})
    acc = dict(deleted=0, reinserted=0, ins=0, lossy=[])
    cols = {"id", "ticker", "date", "universe", "close"}
    assert U.write_ticker(c, "MRVL", "sp500", en, {"MRVL": "2026-07-02 13:30:00"}, cols, acc) == "ok"
    w = c.execute("SELECT universe, close FROM bars WHERE ticker='MRVL' AND date >= '2026-07-01' ORDER BY date").fetchall()
    assert w == [("sp500", 111.0), ("sp500", 112.0)]
    assert acc["deleted"] == 3 and acc["reinserted"] == 2      # the stale second copy is part of what goes
