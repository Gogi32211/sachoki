"""The Ultra scan reads "last N bars" from a recent window (2026-12-30, memory). Tickers without N bars in it must be
sent to the full-history read, otherwise their ages / patterns would be cut."""
import datetime as dt
import os
import sys

import duckdb

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from studio.ultra_db_scan import _split_by_depth  # noqa: E402


def _db():
    c = duckdb.connect()
    c.execute("CREATE TABLE bars (ticker VARCHAR, universe VARCHAR, date DATE, close DOUBLE)")
    end = dt.date(2026, 12, 29)
    rows = []
    for i in range(300):
        d = end - dt.timedelta(days=i)
        rows += [("FULL", "nasdaq", d, 10.0), ("FULL", "russell2k", d, 10.0)]
        if i % 30 == 0:
            rows.append(("THIN", "nasdaq", d, 10.0))
        if i < 5:
            rows.append(("NEW", "nasdaq", d, 10.0))
        rows.append(("CHEAP", "nasdaq", d, 10.0 if i > 200 else 2.0))
        rows += [("PAIR", "nasdaq", d, 10.0)] + ([("PAIR", "sp500", d, 10.0)] if i < 3 else [])
    c.executemany("INSERT INTO bars VALUES (?,?,?,?)", rows)
    return c


def test_only_deep_tickers_use_the_window():
    since, deep, short = _split_by_depth(_db(), ["FULL", "THIN", "NEW", "GONE", None], 20)
    assert deep == ["FULL"] and short == ["GONE", "NEW", "THIN"] and since > "2026-10-01"


def test_row_filter_and_universe_pairs_count():
    c = _db()
    assert "CHEAP" in _split_by_depth(c, ["CHEAP"], 20, where="AND close >= 5")[2]      # its last >= $5 bars are older
    assert _split_by_depth(c, ["PAIR"], 20)[1] == ["PAIR"]                              # one listing has 20 bars
    assert _split_by_depth(c, ["PAIR"], 20, per_universe=True)[2] == ["PAIR"]           # the sp500 one has only 3


def test_empty_list():
    assert _split_by_depth(_db(), [], 20) == ("1900-01-01", [], [])
