"""1W database: a split jump and a missing stock are found, the history is swapped whole, and never with a lost week."""
import os
import sys

import duckdb
import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import build_weekly_db as W


@pytest.fixture()
def dbs(tmp_path):
    one, wk = str(tmp_path / "one.duckdb"), str(tmp_path / "wk.duckdb")
    days = pd.bdate_range("2021-06-14", "2021-09-03")
    ddl = "CREATE TABLE bars (id BIGINT, ticker VARCHAR, date DATE, universe VARCHAR, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE, PRIMARY KEY (ticker, date, universe))"
    a = duckdb.connect(one); a.execute(ddl)
    k = 0
    for t, u in (("OK", "sp500"), ("SPLIT", "nasdaq"), ("NEW", "russell2k"), ("NEW", "nasdaq"), ("DEAD", "nasdaq"), ("SPY", "index")):
        for i, d in enumerate(days if t != "DEAD" else days[:20]):
            k += 1
            a.execute("INSERT INTO bars VALUES (?,?,?,?,?,?,?,?,?)", [k, t, d.date(), u, 10 + i, 11 + i, 9 + i, 10.5 + i, 100])
    a.close()
    w = duckdb.connect(wk); w.execute(ddl)
    for t, u in (("OK", "sp500"), ("SPLIT", "nasdaq")):
        o = W.older_weeks(t, "2021-06-13", one)
        for i, (d, r) in enumerate(o.iterrows()):
            k += 1
            m = 4 if t == "SPLIT" and i < 7 else 1                            # the older weeks still carry the price before the split
            stamp = d.date() + pd.Timedelta(days=1 if i % 2 else 0)            # both stamps occur: Sunday and Monday
            w.execute("INSERT INTO bars VALUES (?,?,?,?,?,?,?,?,?)", [k, t, stamp, u, r.open * m, r.high * m, r.low * m, r.close * m, r.volume / m])
    w.close()
    return one, wk


def test_finds_the_split_and_the_missing_stock(dbs):
    one, wk = dbs
    assert W.mend_list(wk, one) == ([("SPLIT", "nasdaq")], [("NEW", "nasdaq")])


def test_finds_a_flat_spin_off_step_but_not_one_odd_week(dbs):
    one, wk = dbs
    con = duckdb.connect(wk)
    upd = "UPDATE bars SET open = open * {m}, high = high * {m}, low = low * {m}, close = close * {m} WHERE ticker = 'OK' AND date {w}"
    con.execute(upd.format(m=1.2, w="BETWEEN '2021-07-10' AND '2021-07-13'")); con.close()
    assert [t for t, _ in W.mend_list(wk, one)[0]] == ["SPLIT"]
    con = duckdb.connect(wk); con.execute(upd.format(m=1 / 1.2, w="BETWEEN '2021-07-10' AND '2021-07-13'"))
    con.execute(upd.format(m=1.05, w="< '2021-07-20'")); con.close()
    assert [t for t, _ in W.mend_list(wk, one)[0]] == ["OK", "SPLIT"]


def test_older_weeks_and_the_price_guard(dbs):
    o = W.older_weeks("OK", "2021-06-13", dbs[0])
    assert len(o) == 12 and str(o.index[0])[:10] == "2021-06-13"
    assert list(o.iloc[0]) == [10, 15, 9, 14.5, 500]
    vendor = o.iloc[5:]
    pd.testing.assert_frame_equal(W.with_older_weeks(vendor, o), o, check_names=False, check_freq=False)
    assert len(W.with_older_weeks(vendor * 2, o)) == len(vendor)               # another price basis: no weeks put in front


def test_history_is_swapped_whole_or_not_at_all(dbs):
    one, wk = dbs
    con = duckdb.connect(wk); cols = {r[0] for r in con.execute("DESCRIBE bars").fetchall()}
    en = W.older_weeks("SPLIT", "2021-06-13", one).reset_index(names="date")
    en["date"] = en["date"].dt.tz_localize(None).dt.normalize(); en["ticker"] = "SPLIT"; en["universe"] = "nasdaq"
    before = con.execute("SELECT * FROM bars ORDER BY id").fetchall()
    assert "missing" in W.replace_ticker(con, "SPLIT", en.iloc[1:], cols)
    assert con.execute("SELECT * FROM bars ORDER BY id").fetchall() == before
    bad = pd.concat([en, en.tail(1)])                                         # breaks the primary key: the old weeks come back
    assert "put back" in W.replace_ticker(con, "SPLIT", bad, cols)
    assert con.execute("SELECT * FROM bars ORDER BY id").fetchall() == before
    assert W.replace_ticker(con, "SPLIT", en, cols) is None
    assert con.execute("SELECT count(*), max(close) FROM bars WHERE ticker='SPLIT'").fetchone() == (12, en["close"].max())
    assert con.execute("SELECT count(*) FROM bars WHERE ticker='OK'").fetchone() == (12,)
    con.close()
    assert W.mend_list(wk, one)[0] == []


def test_outcomes_only_for_the_swapped_stock(tmp_path):
    from backfill_intraday_fwd import _FWD, _MAE, _MFE
    con = duckdb.connect(str(tmp_path / "x.duckdb"))
    num = [f"fwd_{n}d" for n in _FWD] + [f"mfe_{n}d" for n in _MFE] + [f"mae_{n}d" for n in _MAE]
    con.execute(f"CREATE TABLE bars (id BIGINT, ticker VARCHAR, universe VARCHAR, date DATE, high DOUBLE, low DOUBLE, close DOUBLE, {', '.join(c + ' DOUBLE' for c in num)}, hit_5pct_5d BOOLEAN)")
    days = pd.date_range("2024-01-07", periods=12, freq="7D")
    for t, k in (("A", 0), ("B", 100)):
        for i, d in enumerate(days):
            con.execute("INSERT INTO bars (id, ticker, universe, date, high, low, close) VALUES (?,?,?,?,?,?,?)", [k + i, t, "sp500", d.date(), 101 + i, 99 + i, 100 + i])
    W.fill_outcomes(con, ["A"], days[5].date())
    assert con.execute("SELECT count(fwd_1d), count(mfe_5d) FROM bars WHERE ticker = 'B'").fetchone() == (0, 0)
    assert con.execute("SELECT count(fwd_1d) FROM bars WHERE ticker = 'A'").fetchone() == (6,)
    f1, f5, mfe, mae, hit = con.execute("SELECT fwd_1d, fwd_5d, mfe_5d, mae_5d, hit_5pct_5d FROM bars WHERE id = 0").fetchone()
    assert [round(v, 6) for v in (f1, f5, mfe, mae)] == [1, 5, 6, 0] and hit is True
    con.close()
