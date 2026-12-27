"""2026-12-27: a wrong rebase must be reversible, a reused symbol's old company and a correct universe must stay untouched."""
import duckdb
from studio.split_rebase import rebase, repair_from_csv


def _conn(rows):
    c = duckdb.connect()
    c.execute("CREATE TABLE bars (ticker VARCHAR, universe VARCHAR, date DATE, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume BIGINT, fwd_5d DOUBLE)")
    c.executemany("INSERT INTO bars VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1.0)", [(t, u, d, p, p, p, p, 100) for t, u, d, p in rows])
    return c


def _px(c, u="nasdaq"):
    return [round(x[0], 4) for x in c.execute("SELECT close FROM bars WHERE universe = ? ORDER BY date", [u]).fetchall()]


def test_wrong_rebase_can_be_taken_back():            # VRAX 12-14: rebased x4 for a split the vendor withdrew
    c = _conn([("VRAX", "nasdaq", "2026-12-10", 0.36), ("VRAX", "nasdaq", "2026-12-11", 0.365), ("VRAX", "nasdaq", "2026-12-14", 0.34)])
    rebase(c, "VRAX", "2026-12-14", 0.25, "nightly")
    assert _px(c) == [1.44, 1.46, 0.34]
    assert rebase(c, "VRAX", "2026-12-14", 4.0, "record").get("skipped")          # record seams stay once-only
    assert rebase(c, "VRAX", "2026-12-14", 4.0, "nightly", measured=True)["rows"] == 2
    assert _px(c) == [0.36, 0.365, 0.34]


def test_first_date_and_universe(tmp_path):
    c = _conn([("PARA", "nasdaq", "2025-08-06", 11.0), ("PARA", "nasdaq", "2026-08-07", 1.76), ("PARA", "nasdaq", "2026-10-27", 17.6),
               ("PARA", "russell2k", "2026-08-07", 17.6), ("PARA", "russell2k", "2026-10-27", 17.6)])
    p = tmp_path / "r.csv"
    p.write_text("ticker,date,factor,expect_gap,measured,first_date,universe\nPARA,2026-10-27,0.1,1.0,1,2026-08-07,nasdaq\n")
    r = repair_from_csv(c, str(p))
    assert r["rebased"][0]["rows"] == 1 and _px(c) == [11.0, 17.6, 17.6] and _px(c, "russell2k") == [17.6, 17.6]
    assert c.execute("SELECT count(*) FROM bars WHERE fwd_5d IS NULL").fetchone()[0] == 1
    assert repair_from_csv(c, str(p))["skipped"]                                  # second run: the step is gone


def test_old_csv_without_the_new_columns(tmp_path):
    c = _conn([("MNST", "nasdaq", "2026-08-10", 90.0), ("MNST", "nasdaq", "2026-08-11", 45.0)])
    p = tmp_path / "r.csv"; p.write_text("ticker,date,factor,expect_gap\nMNST,2026-08-11,2.0,1.0\n")
    assert repair_from_csv(c, str(p))["rebased"] and _px(c) == [45.0, 45.0]
