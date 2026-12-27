"""2026-12-27: labels cleared by the rebase of an OLD seam are filled again, nothing outside that window is touched."""
from datetime import date, timedelta
import duckdb
from studio.backfill_fwd import refill_split_labels
from studio.split_rebase import rebase


def test_old_seam_labels_come_back():
    c = duckdb.connect(); d0 = date(2024, 1, 1)
    c.execute("CREATE TABLE bars (id BIGINT, ticker VARCHAR, universe VARCHAR, date DATE, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume BIGINT, "
              "fwd_1d DOUBLE, fwd_3d DOUBLE, fwd_5d DOUBLE, mfe_5d DOUBLE, mae_5d DOUBLE, hit_5pct_5d BOOLEAN)")
    rows = [(i, "WDC", "nasdaq", d0 + timedelta(days=i), *(4 * [20.0 if i < 200 else 10.0]), 100, 1.0, 1.0, 1.0, 1.0, 1.0, False) for i in range(260)]
    rows[5] = rows[5][:9] + (None,) * 6                       # an old NULL outside the cleared window stays as it is
    c.executemany("INSERT INTO bars VALUES (" + ",".join("?" * 15) + ")", rows)
    rebase(c, "WDC", str(d0 + timedelta(days=200)), 2.0, "t", measured=True)
    assert c.execute("SELECT count(*) FROM bars WHERE fwd_5d IS NULL").fetchone()[0] == 141
    assert refill_split_labels(c) == {"WDC": 140}
    assert c.execute("SELECT min(fwd_5d), max(fwd_5d), max(mfe_5d), bool_or(hit_5pct_5d) FROM bars WHERE id BETWEEN 60 AND 199").fetchone() == (0.0, 0.0, 0.0, False)
    assert c.execute("SELECT list(id) FROM bars WHERE fwd_5d IS NULL").fetchone()[0] == [5]
    assert refill_split_labels(c) == {}
