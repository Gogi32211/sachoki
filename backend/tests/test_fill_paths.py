"""Superchart rows of the filled days: read beside the app's store, never instead of it, and nothing changes without the SSD."""
import duckdb
import pytest

from studio import fill_paths, lbal_store, lvx_store, ovdmap_store, pv_multi_store, shapectx_store, v4_history_store, vol7_store, vol_echo_store

STORES = [lbal_store, lvx_store, ovdmap_store, pv_multi_store, shapectx_store, v4_history_store, vol7_store, vol_echo_store]


@pytest.mark.parametrize("st", STORES, ids=lambda s: s.__name__.split(".")[-1])
def test_fill_rows_are_added_not_mixed(st, monkeypatch):
    files = fill_paths.with_fill(st.PARQ)
    if len(files) < 2:
        pytest.skip("no fill file on this machine")
    q = "select ticker, max(cast(date as varchar)) from read_parquet(?) where ticker in (select ticker from read_parquet(?) limit 2000) group by 1 order by count(*) desc limit 1"
    t = duckdb.sql(q, params=[files[1], files[0]]).fetchone() or duckdb.sql("select ticker, '' from read_parquet(?) limit 1", params=[files[1]]).fetchone()
    both = st.by_ticker(t[0], 5000)
    monkeypatch.setattr(fill_paths, "DIR", "/nonexistent")
    app = st.by_ticker(t[0], 5000)
    d = [str(r["date"])[:10] for r in both]
    assert len(set(d)) == len(d) > len(app) and sorted(d) == d or sorted(d, reverse=True) == d
    have = {str(r["date"])[:10]: r for r in both}
    assert all(have[str(r["date"])[:10]] == r for r in app)


def test_bars_con_is_private_and_off_in_the_nightly_worker(monkeypatch):
    """2026-12-26: a TEMP view on the app connection was seen by every connection of the process, opened before or after."""
    import os
    from studio.paths import ANALYTICS_DB
    f = os.path.join(fill_paths.DIR, "bars.parquet")
    if not os.path.exists(f):
        pytest.skip("no fill file on this machine")
    q = "select count(*), count(distinct date) from bars where ticker = ? and universe <> 'index'"
    con = lambda: duckdb.connect(ANALYTICS_DB, read_only=True)
    keep = con()                                                  # the instance stays open, as in the backend
    total = keep.execute("select count(*) from bars").fetchone()
    in_app = [r[0] for r in keep.execute("select ticker from bars where universe <> 'index' group by 1").fetchall()]
    fill = dict(duckdb.sql("select ticker, count(*) from read_parquet(?) group by 1", params=[f]).fetchall())
    for t in (next(x for x in fill if x in set(in_app)), next(x for x in fill if x not in set(in_app))):
        app = keep.execute(q, [t]).fetchone()
        for _ in range(2):
            a = fill_paths.bars_con(con(), t.lower())
            assert a.execute(q, [t]).fetchone()[1] == app[1] + fill[t]
            with con() as b:
                assert b.execute("select count(*) from bars").fetchone() == total and b.execute(q, [t]).fetchone() == app
            assert keep.execute("select count(*) from bars").fetchone() == total
            a.close()
        with monkeypatch.context() as m:
            m.setenv("SACHOKI_BARS_ONLY", "1")
            c = con()
            assert fill_paths.bars_con(c, t) is c
            c.close()
    keep.close()
