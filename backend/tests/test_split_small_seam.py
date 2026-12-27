"""2026-12-28: price steps under 20 % (stock dividends, spin-offs) are healed by the nightly; real moves and other companies' bars are not touched."""
from datetime import date, timedelta
import duckdb
from studio.split_rebase import rebase, seam_from_overlap, small_scope, small_seam

D = [str(date(2026, 11, 2) + timedelta(days=i)) for i in range(12)]
P = [48.13, 48.77, 47.9, 49.2, 50.01, 49.35, 48.6, 49.92, 51.1, 50.4, 49.7, 50.2]
fetched = lambda k=1.0: [{"date": d, "close": round(p * k, 4)} for d, p in zip(D, P)]
store = lambda f, n=12: {d: round(p * (f if i < n else 1), 2) for i, (d, p) in enumerate(zip(D, P))}


def test_finds_the_step_and_its_day():
    assert small_seam(store(1.05), fetched()) == (1.05, None)                  # split since the last write: the caller takes the first new bar
    assert small_seam(store(1.08, 7), fetched()) == (1.08, D[7])
    assert small_seam(store(1 / 1.05), fetched())[0] == 1 / 1.05               # the vendor took the split back
    assert seam_from_overlap(store(1.05), fetched()) is None                   # the older test leaves these alone


def test_leaves_everything_else_alone():
    assert small_seam(store(1.0), fetched()) is None
    assert small_seam(store(1.05, 4), fetched()) is None                       # four days are not enough
    assert small_seam(store(1.015), fetched()) is None                         # too small to tell
    assert small_seam(store(2.0), fetched()) is None                           # the big ones belong to seam_from_overlap
    s = store(1.05); s[D[3]] *= 1.006
    assert small_seam(s, fetched()) is None                                    # one day with another ratio
    cheap = {d: round(p / 100 * 1.05, 2) for d, p in zip(D, P)}
    assert small_seam(cheap, [{"date": d, "close": p / 100} for d, p in zip(D, P)]) is None      # cent rounding hides the step


def db(rows):
    c = duckdb.connect()
    c.execute("CREATE TABLE bars (ticker VARCHAR, universe VARCHAR, date DATE, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume BIGINT, fwd_5d DOUBLE)")
    c.executemany("INSERT INTO bars VALUES (?,?,?,?,?,?,?,100,1.0)", rows)
    return c


def test_scope_old_company_and_a_universe_that_is_right():
    bar = lambda u, d, p: ("X", u, d, p, p, p, p)
    c = db([bar("sp500", "2023-04-28", 5.0)] + [bar("sp500", d, p * 1.05) for d, p in zip(D, P)])
    sc = small_scope(c, "X", "sp500", "2026-11-14")
    assert sc == {"first_date": D[0], "universe": None}
    rebase(c, "X", "2026-11-14", 1.05, "t", measured=True, **sc)
    assert c.execute("SELECT close FROM bars ORDER BY date").fetchall()[0][0] == 5.0
    assert abs(c.execute("SELECT max(close) FROM bars").fetchone()[0] - max(P)) < 1e-9
    c = db([bar("nasdaq", d, p * 1.05) for d, p in zip(D, P)] + [bar("russell2k", d, p) for d, p in zip(D, P)])
    assert small_scope(c, "X", "nasdaq", "2026-11-14") == {"first_date": None, "universe": "nasdaq"}
