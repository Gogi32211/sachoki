"""The per-ticker files of the Superchart rows for days the app DB does not hold (2021-07 … 2025-12, built once by hist_build/fill_app.py on
2026-12-26, user "ki, sheavse aklebuli nishnebi"). They live on the research SSD; without it the app's own store is read alone."""
import os
from studio.paths import DATA_DIR

DIR = os.path.join(DATA_DIR, "fill", "app")


def with_fill(parq: str) -> list:
    """[the app's store, its fill file when there is one] — disjoint in (ticker, date), same columns; for read_parquet(?)"""
    f = os.path.join(DIR, os.path.basename(parq))
    return [parq, f] if os.path.exists(f) else [parq]


def bars_con(con, ticker: str):
    """The chart's read-only app-DB connection → the connection its `bars` query should use: `con` itself, or for a ticker with filled days a
    private in-memory one whose `bars` = the app's rows of this ticker + the filled ones (`con` is closed). A temp view on `con` is NOT private: every
    connection of the process to that file shares it. No-op without the fill file and in the nightly worker (SACHOKI_BARS_ONLY)."""
    if not has_fill(ticker):
        return con
    f = os.path.join(DIR, "bars.parquet"); t = str(ticker).upper().strip()
    import duckdb
    app = con.execute("select * from bars where ticker = ?", [t]).to_arrow_table(); con.close()
    c = duckdb.connect()
    c.register("app_rows", app)
    c.execute("create table bars as select * from app_rows")
    c.execute("insert into bars by name select * from read_parquet(?) where ticker = ? and date not in (select date from app_rows)", [f, t])   # the app's own day wins
    c.unregister("app_rows")
    return c


def has_fill(ticker: str) -> bool:
    f = os.path.join(DIR, "bars.parquet")
    return os.environ.get("SACHOKI_BARS_ONLY") != "1" and os.path.exists(f) and str(ticker or "").upper().strip() in _tickers(f)


def edges(ticker: str) -> dict:
    """{'YYYY-MM-DD': [codes]} of the filled days"""
    f = os.path.join(DIR, "edges.parquet")
    if not os.path.exists(f):
        return {}
    import duckdb
    with duckdb.connect() as c:
        return {str(d)[:10]: str(x).split() for d, x in c.execute("select d, codes from read_parquet(?) where ticker = ?", [f, str(ticker).upper()]).fetchall() if x}


_TK: dict = {}


def _tickers(f: str) -> set:
    m = os.path.getmtime(f)
    if _TK.get("m") != m:
        import duckdb
        with duckdb.connect() as c:
            _TK.update(m=m, s={r[0] for r in c.execute("select distinct ticker from read_parquet(?)", [f]).fetchall()})
    return _TK["s"]
