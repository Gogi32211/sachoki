"""
build_weekly_db.py — build a weekly analytics DB (1W bars, last 5 years).

Same `bars`-table structure as the 1D studio DB. `date` stays DATE (not TIMESTAMP)
because weekly bars are one-per-week. Every signal/indicator column is identical —
computed by the same pipeline (api_bar_signals + enricher) on weekly OHLCV.

  • Multiprocessing — CPU/GIL-bound pipeline, one process per core.
  • Resumable — tickers already present are skipped (unless --force).

Usage:
    uv run python build_weekly_db.py --tickers AAPL                # test single
    uv run python build_weekly_db.py --universe sp500
    uv run python build_weekly_db.py --all                         # full universe
    uv run python build_weekly_db.py --all --workers 8
    uv run python build_weekly_db.py --mend                        # stocks with a split jump or without any weekly history (see mend)
Output: ~/Downloads/studio_1w.duckdb  (table `bars`, date=DATE)
"""
from __future__ import annotations
import argparse, os, sys, time

sys.path.insert(0, os.path.dirname(__file__))
from studio.paths import ANALYTICS_DB as ONE_DB, WEEKLY_DB as OUT_DB  # noqa: E402
TF      = "1w"
DAYS    = 1825   # ~5 years

os.environ["STUDIO_DB_PATH"] = OUT_DB

import duckdb, pandas as pd  # noqa: E402

_UNIVERSES = ["sp500", "nasdaq", "russell2k"]
_DB_COLS: set | None = None


# ── env / schema ──────────────────────────────────────────────────────────────
def _load_env():
    p = os.path.join(os.path.dirname(__file__), ".env")
    if os.path.exists(p):
        for line in open(p):
            if "=" in line and not line.strip().startswith("#"):
                k, v = line.strip().split("=", 1)
                os.environ.setdefault(k, v.strip().strip('"').strip("'"))


def ensure_schema(db_path: str) -> set:
    """Create <db> with the 1D `bars` columns — date stays as DATE (not TIMESTAMP)."""
    src = duckdb.connect(ONE_DB, read_only=True)
    cols = src.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_name='bars' ORDER BY ordinal_position").fetchall()
    src.close()
    if not cols:
        raise RuntimeError(f"no bars schema in {ONE_DB}")
    con = duckdb.connect(db_path)
    has = con.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='bars'").fetchone()[0]
    if not has:
        # Keep original types (date stays DATE — one bar per week, no collision)
        defs = [f'"{n}" {t}' for n, t in cols]
        con.execute("CREATE TABLE bars (\n  " + ",\n  ".join(defs) +
                    ",\n  PRIMARY KEY (ticker, date, universe)\n)")
        con.execute("CREATE INDEX idx_bars_tk ON bars(ticker, universe, date)")
        print(f"created bars table ({len(cols)} cols, date=DATE) in {db_path}")
    db_cols = set(r[0] for r in con.execute("DESCRIBE bars").fetchall())
    con.close()
    return db_cols


def universe_tickers(universe: str) -> list[str]:
    src = duckdb.connect(ONE_DB, read_only=True)
    tks = [r[0] for r in src.execute(
        "SELECT DISTINCT ticker FROM bars WHERE universe=? ORDER BY ticker", [universe]).fetchall()]
    src.close()
    return tks


# ── worker ────────────────────────────────────────────────────────────────────
def _init_worker(db_cols: set):
    global _DB_COLS
    _DB_COLS = db_cols
    import main  # warm heavy import once per process


def _build_one(item):
    tk, u = item[:2]
    since = item[2] if len(item) > 2 else None            # mend: also the weeks older than the vendor window, from this date
    try:
        import main
        from data_polygon import fetch_bars
        from studio.incremental_delta import _bar_to_db_row
        from studio.enricher import enrich_ticker_df

        df = fetch_bars(tk, interval=TF, days=DAYS)
        if df is None or len(df) == 0:
            return (tk, u, None, "empty")
        if since:
            df = with_older_weeks(df, older_weeks(tk, since))

        bars = main.api_bar_signals(tk, tf=TF, bars=len(df), universe=u, _df=df)
        rows = []
        for b in bars:
            try:
                rows.append(_bar_to_db_row(tk, b, u, _DB_COLS))
            except Exception:
                pass
        if not rows:
            return (tk, u, None, "no-rows")

        rd = pd.DataFrame(rows)
        # date comes as ISO string ('2021-06-13') from _bar_to_db_row for daily/weekly bars
        rd["date"] = pd.to_datetime(rd["date"], errors="coerce")
        rd = rd.dropna(subset=["date"]).sort_values("date").reset_index(drop=True)

        en = enrich_ticker_df(rd)
        en = en[[c for c in en.columns if c in _DB_COLS]].copy()
        en["ticker"]   = tk
        en["universe"] = u
        return (tk, u, en, None)
    except Exception as e:
        return (tk, u, None, str(e)[:140])


def _coerce(df: pd.DataFrame, con) -> pd.DataFrame:
    from studio.importer import _DB_BOOL_COLS
    for c in _DB_BOOL_COLS:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0).astype("int8")
    schema = con.execute("DESCRIBE bars").fetchdf()
    numt = {"DOUBLE", "FLOAT", "REAL", "BIGINT", "INTEGER", "SMALLINT", "TINYINT", "HUGEINT", "DECIMAL"}
    for _, r in schema.iterrows():
        c = r["column_name"]
        if c in df.columns and any(t in str(r["column_type"]).upper() for t in numt):
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


# ── mend: split jumps and stocks without weekly history (2026-12-27) ──────────
# The weekly refresh writes only the last 35 days, so after a split the older weeks keep the old price (CRWD 701 → 194), and a stock that joined
# the 1D database later never got a weekly history (TSM). The vendor serves a rolling 5 years, the database starts 2021-06-13: the weeks before
# the vendor window come from our own 1D bars (same open/close as the stored weeks in 99.9 % of 87,753 weeks).
FIRST_WEEK = "2021-06-13"
JUMP = 1.4
STEP = 1.04                                                                    # smaller steps (stock dividend 1.05, spin-offs 1.1-1.4×) count when the
FLAT = 1.01                                                                    # ratio is flat over the 4 weeks before the step and the 4 weeks from it on
_WEEKS_1D = """SELECT ticker, (date_trunc('week', date) - INTERVAL 1 DAY)::DATE s, arg_min(open, date) o, max(high) h, min(low) l, arg_max(close, date) c,
    sum(volume) v, max(date) last_day FROM (SELECT *, row_number() OVER (PARTITION BY ticker, date ORDER BY universe) r FROM {src} WHERE universe <> 'index'
    AND close > 0 {where}) WHERE r = 1 GROUP BY 1, 2"""
_SUNDAY = "(date_trunc('week', date + 1) - INTERVAL 1 DAY)::DATE"              # weekly bars are stamped Sunday or Monday


def older_weeks(tk, since, one_db=None):
    con = duckdb.connect(one_db or ONE_DB, read_only=True)
    try:
        d = con.execute(f"SELECT s, o AS open, h AS high, l AS low, c AS close, v AS volume FROM ({_WEEKS_1D.format(src='bars', where='AND ticker = ?')}) "
                        "WHERE s >= CAST(? AS DATE) ORDER BY s", [tk, since]).fetchdf()
    finally:
        con.close()
    d.index = pd.DatetimeIndex(pd.to_datetime(d.pop("s"))).tz_localize("UTC") + pd.Timedelta(hours=5)
    return d.astype(float)


def with_older_weeks(df, old):
    """vendor weeks with our 1D weeks in front; unchanged when the two do not agree on the price in their first common weeks"""
    first = df.index[0]
    head = old[old.index < first.normalize()]
    both = old[old.index >= first.normalize()].head(8)
    near = df["close"].head(8).reset_index(drop=True) / both["close"].reset_index(drop=True)
    if not len(head) or not len(near.dropna()) or abs(near.median() - 1) > .02:
        return df
    out = pd.concat([head[list(df.columns)], df])
    out.index.name = df.index.name
    return out


def mend_list(db_path, one_db=None):
    """(tickers whose stored weeks jump against our 1D weeks, live 1D tickers without weekly bars), each as (ticker, universe)"""
    from update_intraday_db import canonical_universes
    con = duckdb.connect()
    try:
        con.execute(f"ATTACH '{db_path}' AS w (READ_ONLY)")
        con.execute(f"ATTACH '{one_db or ONE_DB}' AS a (READ_ONLY)")
        con.execute(f"CREATE TEMP TABLE d AS {_WEEKS_1D.format(src='a.bars', where='')}")
        jump = [r[0] for r in con.execute(f"""WITH j AS (SELECT x.ticker, x.date, x.close / d.c k FROM w.bars x JOIN d ON d.ticker = x.ticker AND d.s = {_SUNDAY}
            WHERE x.close > 0), g AS (SELECT *, k / lag(k) OVER w q, max(k) OVER b / min(k) OVER b sb, count(*) OVER b nb,
            max(k) OVER a / min(k) OVER a sa, count(*) OVER a na, median(k) OVER b / median(k) OVER a m FROM j WINDOW w AS (PARTITION BY ticker ORDER BY date),
            b AS (PARTITION BY ticker ORDER BY date ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING), a AS (PARTITION BY ticker ORDER BY date ROWS BETWEEN CURRENT ROW AND 3 FOLLOWING))
            SELECT DISTINCT ticker FROM g WHERE q > $j OR q < 1 / $j OR (nb = 4 AND na = 4 AND sb < $f AND sa < $f AND (m > $s OR m < 1 / $s)) ORDER BY 1""",
            {"j": JUMP, "s": STEP, "f": FLAT}).fetchall()]
        new = [r[0] for r in con.execute("""SELECT ticker FROM d GROUP BY 1 HAVING max(last_day) > (SELECT max(last_day) FROM d) - 7
            AND ticker NOT IN (SELECT DISTINCT ticker FROM w.bars) ORDER BY 1""").fetchall()]
        con.execute("USE w")
        uw = canonical_universes(con)
        con.execute("USE a")
        ua = canonical_universes(con)
    finally:
        con.close()
    return [(t, uw[t]) for t in jump], [(t, ua[t]) for t in new]


def replace_ticker(con, tk, en, db_cols):
    """swap the whole weekly history of one ticker; a stored week the new history lacks → nothing is touched"""
    week = lambda s: pd.to_datetime(s).dt.normalize().add(pd.Timedelta(days=1)).dt.to_period("W-SUN")
    old = con.execute("SELECT date FROM bars WHERE ticker = ?", [tk]).fetchdf()
    if len(old):
        gone = set(week(old["date"])) - set(week(en["date"]))
        if gone:
            return f"{len(gone)} stored weeks missing in the new history ({min(gone)})"
    en = en.copy()
    n0 = con.execute("SELECT coalesce(max(id), 0) FROM bars").fetchone()[0] + 1
    en["id"] = range(n0, n0 + len(en))
    en = _coerce(en, con)
    cols = [c for c in en.columns if c in db_cols]
    q = ",".join('"' + c + '"' for c in cols)
    con.register("tmp_ins", en[cols])
    con.execute("CREATE OR REPLACE TEMP TABLE bk AS SELECT * FROM bars WHERE ticker = ?", [tk])
    try:
        con.execute("DELETE FROM bars WHERE ticker = ?", [tk])                 # not one transaction: DuckDB keeps deleted keys in the
        con.execute(f"INSERT INTO bars ({q}) SELECT {q} FROM tmp_ins")         # primary-key index until commit, so the old rows wait in bk
    except Exception as e:
        con.execute("DELETE FROM bars WHERE ticker = ?", [tk])
        con.execute("INSERT INTO bars SELECT * FROM bk")
        return f"insert failed, old weeks put back: {str(e)[:100]}"
    finally:
        con.unregister("tmp_ins")
    return None


def fill_outcomes(con, tickers, upto):
    """fwd / mfe / mae / hit / drop of the swapped stocks, same formulas and same last week as the rest of the database (backfill_intraday_fwd.py)"""
    from backfill_intraday_fwd import _FWD, _HIT, _MAE, _MFE, _select_exprs
    have = {r[0] for r in con.execute("DESCRIBE bars").fetchall()}
    cols = [c for c in [f"fwd_{n}d" for n in _FWD] + [f"mfe_{n}d" for n in _MFE] + [f"mae_{n}d" for n in _MAE] if c in have]
    if not tickers or upto is None or not cols:
        return
    con.execute(f"""UPDATE bars AS b SET {', '.join(f'{c} = c.{c}' for c in cols)} FROM (SELECT {_select_exprs()} FROM bars WHERE ticker IN (SELECT unnest(?))
        WINDOW w AS (PARTITION BY ticker, universe ORDER BY date)) c WHERE b.id = c.id AND b.date <= ?""", [tickers, upto])
    for c, cond in _HIT:
        if c in have:
            con.execute(f"UPDATE bars SET {c} = ({cond}) WHERE ticker IN (SELECT unnest(?)) AND {cond.split()[0]} IS NOT NULL", [tickers])


def mend(db_path, workers):
    from concurrent.futures import ProcessPoolExecutor, as_completed
    jump, new = mend_list(db_path)
    print(f"1w mend: {len(jump)} stocks with a split jump · {len(new)} without weekly history")
    if not jump and not new:
        return
    con = duckdb.connect(db_path)
    db_cols = set(r[0] for r in con.execute("DESCRIBE bars").fetchall())
    upto = con.execute("SELECT max(date) FROM bars WHERE fwd_5d IS NOT NULL").fetchone()[0]
    t0 = time.time(); ok = rows = 0; left = []; swapped = []
    with ProcessPoolExecutor(max_workers=workers, initializer=_init_worker, initargs=(db_cols,)) as ex:
        futs = [ex.submit(_build_one, (t, u, FIRST_WEEK)) for t, u in jump + new]
        for i, f in enumerate(as_completed(futs), 1):
            tk, _, en, err = f.result()
            err = err or replace_ticker(con, tk, en, db_cols)
            if err:
                left.append((tk, err))
            else:
                ok += 1; rows += len(en); swapped.append(tk)
            if i % 100 == 0 or i == len(futs):
                print(f"  [{i}/{len(futs)}] {ok} written · {len(left)} left as they were · {(time.time() - t0) / 60:.1f}min", flush=True)
    fill_outcomes(con, swapped, upto)
    con.close()
    print(f"1w mend DONE: {ok} stocks, {rows:,} weeks · {len(left)} left as they were")
    for tk, e in left:
        print(f"   {tk}: {e}")


def run(targets, db_path, workers, force):
    from concurrent.futures import ProcessPoolExecutor, as_completed
    db_cols = ensure_schema(db_path)
    con = duckdb.connect(db_path)
    next_id = (con.execute("SELECT coalesce(max(id),0) FROM bars").fetchone()[0]) + 1
    done = set() if force else set(r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars").fetchall())
    todo = [(tk, u) for tk, u in targets if force or tk not in done]
    print(f"tf={TF} days={DAYS} db={db_path}")
    print(f"targets={len(targets)} done={len(targets)-len(todo)} todo={len(todo)} workers={workers}")
    if not todo:
        con.close(); print("nothing to build."); return

    t0 = time.time(); built = ins = errs = 0
    with ProcessPoolExecutor(max_workers=workers, initializer=_init_worker, initargs=(db_cols,)) as ex:
        futs = [ex.submit(_build_one, it) for it in todo]
        for fut in as_completed(futs):
            tk, u, en, err = fut.result()
            built += 1
            if err or en is None or len(en) == 0:
                errs += 1
                if err and "empty" not in err:
                    print(f"  ✗ {tk}: {err}")
            else:
                en = en.copy()
                en["id"] = range(next_id, next_id + len(en)); next_id += len(en)
                en = _coerce(en, con)
                cols = [c for c in en.columns if c in db_cols]
                q = ",".join('"' + c + '"' for c in cols)
                con.register("tmp_ins", en[cols])
                con.execute(f"INSERT INTO bars ({q}) SELECT {q} FROM tmp_ins")
                con.unregister("tmp_ins")
                ins += len(en)
            if built % 50 == 0 or built == len(todo):
                el = time.time() - t0; rate = built / el if el else 0
                eta = (len(todo) - built) / rate / 60 if rate else 0
                print(f"  [{built}/{len(todo)}] rows={ins:,} errs={errs} | {rate:.1f} tk/s | ETA {eta:.0f}min",
                      flush=True)
    con.close()
    print(f"\nDONE: {ins:,} rows · {built-errs} tickers · {errs} errors · {(time.time()-t0)/60:.1f}min\nDB: {db_path}")


if __name__ == "__main__":
    _load_env()
    ap = argparse.ArgumentParser()
    ap.add_argument("--tickers",  default="")
    ap.add_argument("--universe", default="", choices=["", *_UNIVERSES])
    ap.add_argument("--all",      action="store_true")
    ap.add_argument("--workers",  type=int, default=max(2, (os.cpu_count() or 4) - 1))
    ap.add_argument("--force",    action="store_true")
    ap.add_argument("--mend",     action="store_true")
    a = ap.parse_args()
    if a.mend:
        from studio.mount_guard import require_external_volume
        require_external_volume()
        mend(OUT_DB, a.workers)
        sys.exit(0)

    targets: list[tuple[str, str]] = []
    if a.tickers:
        src = duckdb.connect(ONE_DB, read_only=True)
        for tk in [t.strip().upper() for t in a.tickers.split(",") if t.strip()]:
            row = src.execute("SELECT universe FROM bars WHERE ticker=? LIMIT 1", [tk]).fetchone()
            targets.append((tk, row[0] if row else "sp500"))
        src.close()
    else:
        unis = _UNIVERSES if a.all else ([a.universe] if a.universe else ["sp500"])
        seen: set = set()
        for u in unis:
            for tk in universe_tickers(u):
                if tk not in seen:
                    seen.add(tk); targets.append((tk, u))

    run(targets, OUT_DB, workers=a.workers, force=a.force)
