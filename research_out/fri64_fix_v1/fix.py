"""FRI64_FIX_V1 — clear stale sig_fri64 on prod rows written before the 2026-06-01 L64 fix (1f0ae4a).

THE DEFECT. wlnbb_engine had `L64 = L6 & L4` until 2026-06-01; the Pine (and the fixed engine) is `L6 & L4 & close < open`.
The prod DB's 2021-05..2026-05 block (the 5-year CSV import of 2026-05-29) carries the old FRI64 = BLUE & L64, so 20.7 %
of its FRI64 bars are green or doji (30,433 of 146,912), and FRI64 co-occurs with FRI43 on one bar — impossible by
definition. Rows from 2026-06 on, and the whole hist DB (2003-21, built 2026-10), are correct (found by COOCCUR_V2).

THE RULE. sig_fri64 := sig_fri64 AND close < open. Engine parity on 120 random tickers' pre-June bars: stored 419
mismatches / 109,001 bars → 38 with this rule (65 if dojis were kept). BLUE, L1-L6, FRI34/43, RL/RH, PP and CCIB were
checked the same way and agree with the engine (≤ 0.15 %) — only FRI64 is stale.

usage:  backend/.venv/bin/python research_out/fri64_fix_v1/fix.py            # dry run: counts only, no write
        backend/.venv/bin/python research_out/fri64_fix_v1/fix.py --apply    # backup → update in one transaction
Backup: affected_rows.parquet (id, ticker, date, universe, open, close, sig_fri64) — restore by setting sig_fri64 = 1 on
those ids. The backend may hold the DB briefly; the script retries the open and aborts rather than waiting forever."""
import os, sys, time
import duckdb

H = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(H, "..", "..", "data", "studio_analytics.duckdb")
BACKUP = os.path.join(H, "affected_rows.parquet")
W = "date < DATE '2026-06-01' AND coalesce(sig_fri64, 0) <> 0 AND close >= open"


def main(apply: bool):
    con = None
    for _ in range(10):
        try:
            con = duckdb.connect(DB, read_only=not apply); break
        except Exception as e:
            print("open failed, retrying in 3 s:", str(e)[:120]); time.sleep(3)
    if con is None:
        sys.exit("FAIL: could not open the DB")
    stat = lambda: con.execute("""select (date < DATE '2026-06-01') pre, count(*) fires, round(avg((close < open)::int), 4) red,
                                  sum((coalesce(sig_fri43,0) <> 0)::int) with_fri43 from bars where coalesce(sig_fri64,0) <> 0
                                  group by 1 order by 1""").fetchall()
    n = con.execute(f"select count(*) from bars where {W}").fetchone()[0]
    print("rows to clear:", n); print("before (pre, fires, red share, with FRI43):", stat())
    if not apply:
        print("dry run — nothing written. Re-run with --apply."); return
    con.execute(f"COPY (SELECT id, ticker, date, universe, open, close, sig_fri64 FROM bars WHERE {W}) TO '{BACKUP}' (FORMAT parquet)")
    nb = con.execute(f"select count(*) from '{BACKUP}'").fetchone()[0]
    if nb != n:
        sys.exit(f"FAIL: backup has {nb} rows, expected {n} — nothing changed")
    con.execute("BEGIN")
    con.execute(f"UPDATE bars SET sig_fri64 = 0 WHERE {W}")
    left = con.execute(f"select count(*) from bars where {W}").fetchone()[0]
    if left:
        con.execute("ROLLBACK"); sys.exit(f"FAIL: {left} rows remain — rolled back")
    con.execute("COMMIT")
    print(f"cleared {n:,} rows; backup {BACKUP}"); print("after:", stat())
    con.close()


if __name__ == "__main__":
    main("--apply" in sys.argv)
