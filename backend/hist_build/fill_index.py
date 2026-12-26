"""hist_build/fill_index.py — put the SPY / sector-ETF daily rows (universe 'index') into the FILL DB: ≤ 2021-12-31 from the 20-year DB, 2022 → from
the app DB, so every builder that reads its benchmark from the same DB (▽△ 💪, 🏆 RS) finds it, as in the 20-year DB. Re-runnable."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import duckdb
from hist_build import era
assert era.FILL, "HIST_ERA=fill only"
c = duckdb.connect(era.HDB)
c.execute(f"ATTACH '{era.INDEX_HDB}' AS h (READ_ONLY)"); c.execute(f"ATTACH '{era._ROOT}/data/studio_analytics.duckdb' AS p (READ_ONLY)")
c.execute("DELETE FROM bars WHERE universe = 'index'")
cols = ["ticker", "date", "open", "high", "low", "close", "volume", "universe"]; q = ", ".join(cols)
c.execute(f"""INSERT INTO bars (id, {q}) SELECT (SELECT max(id) FROM bars) + row_number() OVER (), {q} FROM (
  SELECT {q} FROM h.bars WHERE universe = 'index' AND date BETWEEN '2019-01-01' AND '2021-12-31'
  UNION ALL SELECT {q} FROM p.bars WHERE universe = 'index' AND date BETWEEN '2022-01-01' AND '2025-12-31') ORDER BY ticker, date""")
print(c.execute("select ticker, count(*), min(date), max(date), max(abs(r)) from (select *, close / lag(close) over (partition by ticker order by date) - 1 r from bars where universe = 'index') group by 1 order by 1").fetchall())
n = c.execute("select count(*) - count(distinct (ticker, date)) from bars").fetchone()[0]; assert n == 0, f"{n} duplicate rows"
c.close()
