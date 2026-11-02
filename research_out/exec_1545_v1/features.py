"""EXEC_1545_V1 features — NO returns are read here (the outcome is computed only in test.py, after the seal).

events.parquet   one row per fire event, built exactly like EXIT_COMPARE_V1 (live setups, liquid, no Russell recon days,
                 fire dates 2021-10-04 .. 2026-07-20): ticker, d (fire date), setup, b (Bars row of the fire bar)
states.parquet   the intraday state of every ticker-day the entry rule may look at (fire bar + 1 .. + 5), from the 15m store:
                 open15 (first bar's open), low_pre (lowest low of all bars but the session's last), px_pre (close of the
                 second-to-last bar = the price 15 minutes before the close: 15:45 ET on a full day, 12:45 on a half day),
                 close15 (last bar's close), n15 (bars), last_bar_et (start time of the last bar, ET)
usage (repo root):  backend/.venv/bin/python research_out/exec_1545_v1/features.py
"""
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, os.path.join(ROOT, "backend")); os.chdir(os.path.join(ROOT, "backend"))
import duckdb  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from brain.expectation import Bars, fires, setup_codes  # noqa: E402
from qlib_lab.combo_lab.search_v2 import russell_recon_days  # noqa: E402

t0 = time.time()
log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
W0, W1 = "2021-10-04", "2026-07-20"

Bk = Bars(); log("bars", Bk.n, "max", Bk.max_date)
F, fsrc = fires(rebuild=False)
log("fires", len(F), "from", os.path.relpath(fsrc, ROOT))
SC = setup_codes()
tier_rank = {sid: (0 if m["tier"] == "core" else 1) for sid, m in SC.items()}
reg = list(SC)
pri = sorted(reg, key=lambda s: (tier_rank[s], reg.index(s)))
code_list = [(sid, set(SC[sid]["codes"])) for sid in pri if SC[sid]["codes"]]
F = F[(F.d >= W0) & (F.d <= W1)].drop_duplicates(["ticker", "d"])
setup = []
for s in F.codes.to_numpy():
    cs = set(s.split()); hit = None
    for sid, cc in code_list:
        if cs & cc:
            hit = sid; break
    setup.append(hit)
F = F.assign(setup=setup); F = F[F.setup.notna()]
F = F.assign(b=Bk.index_of(F.ticker.to_numpy(), F.d.to_numpy())); F = F[F.b >= 0]
recon = set(str(x) for x in russell_recon_days(2021, 2027))
liq = (Bk.c >= 5) & (Bk.c * Bk.av >= 3e6) & np.isfinite(Bk.atrp)
F = F[liq[F.b.to_numpy()] & ~F.d.isin(recon).to_numpy()].sort_values("b").reset_index(drop=True)
F[["ticker", "d", "setup", "b"]].to_parquet(f"{H}/data/events.parquet")
log("events", len(F))

# every ticker-day in D+1..D+5 (same ticker)
rows = []
for b in F.b.to_numpy():
    e = Bk.ends_of[b]
    for j in range(b + 1, min(b + 6, e)):
        rows.append(j)
J = np.unique(np.asarray(rows, np.int64))
need = pd.DataFrame({"ticker": Bk.tk[J], "day": pd.to_datetime(Bk.D[J]).date})
log("ticker-days needed", len(need))

con = duckdb.connect(os.path.join(ROOT, "data", "studio_15m.duckdb"), read_only=True)
con.register("need", need)
S = con.execute("""
WITH x AS (
  SELECT b.ticker, CAST((b.date AT TIME ZONE 'UTC') AT TIME ZONE 'America/New_York' AS TIMESTAMP) et,
         b.open, b.low, b.close
  FROM bars b JOIN need n ON b.ticker = n.ticker
   AND CAST(CAST((b.date AT TIME ZONE 'UTC') AT TIME ZONE 'America/New_York' AS TIMESTAMP) AS DATE) = n."day"
), r AS (
  SELECT *, CAST(et AS DATE) AS "day", row_number() OVER (PARTITION BY ticker, CAST(et AS DATE) ORDER BY et DESC) rk FROM x
)
SELECT ticker, CAST("day" AS VARCHAR) d, count(*) n15,
       arg_min(open, et) open15,
       min(low) FILTER (WHERE rk > 1) low_pre,
       max(close) FILTER (WHERE rk = 2) px_pre,
       max(close) FILTER (WHERE rk = 1) close15,
       strftime(max(et) , '%H:%M') last_bar_et
FROM r GROUP BY ticker, "day"
""").fetchdf()
con.close()
S.to_parquet(f"{H}/data/states.parquet")
log("states", len(S), "of", len(need), "ticker-days")
