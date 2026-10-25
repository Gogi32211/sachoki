"""⬇ ACC_TR steps (2026-10-25, user: "yoveli Semdegi safexuri ACC_TR gavaketot … ACC#1 ACC#2 da zolis xazic").

The DB Wyckoff phase turning to ACC_TR (wyc_phase) marks a "zone" = that onset bar's LOW. Onsets on the same ticker
within 60 bars of the previous one form a chain of steps ACC#1, ACC#2, … (the same chain rule as the research).
Display only. What the research says (descriptive + CHIP_CENSUS_V1 veto candidate, forward ACCTR_FWD_V1 >= 2027-10-01):
  onset book result −2.9 (#1) / −4.1 (#2) / −5.4 (#3+) pp vs control, ~69-73 % stop out at −15 %;
  93 % close below the zone within 60 bars (median 2 bars), then fall a further −30 % (median) below it;
  steps sit ~9 bars apart, a down-step is typically −9 %; the big fall comes AFTER the last step.
"""
from __future__ import annotations

CHAIN_BARS = 60


def steps_for(ticker: str) -> dict:
    import duckdb
    from studio.paths import ANALYTICS_DB
    from studio.db import UNIVERSE_PRIORITY_SQL as U
    c = duckdb.connect(ANALYTICS_DB, read_only=True)
    try:
        rows = c.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, low, wyc_phase FROM bars WHERE ticker = ? AND universe <> 'index'
                             QUALIFY row_number() OVER (PARTITION BY date ORDER BY {U}) = 1 ORDER BY date""",
                         [ticker.upper()]).fetchall()
    finally:
        c.close()
    if not rows:
        return {"ticker": ticker.upper(), "steps": []}
    dates = [r[0] for r in rows]
    onsets = [k for k in range(len(rows)) if rows[k][2] == "ACC_TR" and (k == 0 or rows[k - 1][2] != "ACC_TR")]
    steps, prev, step = [], None, 0
    for n_, k in enumerate(onsets):
        step = step + 1 if (prev is not None and k - prev <= CHAIN_BARS) else 1
        nxt = onsets[n_ + 1] if n_ + 1 < len(onsets) else None
        end = nxt if (nxt is not None and nxt - k <= CHAIN_BARS) else min(k + CHAIN_BARS, len(rows) - 1)
        steps.append({"date": dates[k], "step": step, "zone": round(float(rows[k][1]), 4), "end_date": dates[end],
                      "points": [{"time": dates[k], "value": round(float(rows[k][1]), 4)},
                                 {"time": dates[end], "value": round(float(rows[k][1]), 4)}]})
        prev = k
    return {"ticker": ticker.upper(), "steps": steps}


def attach_bars(result: list, ticker: str) -> None:
    """acc_step (1, 2, …) and acc_zone on the onset bars of /api/bar_signals (tf=1d)."""
    m = {s["date"]: s for s in steps_for(ticker)["steps"]}
    for b in result:
        s = m.get(str(b.get("date"))[:10])
        if s:
            b["acc_step"] = s["step"]; b["acc_zone"] = s["zone"]
