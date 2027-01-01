"""When is a trading week or month over? One rule for the weekly / monthly rows of the Superchart (TZ W, TZ M, ⚖️W, 📶W, 🔄W, 🔄+W):
after its last NYSE session. A week can end on a Thursday (Good Friday, New Year's Day 2027) and a month before its last weekday
(Memorial Day 2027-05-31)."""
from __future__ import annotations

import pandas as pd


def period_over(last, tf: str = "1w") -> bool:
    """Is `last` (a session) the last session of its week ("1w") / calendar month ("1m")?"""
    import exchange_calendars as xc
    last = pd.Timestamp(str(last)[:10])
    cal = xc.get_calendar("XNYS", start="1995-01-01")          # the default calendar starts only 20 years back; the library caches it
    nxt = cal.date_to_session(last + pd.Timedelta(days=1), direction="next")
    if tf == "1w":
        return nxt - pd.Timedelta(days=nxt.weekday()) > last
    return (nxt.year, nxt.month) != (last.year, last.month)
