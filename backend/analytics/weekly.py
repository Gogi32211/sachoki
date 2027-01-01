"""When do the weekly research nodes run in the nightly? After the last NYSE session of a week (week_box.week_over: the rule update_all.sh and
brain_learn.sh already use). Until 2027-01-01 they ran only when the local day was Saturday, so a week with a closed Friday (25 Dec 2026,
1 Jan 2027) had no run at all."""
from __future__ import annotations

import time


def due(now=None) -> bool:
    try:
        from week_box import week_over
        return bool(week_over(now))
    except Exception as e:                                                      # the calendar failed: the old Saturday rule decides
        print(f"weekly: exchange calendar check failed ({e!r}) — Saturday rule", flush=True)
        return time.localtime().tm_wday == 5
