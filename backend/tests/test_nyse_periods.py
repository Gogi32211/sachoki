"""TZ W / TZ M / ⚖️W / 📶W / 🔄W: a week or month is over after its last NYSE session, also when its last weekday is a holiday."""
import numpy as np
import pandas as pd
import pytest

from nyse_periods import period_over


@pytest.mark.parametrize("day,over", [
    ("2026-12-31", True),      # Friday 2027-01-01 closed
    ("2026-12-30", False),
    ("2026-12-24", True),      # Friday 2026-12-25 closed
    ("2027-03-25", True),      # Good Friday 2027-03-26
    ("2026-12-18", True),      # ordinary Friday
    ("2026-12-17", False),     # ordinary Thursday
    ("2026-12-21", False),     # Monday
    ("2004-04-08", True),      # Good Friday 2004-04-09, before the default calendar
])
def test_week(day, over):
    assert period_over(day, "1w") is over


@pytest.mark.parametrize("day,over", [
    ("2026-12-31", True),
    ("2026-12-30", False),
    ("2027-05-28", True),      # Monday 2027-05-31 closed (Memorial Day)
    ("2027-05-27", False),
    ("2026-10-30", True),      # Friday before a weekend month end
])
def test_month(day, over):
    assert period_over(day, "1m") is over


@pytest.mark.parametrize("last,week_kept", [("2026-12-31", True), ("2026-12-30", False), ("2026-12-18", True), ("2026-12-17", False)])
def test_weekly_rows_keep_a_holiday_week(last, week_kept, monkeypatch):
    import evidence
    from tc_events import weekly_bars
    d = [str(x)[:10] for x in pd.bdate_range("2026-11-30", last) if str(x)[:10] != "2026-12-25"]
    x = np.arange(1.0, len(d) + 1)
    assert (weekly_bars(d, x, x, x, x, x).d.iloc[-1] == last) is week_kept
    monkeypatch.setattr(evidence, "_spy_map", dict); monkeypatch.setattr(evidence, "_anat_days", lambda t: {})
    rows = [{"date": a, "open": b, "high": b, "low": b, "close": b, "volume": b} for a, b in zip(d, x)]
    evidence.attach_bars(rows, "TEST")
    assert ("evw_n" in rows[-1]) is week_kept
