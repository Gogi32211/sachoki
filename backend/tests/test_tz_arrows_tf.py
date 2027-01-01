"""TZ W / TZ M: a week or month is over after its last NYSE session, also when its last weekday is a holiday."""
import pytest

from tz_arrows_tf import period_over


@pytest.mark.parametrize("day,over", [
    ("2026-12-31", True),      # Friday 2027-01-01 closed
    ("2026-12-30", False),
    ("2026-12-24", True),      # Friday 2026-12-25 closed
    ("2027-03-25", True),      # Good Friday 2027-03-26
    ("2026-12-18", True),      # ordinary Friday
    ("2026-12-17", False),     # ordinary Thursday
    ("2026-12-21", False),     # Monday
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
