"""brain/regime.py: Dec-Mar is reported, never a size cut (user 2026-12-30); trend, breadth and VIX still count."""
import itertools
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from brain.regime import regime_verdict  # noqa: E402


def test_month_never_changes_the_permission():
    for spy, br, vix in itertools.product((True, False), (0.3, 0.6), (True, False)):
        v = [regime_verdict(month=m, spy_above_ema200=spy, breadth_pct=br, vix_extreme=vix) for m in range(1, 13)]
        assert len({(x["risk_mult"], x["setups"], x["score"], tuple(x["reasons"])) for x in v}) == 1
        assert [m for m, x in enumerate(v, 1) if x["season_note"]] == [1, 2, 3, 12]


def test_market_facts_still_count():
    f = lambda s, b, x=False: regime_verdict(month=12, spy_above_ema200=s, breadth_pct=b, vix_extreme=x)["risk_mult"]
    assert (f(True, .6), f(True, .3), f(False, .6), f(False, .3), f(False, .3, True)) == (1.0, 0.75, 0.75, 0.5, 0.25)
