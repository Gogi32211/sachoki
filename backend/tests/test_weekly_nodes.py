"""The weekly research nodes follow the exchange calendar, not the local Saturday (user 2027-01-01)."""
import os
import runpy
import sys

import pandas as pd
import pytest
import yaml

import analytics
from analytics import weekly

NODES = [n for n in yaml.safe_load(open(os.path.join(os.path.dirname(analytics.__file__), "nodes.yaml")))["nodes"]
         if "--weekly" in (n.get("nightly") or [])]


@pytest.mark.parametrize("night,runs", [                                       # the nodes start about 03:00 UTC, 07:00 in Tbilisi
    ("2026-12-19", True),      # Saturday after an ordinary Friday
    ("2026-12-24", False),
    ("2026-12-25", True),      # Friday closed: the week ended on Thursday
    ("2027-01-01", True),      # the same
    ("2026-12-31", False),
    ("2027-01-05", False),     # the next nightly
    ("2027-01-08", False),     # Friday morning, Thursday's session
    ("2027-01-09", True),
    ("2027-03-26", True),      # Good Friday
    ("2027-06-18", True),      # Juneteenth observed
    ("2027-12-24", True),      # Christmas observed
])
def test_nights(night, runs):
    assert weekly.due(pd.Timestamp(night + " 03:00", tz="UTC")) is runs


def test_one_run_a_week_all_year():
    import exchange_calendars as xc
    s = xc.get_calendar("XNYS").sessions_in_range("2026-01-01", "2027-10-29")
    ran = [d for d in s if weekly.due(pd.Timestamp(d, tz="UTC") + pd.Timedelta(hours=27))]
    assert [d.isocalendar()[:2] for d in ran] == sorted({d.isocalendar()[:2] for d in s})


def test_calendar_failure_falls_back_to_saturday(monkeypatch):
    import week_box
    monkeypatch.setattr(week_box, "week_over", lambda now=None: 1 / 0)
    for wday in (4, 5):
        monkeypatch.setattr(weekly.time, "localtime", lambda w=wday: type("T", (), {"tm_wday": w})())
        assert weekly.due() is (wday == 5)


@pytest.mark.parametrize("cmd", [n["cmd"] for n in NODES])
def test_every_weekly_node_asks_the_rule(cmd, monkeypatch, capsys):
    monkeypatch.setattr(weekly, "due", lambda now=None: False)
    monkeypatch.setattr(sys, "argv", [cmd, "--weekly"])
    with pytest.raises(SystemExit) as e:
        runpy.run_module(cmd, run_name="__main__")
    assert e.value.code == 0 and "skipped" in capsys.readouterr().out
