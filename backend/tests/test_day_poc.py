"""POC row: the fullest price bin of the regular session, closed above / below it, empty when the 15m bars do not fit the daily bar."""
import numpy as np
import pandas as pd

import day_poc as dp


def _x(day="2026-12-01", n=26, scale=1.0, vol_at=5):
    """26 bars stepping 100 -> 126, the heavy bar is number vol_at (100 + vol_at .. 101 + vol_at)"""
    lo = 100. + np.arange(n)
    v = np.where(np.arange(n) == vol_at, 1e6, 1e3)
    return pd.DataFrame(dict(day=day, m=570 + 15 * np.arange(n), high=(lo + 1) * scale, low=lo * scale, close=(lo + .5) * scale, volume=v, n=26., src=15))


def _bar(**k):
    return {**dict(date="2026-12-01", open=100, high=126, low=100, close=125.5), **k}


def test_poc_is_where_the_volume_was(monkeypatch):
    monkeypatch.setattr(dp, "_bars", lambda t, f: _x())
    b = _bar()
    dp.attach_bars([b], "X")
    assert 105 <= b["poc"] <= 106 and b["poc_side"] == 1 and 19 <= b["poc_pos"] <= 23
    assert abs(b["poc_dist"] - 100 * (125.5 / b["poc"] - 1)) < .01


def test_close_below_and_at_the_poc(monkeypatch):
    x = _x(vol_at=20)
    for c, side in ((101.0, -1), (120.5, 0)):
        y = x.copy()
        y.loc[25, "close"] = c
        monkeypatch.setattr(dp, "_bars", lambda t, f, y=y: y)
        b = _bar(close=c)
        dp.attach_bars([b], "X")
        assert b["poc_side"] == side


def test_split_basis_is_rescaled_and_misfits_stay_empty(monkeypatch):
    monkeypatch.setattr(dp, "_bars", lambda t, f: _x(scale=10))                # 15m still before a 10:1 split
    b = _bar()
    dp.attach_bars([b], "X")
    assert 105 <= b["poc"] <= 106
    b = _bar(high=135, low=100)                                                          # the daily bar saw prices the 15m bars never had
    dp.attach_bars([b], "X")
    assert "poc" not in b
    monkeypatch.setattr(dp, "_bars", lambda t, f: _x().iloc[:9])               # a third of the session only
    b = _bar(high=109, close=108.5)
    dp.attach_bars([b], "X")
    assert "poc" not in b
