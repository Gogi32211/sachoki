"""EMA° row: 1 ATR per bar = 45°, the turn bar, no look-ahead, no dependence on the zoom."""
import numpy as np
import pandas as pd

import ema_angle as ea


def _df(c, w=.5):
    c = np.asarray(c, float)
    return pd.DataFrame(dict(open=c, high=c + w, low=c - w, close=c))


def _bars(df):
    return [dict(date=str(i), close=float(x)) for i, x in enumerate(df["close"])]


def test_one_atr_per_bar_is_45_degrees():
    d = _df(100 + np.arange(400.), .5)                                       # +1 a day, true range 1.5 → atan(1 / 1.5)
    a = ea.angles(d.high, d.low, d.close)[20][0]
    assert abs(a[-1] - np.degrees(np.arctan(1 / 1.5))) < .1 and np.isnan(a[:20]).all()


def test_the_turn_is_the_first_bar_on_the_other_side():
    d = _df(np.r_[np.linspace(300, 200, 300), np.linspace(200, 320, 200)])
    b = _bars(d)
    ea.attach_bars(b, d)
    for s, k in (("20", 0), ("50", 1), ("200", 2)):
        t = [i for i, x in enumerate(b) if s in x.get("ema_turn", {})]
        assert len(t) == 1 and b[t[0]]["ema_turn"][s][0] == 1 and b[t[0]]["ema_turn"][s][1] == t[0] - int(s)
        assert b[t[0] - 1]["ema_ang"][k] <= 0 <= b[t[0]]["ema_ang"][k]


def test_past_values_do_not_change_and_the_zoom_does_not_matter():
    r = np.random.default_rng(1)
    d = _df(100 * np.exp(np.cumsum(r.normal(0, .02, 700))), 1.)
    full, cut, zoom = _bars(d), _bars(d[:600]), _bars(d)[-120:]
    ea.attach_bars(full, d)
    ea.attach_bars(cut, d[:600])
    ea.attach_bars(zoom, d)
    assert full[:600] == cut and full[-120:] == zoom


def test_a_young_stock_has_no_ema200_angle():
    d = _df(100 + np.sin(np.arange(120.)))
    b = _bars(d)
    ea.attach_bars(b, d)
    assert b[-1]["ema_ang"][2] is None and b[-1]["ema_ang"][0] is not None
