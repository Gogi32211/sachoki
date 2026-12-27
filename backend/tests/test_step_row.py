"""FOCUS·PB row: P1-P3 are known at the close of their bar, mirror exactly, ignore the zoom; the Focus marks match the chart's."""
import numpy as np
import pandas as pd

import setup_marks as sm
import step_row as sr
from tests.test_setup_marks import _flag_frame, _frame, _mirror


def _df(f):
    return pd.DataFrame(dict(zip(("open", "high", "low", "close", "volume"), f)))


def _bars(df):
    return [dict(date=str(i), **{k: float(x) for k, x in r.items()}) for i, r in enumerate(df.to_dict("records"))]


def _hug():
    """a rise, a dip under EMA20 with one close there, two closes on the line, then up again (SOFI, May 2025)"""
    up = 20 * 1.008 ** np.arange(110)
    c = np.r_[up, up[-1] * np.r_[.985, .97, .955, .945, .938, .943, .943], up[-1] * .985, up[-1] * 1.0]
    o = np.r_[c[0], c[:-1]]
    return o, np.maximum(o, c) * 1.004, np.minimum(o, c) * .996, c, np.full(len(c), 1e6)


def test_p1_is_the_close_back_above_ema20():
    o, h, l, c, _ = _hug()
    got = {i: x for i, x in sr.pullbacks(o, h, l, c).items() if x[0][0] == "P1"}
    assert len(got) == 1
    i = next(iter(got))
    e2 = sm._ema(c, 20)
    assert c[i] > e2[i] and (c[i - 3:i] <= e2[i - 3:i] + .25 * sm._atr(h, l, c)[i - 3:i]).all() and got[i][0][1] == 1 and "სტოპი" in got[i][0][2]
    down = sr.pullbacks(1 / o, 1 / l, 1 / h, 1 / c)
    assert [(k, x[0][:2]) for k, x in down.items() if x[0][0] == "P1"] == [(i, ("P1", -1))]


def test_marks_do_not_read_the_future():
    seen = set()
    for seed in range(12):
        o, h, l, c, _ = _frame(seed)
        r = np.random.default_rng(seed)                                       # longer wicks, so that hammers exist
        h, l = h * (1 + r.exponential(.008, len(c))), l * (1 - r.exponential(.008, len(c)))
        full = sr.pullbacks(o, h, l, c)
        seen |= {x[:2] for v in full.values() for x in v}
        for t in range(61, len(c), 5):
            assert sr.pullbacks(o[:t + 1], h[:t + 1], l[:t + 1], c[:t + 1]).get(t) == full.get(t), (seed, t)
    assert {("P1", 1), ("P1", -1), ("P2", 1), ("P2", -1)} <= seen


def test_loose_rules_keep_every_strict_fib_and_the_strict_defaults_are_unchanged():
    assert sm.STRICT == dict(brk=10, away=1.5, near=.25, wick=.5, up=.25, leg=6, lo=.5, hi=.66, lag=1, eng=.1)
    n = 0
    for seed in range(300):
        o, h, l, c, _ = _frame(seed)
        a, S, L = sm._atr(h, l, c), [], []
        sm._fib(o, h, l, c, a, 1, lambda i, *_: S.append(i))
        sm._fib(o, h, l, c, a, 1, lambda i, *_: L.append(i), sm.LOOSE)
        assert set(S) <= set(L)
        n += len(L)
    assert n


def test_focus_steps_in_the_row_and_no_dependence_on_the_zoom():
    for g, s in ((_flag_frame(), 1), (_mirror(_flag_frame()), -1)):
        d = _df(g)
        b = _bars(d)
        sm.attach_bars(b, "1d")
        sr.attach_bars(b, d, "1d")
        steps = [x[0] for y in b for x in y.get("step_row", []) if x[0][0] != "P" and x[1] == s]
        assert steps[:3] == ["1", "2", "3"] and steps[3][0] == "4" and steps.count("3") == 1, steps
    d = _df(_frame(3))
    full, zoom = _bars(d), _bars(d)[-150:]
    sr.attach_bars(full, d)
    sr.attach_bars(zoom, d)
    assert full[-150:] == zoom


def test_other_timeframes_and_foreign_bars_are_left_alone():
    d = _df(_hug())
    b = _bars(d)
    sr.attach_bars(b, d, "15m")
    assert not any("step_row" in x for x in b)
    for x in b:
        x["close"] *= 1.1
    sr.attach_bars(b, d, "1d")
    assert not any("step_row" in x for x in b)
