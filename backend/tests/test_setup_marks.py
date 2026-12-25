"""Setup marks (EDGE row: Kell cycle / QM / VCP) must be known at the close of the bar they sit on, and up / down must mirror."""
import numpy as np
import pandas as pd

import setup_marks as sm

ALL = {"BnB↑", "BnB↓", "W-Pop", "W-Drop", "X-Back↑", "X-Back↓", "Exh", "RevExt", "QM", "VCP", "SWEEP↑", "25%✓", "SWEEP↓", "25%✓↓", "QM↓", "VCP↓"}
NO_WICKS = {"SWEEP↑", "SWEEP↓"}                                               # _frame has no long wicks: tested on their own


def _frame(seed, n=420):
    rng = np.random.default_rng(seed)
    vol = np.repeat(rng.choice([.006, .02, .045], n // 20 + 1), 20)[:n]
    drift = np.repeat(rng.choice([-.004, 0, .006], n // 40 + 1), 40)[:n]
    c = 40 * np.exp(np.cumsum(rng.normal(drift, vol)))
    o = c * np.exp(rng.normal(0, vol / 2))
    h, l = np.maximum(o, c) * (1 + vol / 2), np.minimum(o, c) * (1 - vol / 2)
    return o, h, l, c, 3e6 * np.exp(rng.normal(0, .6, n))


def test_marks_do_not_read_the_future():
    seen = set()
    for seed in range(40):
        f = _frame(seed)
        full = sm.signals(*f)
        seen |= {s for x in full.values() for s, _ in x}
        if seed < 6:
            for t in range(61, len(f[0]), 3):
                assert sm.signals(*(x[:t + 1] for x in f)).get(t) == full.get(t), (seed, t)
    assert seen - {"FLAG", "FLAG↓"} == ALL - NO_WICKS, ALL - seen


def test_qm_and_vcp_bars_are_stable_when_truncated():
    hit = 0
    for seed in range(40):
        f = _frame(seed)
        for t, lst in sm.signals(*f).items():
            if {s for s, _ in lst} & {"QM", "VCP", "QM↓", "VCP↓"}:
                hit += 1
                assert sm.signals(*(x[:t + 1] for x in f)).get(t) == lst
    assert hit


def _flag_frame(wick=.3):
    c = np.r_[np.full(80, 20.) + np.tile([.1, -.1], 40), np.linspace(20.5, 29, 8), 27.6, 27.8, np.tile([28.0, 28.1], 3), 29.2, 31]
    o = np.r_[c[0], c[:-1]]
    v = np.r_[np.full(80, 1e6), np.full(8, 5e6), np.full(8, 1.2e6), 4e6, 6e6]
    return o, np.maximum(o, c) + wick, np.minimum(o, c) - wick, c, v


def test_flag_fires_on_the_breakout_bar_only():
    f = _flag_frame()
    hit = [t for t, x in sm.signals(*f).items() if "FLAG" in {s for s, _ in x}]
    assert hit == [96]
    assert "FLAG" in {s for s, _ in sm.signals(*(x[:97] for x in f))[96]}


def test_flag_skips_a_price_pinned_to_a_deal():
    assert not any("FLAG" in {s for s, _ in x} for x in sm.signals(*_flag_frame(wick=.05)).values())


def _mirror(f, top=1600.):
    """the same chart upside down: price -> top / price (percent moves swap sides)"""
    o, h, l, c, v = f
    return top / o, top / l, top / h, top / c, v


def test_bearish_marks_are_the_mirror_image():
    pairs, hit = {"QM": "QM↓", "VCP": "VCP↓", "FLAG": "FLAG↓"}, set()
    pick = lambda f, names: {(t, s) for t, x in sm.signals(*f).items() for s, _ in x if s in names}
    for f in [_frame(k) for k in range(40)] + [_flag_frame()]:
        f = (*f[:4], f[4] * 20)                                # both sides stay above the dollar-volume floor of QM
        up = {(t, pairs[s]) for t, s in pick(f, pairs) if min(f[3][t - 1], 1600 / f[3][t - 1]) >= 8}
        down = {(t, s) for t, s in pick(_mirror(f), set(pairs.values())) if min(f[3][t - 1], 1600 / f[3][t - 1]) >= 8}
        assert up == down
        hit |= {s for _, s in down}
    assert hit == set(pairs.values())


def _last_two(prev, cur):
    """marks of the last bar when the last two bars are prev, cur = (o, h, l, c)"""
    x = np.array([(20., 20.5, 19.5, 20.)] * 70 + [prev, cur]).T
    return {s for s, _ in sm.signals(*x, np.full(72, 1e6)).get(71, [])}


def test_sweep_and_quarter_line():
    red = (20.4, 20.5, 19.5, 19.6)                                            # range 1.00 -> the 25 % line is 20.25
    assert "SWEEP↑" in _last_two(red, (19.7, 19.9, 19.0, 19.8))
    assert "SWEEP↑" not in _last_two(red, (19.7, 19.9, 19.0, 19.4))           # closed under the old low
    assert "SWEEP↑" not in _last_two(red, (19.1, 19.9, 19.0, 19.8))           # no lower wick
    assert "SWEEP↑" not in _last_two((19.6, 20.5, 19.5, 20.4), (19.7, 19.9, 19.0, 19.8))    # previous bar green
    assert "25%✓" in _last_two(red, (20.4, 21., 20.25, 20.9))
    assert "25%✓" not in _last_two(red, (20.4, 21., 20.24, 20.9))
    green = (19.6, 20.5, 19.5, 20.4)                                            # the bearish line is 19.75
    assert "SWEEP↓" in _last_two(green, (20.3, 21.0, 20.1, 20.2))
    assert "SWEEP↓" not in _last_two(green, (20.3, 21.0, 20.1, 20.6))         # closed above the old high
    assert "SWEEP↓" not in _last_two(green, (20.9, 21.0, 20.1, 20.2))         # no upper wick
    assert "SWEEP↓" not in _last_two(red, (20.3, 21.0, 20.1, 20.2))           # previous bar red
    assert "25%✓↓" in _last_two(green, (19.6, 19.75, 19., 19.1))
    assert "25%✓↓" not in _last_two(green, (19.6, 19.76, 19., 19.1))


def test_sweep_and_quarter_line_do_not_read_the_future():
    seen = set()
    for seed in range(3):
        o, h, l, c, v = _frame(seed, 300)
        rng = np.random.default_rng(seed + 100)
        f = o, h * (1 + rng.exponential(.01, 300)), l * (1 - rng.exponential(.01, 300)), c, v
        full = sm.signals(*f)
        seen |= {s for x in full.values() for s, _ in x}
        for t in range(61, 300, 2):
            assert sm.signals(*(x[:t + 1] for x in f)).get(t) == full.get(t), (seed, t)
    assert {"SWEEP↑", "25%✓", "SWEEP↓", "25%✓↓"} <= seen


def test_attach_writes_its_own_field_only():
    o, h, l, c, v = _frame(3)
    bars = [dict(date=str(d)[:10], open=a, high=b, low=x, close=y, volume=z) for d, a, b, x, y, z in
            zip(pd.bdate_range("2024-01-01", periods=len(c)), o, h, l, c, v)]
    before = set(bars[0])
    sm.attach_bars(bars, "1d")
    assert set().union(*bars) - before == {"setup_marks", "setup_marks_info"}
    n = [dict(b) for b in bars[:5]]
    sm.attach_bars(n, "15m")
    assert n == bars[:5]
