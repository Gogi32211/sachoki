"""Setup marks (EDGE row: Kell cycle / QM / VCP) must be known at the close of the bar they sit on, and up / down must mirror."""
import numpy as np
import pandas as pd

import setup_marks as sm

ALL = {"BnB↑", "BnB↓", "W-Pop", "W-Drop", "X-Back↑", "X-Back↓", "Exh", "RevExt", "QM", "VCP", "SWEEP↑", "25%✓", "SWEEP↓", "25%✓↓", "QM↓", "VCP↓",
       "PB20-50", "PB-GO", "PB20-50↓", "PB-GO↓",
       "R→S", "S→R", "FIB61", "FIB61↓"}
HAND = {k + d for k in ("VTURN", "VCONF", "VBASE") for d in "↑↓"}                                                   # rare on _frame: tested on their own
NO_WICKS = {"SWEEP↑", "SWEEP↓", "R→S", "S→R", "FIB61", "FIB61↓"}                                               # _frame has no long wicks: tested on their own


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
    assert seen - {"FLAG", "FLAG↓", "TIGHT", "TIGHT↓", "FIB61", "FIB61↓", "VOL-IN", "VOL-IN↓", "RUN↑", "RUN↓"} - HAND == ALL - NO_WICKS, ALL - seen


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


def test_tight_marks_the_pause_before_the_breakout():
    f = _flag_frame()
    full = sm.signals(*f)
    tight = [t for t, x in full.items() if "TIGHT" in {s for s, _ in x}]
    assert tight and tight[-1] == 95 and tight == list(range(tight[0], 96))    # every pause bar up to the one before FLAG, not the breakout
    for t in range(80, len(f[0])):
        assert sm.signals(*(x[:t + 1] for x in f)).get(t) == full.get(t), t
    down = sm.signals(*_mirror(f))
    assert [t for t, x in down.items() if "TIGHT↓" in {s for s, _ in x}] == tight


def test_the_whole_focus_setup_in_order():
    f = _flag_frame()
    for g, d in ((f, ""), (_mirror(f), "↓")):
        full = sm.signals(*g)
        at = lambda name: [t for t, x in full.items() if name in {s for s, _ in x}]
        vol, run, tight, flag = at("VOL-IN" + d), at("RUN" + (d or "↑")), at("TIGHT" + d), at("FLAG" + d)
        assert vol == [80] and len(run) == 1 and flag == [96]
        assert vol[0] < run[0] <= 87 < tight[0] < flag[0]
        for t in range(78, len(f[0])):
            assert sm.signals(*(x[:t + 1] for x in g)).get(t) == full.get(t), t
        info = dict(full[95])["TIGHT" + d]
        assert "სტოპი" in info and "რისკი" in info and "სტოპი" in dict(full[96])["FLAG" + d]


def _pull_frame():
    """a steady rise, a slow slide between EMA20 and EMA50, then a close back above EMA20"""
    up = 20 * 1.008 ** np.arange(110)
    c = np.r_[up, up[-1] * np.r_[.985, .97, .955, .945, .94, .938, .937, .936, .936, .937], up[-1] * 1.0]
    o = np.r_[c[0], c[:-1]]
    return o, np.maximum(o, c) * 1.004, np.minimum(o, c) * .996, c, np.full(len(c), 3e6)


def test_pullback_between_the_averages():
    f = _pull_frame()
    n = len(f[0])
    c = pd.Series(f[3])
    e20, e50 = (c.ewm(span=k, adjust=False).mean().to_numpy() for k in (20, 50))
    full = sm.signals(*f)
    at = lambda name, m: [t for t, x in m.items() if name in {s for s, _ in x}]
    zone = at("PB20-50", full)
    assert zone and zone[-1] == n - 2 and at("PB-GO", full) == [n - 1]
    for t in zone:
        assert all(e50[k] <= f[3][k] <= e20[k] for k in range(t - 4, t + 1))
    assert f[3][-1] > e20[-1]
    down = sm.signals(*_mirror(f))
    assert at("PB20-50↓", down) == zone and at("PB-GO↓", down) == [n - 1]


def _bars(c, last=None):
    """bars through the closes c, 0.1 wicks; last = (o, h, l, c) replaces the final bar"""
    c = np.asarray(c, float)
    o = np.r_[c[0], c[:-1]]
    h, l = np.maximum(o, c) + .1, np.minimum(o, c) - .1
    if last:
        o[-1], h[-1], l[-1], c[-1] = last
    return o, h, l, c, np.full(len(c), 1e6)


def _down(f):
    return 100 - f[0], 100 - f[2], 100 - f[1], 100 - f[3], f[4]


def _has(f, name):
    return [t for t, x in sm.signals(*f).items() if name in {s for s, _ in x}]


def test_old_resistance_holds_as_support():
    path = np.r_[np.linspace(18, 20, 60), np.linspace(20.3, 22, 6), np.linspace(21.7, 20.2, 6), np.linspace(20.5, 24, 12), np.linspace(23.7, 22.5, 5), 22.4]
    hammer = _bars(path, (22.35, 22.5, 21.9, 22.48))                          # the old high is 22.1
    assert _has(hammer, "R→S") == [len(path) - 1]
    assert _has(_down(hammer), "S→R") == [len(path) - 1]
    assert not _has(_bars(path, (22.35, 22.9, 21.9, 22.48)), "R→S")           # long upper wick
    assert not _has(_bars(path, (22.0, 22.1, 21.4, 22.05)), "R→S")            # closed under the level


def test_engulfing_at_the_618_line():
    path = np.r_[np.full(60, 20.) + np.tile([.05, -.05], 30), np.linspace(20.5, 26, 14), np.linspace(25.7, 22.9, 9), 22.6, 22.9]
    good = _bars(path, (22.58, 23.1, 22.55, 23.0))
    assert _has(good, "FIB61") == [len(path) - 1]
    assert _has(_down(good), "FIB61↓") == [len(path) - 1]
    assert not _has(_bars(path, (22.58, 22.8, 22.55, 22.75)), "FIB61")        # does not engulf the red body
    shallow = np.r_[path[:74], np.linspace(25.7, 24.6, 4), 24.3, 24.6]
    assert not _has(_bars(shallow, (24.28, 24.8, 24.25, 24.7)), "FIB61")      # only ~30 % back


def _base_frame():
    """a fall, then a base 19-21: heavy red bars first, heavy green ones later, a break at the end"""
    base = np.tile([19.4, 20.6, 19.6, 20.4, 19.5], 6)
    c = np.r_[np.linspace(30, 28, 60), np.linspace(27, 20.5, 10), base, 19.7, 19.9, 20.1, 20.3, 20.5, 20.7, 20.8, 22.5]
    o = np.r_[c[0], c[:-1]]
    v = np.where(c < o, 2e6, 1e6)
    v[88:] = np.where(c[88:] > o[88:], 4e6, 1e6)
    return o, np.maximum(o, c) + .3, np.minimum(o, c) - .3, c, v


def test_volume_hand_over_inside_a_base():
    f = _base_frame()
    n = len(f[0])
    one = {k: _has(f, k) for k in ("VTURN↑", "VCONF↑", "VBASE↑")}
    assert all(len(x) == 1 for x in one.values()), one
    a, b, e = (one[k][0] for k in ("VTURN↑", "VCONF↑", "VBASE↑"))
    assert a < b < e == n - 1
    up = f[3] > f[0]
    assert f[4][a - 9:a + 1][up[a - 9:a + 1]].sum() >= f[4][a - 9:a + 1][~up[a - 9:a + 1]].sum()
    full = sm.signals(*f)
    for t in range(61, n):
        assert sm.signals(*(x[:t + 1] for x in f)).get(t) == full.get(t), t
    assert [_has(_mirror(f), k + "↓") for k in ("VTURN", "VCONF", "VBASE")] == [[a], [b], [e]]
    lost = [x.copy() for x in f]
    lost[3][a + 1], lost[2][a + 1] = 18., 17.9                                # a close under the floor cancels the rest
    assert _has(lost, "VTURN↑") == [a] and not _has(lost, "VCONF↑") and not _has(lost, "VBASE↑")


def test_slow_poc_drift():
    n = 100
    f = [np.full(n, 20.), np.full(n, 20.5), np.full(n, 19.5), np.full(n, 20.), np.full(n, 1e6)]
    poc = np.r_[np.full(80, 20.), np.linspace(20.02, 20.4, 20)]
    at = lambda p, name, tf="1d": [t for t, x in sm.signals(*f, tf, p).items() if name in {s for s, _ in x}]
    hit = at(poc, "POC↗")
    assert len(hit) == 1 and hit[0] >= 80 and not at(poc, "POC↘")
    assert at(40 - poc, "POC↘") == hit and not at(40 - poc, "POC↗")
    assert not at(np.r_[poc[:80], np.linspace(20.5, 30, 20)], "POC↗")         # more than 2 ATR is not slow
    assert not at(poc, "POC↗", "1w") and not at(np.full(n, np.nan), "POC↗")
    full = sm.signals(*f, "1d", poc)
    for t in range(61, n):
        assert sm.signals(*(x[:t + 1] for x in f), "1d", poc[:t + 1]).get(t) == full.get(t), t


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
    assert {"SWEEP↑", "25%✓", "SWEEP↓", "25%✓↓"} <= seen and seen & {"R→S", "S→R"}


def test_attach_writes_its_own_field_only():
    o, h, l, c, v = _frame(3)
    bars = [dict(date=str(d)[:10], open=a, high=b, low=x, close=y, volume=z) for d, a, b, x, y, z in
            zip(pd.bdate_range("2024-01-01", periods=len(c)), o, h, l, c, v)]
    before = set(bars[0])
    sm.attach_bars(bars, "1d")
    assert set().union(*bars) - before - {"setup_lv"} == {"setup_marks", "setup_marks_info"}
    n = [dict(b) for b in bars[:5]]
    sm.attach_bars(n, "15m")
    assert n == bars[:5]


def test_focus_levels_match_the_text_and_mirror():
    f = _flag_frame()
    lv = {}
    full = sm.signals(*f, levels=lv)
    assert full == sm.signals(*f)
    flag = lv[96]["FLAG"]
    assert flag["stop"] < flag["line"] < f[3][96] and flag["move"] > 25
    assert f"პაუზა {flag['stop']:.2f}–{flag['line']:.2f}" in dict(full[96])["FLAG"]
    got = {}
    sm.focus(*f[1:], "1d", lambda i, name, info, x=None: got.setdefault(i, []).append((name, info)))
    chain = {"VOL-IN", "RUN↑", "TIGHT", "FLAG", "VOL-IN↓", "RUN↓", "TIGHT↓", "FLAG↓"}
    assert {i: set(x) for i, x in got.items()} == {i: y for i, x in full.items() if (y := {z for z in x if z[0] in chain})}


def test_focus_list_state():
    import focus_setup as fs
    o, h, l, c, v = _flag_frame()
    at = lambda k, **x: fs.state(*(np.r_[y[:k], x.get(n, [])] for n, y in (("h", h), ("l", l), ("c", c), ("v", v))))
    assert (at(96)["step"], at(96)["side"]) == (3, 1)                         # the pause, one bar before the breakout
    s4 = at(97)
    assert (s4["step"], s4["how"], s4["ago"]) == (4, "volume", 0) and s4["line"] == at(96)["line"]
    line, stop = at(96)["line"], at(96)["stop"]
    quiet = at(96, h=[line + .1], l=[stop + .1], c=[line - .1], v=[1e6])      # touched the line without a volume close
    assert quiet is None or quiet["step"] in (3, 4)
    dead = at(97, h=[stop], l=[stop - 3], c=[stop - 2.9], v=[5e6])            # closed under the stop: no longer in the list as a breakout
    assert dead is None or dead["step"] != 4
    m = tuple(40 ** 2 / x for x in (l, h, c))
    down = fs.state(*(x[:97] for x in m), v[:97])
    assert (down["step"], down["side"]) == (4, -1) and down["stop"] > down["line"]
