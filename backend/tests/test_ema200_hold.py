"""E200✓ / E200✗ must be known at the close of day 10, mirror each other, and not depend on how many bars are shown."""
import numpy as np
import pandas as pd

import ema200_hold as E


def _frame(seed, n=1100):
    rng = np.random.default_rng(seed)
    drift = np.repeat(rng.choice([-.004, 0, .005], n // 60 + 1), 60)[:n]
    c = 40 * np.exp(np.cumsum(rng.normal(drift, .018)))
    o = np.r_[c[0], c[:-1]] * np.exp(rng.normal(0, .012, n))
    h, l = np.maximum(o, c) * (1 + .004), np.minimum(o, c) * (1 - .004)
    d = [str(x)[:10] for x in pd.bdate_range("2020-01-01", periods=n)]
    spy = pd.Series(400 * np.exp(np.cumsum(rng.normal(.0002, .008, n))), index=d)
    return o, h, l, c, 3e6 * np.exp(rng.normal(0, .6, n)), d, spy


def test_known_on_day_ten_and_causal():
    seen = 0
    for k in range(40):
        o, h, l, c, v, d, spy = _frame(k)
        full = E.crossings(o, h, l, c, v, d, spy)
        for j, s, x in full:
            assert j == x["back"] + 10 and all(1 <= x[q] <= 10 for q in ("gap", "rs", "prep")) and x["dist"] >= 2
            m = j + 1                                                          # the same mark with the bars up to that close only
            assert (j, s, x) in E.crossings(o[:m], h[:m], l[:m], c[:m], v[:m], d[:m], spy[:m])
            assert not [y for y in E.crossings(o[:j], h[:j], l[:j], c[:j], v[:j], d[:j], spy[:j]) if y[2]["back"] == x["back"]]
            seen += 1
    assert seen >= 10


def test_ten_closes_on_the_side():
    for k in range(20):
        o, h, l, c, v, d, spy = _frame(k)
        e = pd.Series(c).ewm(span=200, adjust=False).mean().to_numpy()
        for j, s, x in E.crossings(o, h, l, c, v, d, spy):
            i = x["back"]
            assert (s * (c - e)[i:j + 1] > 0).all() and s * (c - e)[i - 1] <= 0


def test_both_sides_exist_and_never_overlap():
    n = {1: 0, -1: 0}
    for k in range(40):
        o, h, l, c, v, d, spy = _frame(k)
        a = E.crossings(o, h, l, c, v, d, spy)
        assert all(q[0] - p[0] > 1 for p, q in zip(a, a[1:]))
        for j, s, x in a:
            g = x["back"] + x["gap"]
            assert l[g] > h[g - 1] if s > 0 else h[g] < l[g - 1]
            n[s] += 1
    assert min(n.values()) >= 5


def test_attach_adds_to_the_other_marks(monkeypatch):
    import spy_regime
    for k in range(40):
        o, h, l, c, v, d, spy = _frame(k)
        m = [x for x in E.crossings(o, h, l, c, v, d, spy) if x[0] >= 800]
        if m:
            break
    monkeypatch.setattr(spy_regime, "spy_close", lambda: spy)
    df = pd.DataFrame(dict(open=o, high=h, low=l, close=c, volume=v), index=pd.to_datetime(d).tz_localize("UTC"))
    bars = [{"date": x, "setup_marks": ["QM"], "setup_marks_info": {"QM": "t"}} for x in d[800:]]
    E.attach_bars(bars, df)
    j, s, x = m[0]
    b = bars[j - 800]
    name = E.UP if s > 0 else E.DN
    assert b["setup_marks"] == ["QM", name] and set(b["setup_marks_info"]) == {"QM", name}
    assert sum(name in y["setup_marks"] or (E.DN if s > 0 else E.UP) in y["setup_marks"] for y in bars) == len(m)


def test_no_spy_no_mark():
    o, h, l, c, v, d, spy = _frame(1)
    assert E.crossings(o, h, l, c, v, d, pd.Series(dtype=float)) == []
