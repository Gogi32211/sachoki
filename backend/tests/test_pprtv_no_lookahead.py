"""PP+RTV must be live-safe (lookahead fix 2026-10-11).

The Williams 3-3 pivot behind PP+RTV is only known 3 bars after the pivot bar. The signal used to be
stamped on the pivot bar itself, so its value at t depended on bars t+1..t+3. This test changes only
the FUTURE of a frame and asserts that nothing at or before t moves.
"""
import numpy as np
import pandas as pd

from studio.enricher import _classify_pivots, _compute_prebreak_extra


def _frame(seed=1, n=160):
    rng = np.random.default_rng(seed)
    c = 50 + np.cumsum(rng.normal(0, 1, n))
    o = c + rng.normal(0, 0.3, n)
    return pd.DataFrame({"date": pd.date_range("2025-01-01", periods=n, freq="B"),
                         "open": o, "high": np.maximum(o, c) + 0.5, "low": np.minimum(o, c) - 0.5,
                         "close": c, "volume": 1e6})


def _pprtv(df):
    df = _classify_pivots(df.copy(), pivot_lr=3, suffix="3")
    return _compute_prebreak_extra(df)["pb_pp_rtv"].to_numpy()


def test_pprtv_does_not_read_the_future():
    base = _frame()
    full = _pprtv(base)
    assert full.sum() > 0, "fixture must contain PP+RTV events"
    for t in range(40, len(base) - 5, 7):
        cut = _pprtv(base.iloc[: t + 1].reset_index(drop=True))
        assert (cut == full[: t + 1]).all(), f"PP+RTV up to bar {t} changed when the future was removed"


def test_pprtv_marks_the_confirmation_bar():
    df = _classify_pivots(_frame(2), pivot_lr=3, suffix="3")
    out = _compute_prebreak_extra(df.copy())
    piv = (df["is_pivot_high_3"].fillna(0).astype(bool) | df["is_pivot_low_3"].fillna(0).astype(bool)).to_numpy()
    on = np.flatnonzero(out["pb_pp_rtv"].to_numpy() == 1)
    assert len(on) and piv[on - 3].all()
