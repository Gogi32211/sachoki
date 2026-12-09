"""Swing chips must sit on the bar where they are knowable (user 2026-11-01).

confirmed_swing_chips emits the label of a 3-3 pivot on pivot + 3. Truncating the frame at any bar t must reproduce
exactly the chips the full history shows at t — a chip that appears only with more history is a stamped-back label.
"""
import numpy as np
import pandas as pd

from analyzers.tz_wlnbb.swing_classifier import classify_swings, confirmed_swing_chips


def _frame(seed, n=220):
    rng = np.random.default_rng(seed)
    c = 50 + np.cumsum(rng.normal(0, 1, n))
    o = c + rng.normal(0, 0.3, n)
    return pd.DataFrame({"open": o, "high": np.maximum(o, c) + 0.5, "low": np.minimum(o, c) - 0.5,
                         "close": c, "volume": 1e6})


def _chips(df):
    return [sorted(r["chip"] for r in (v or [])) for v in confirmed_swing_chips(classify_swings(df))]


def test_swing_chips_do_not_read_the_future():
    seen = set()
    for seed in (1, 2, 3):
        base = _frame(seed)
        full = _chips(base)
        seen |= {c for v in full for c in v}
        for t in range(30, len(base)):
            assert _chips(base.iloc[:t + 1])[t] == full[t], (seed, t)
    assert {"HL", "LL", "HH", "LH"} <= seen


def test_oklo_like_internal_ll_is_structural_hl():
    # high 58 → leg origin 45 → HH 73 → internal low 52 → LH 64 → lower low 50 (above 45) ⇒ LL·sHL, 3 bars after the low
    path = [40, 44, 48, 52, 58, 54, 50, 47, 45, 50, 56, 62, 68, 73, 68, 62, 56, 52, 57, 60, 64, 60, 55, 50, 54, 57, 60, 63, 66]
    c = np.array(path, float)
    df = pd.DataFrame({"open": c, "high": c + 0.5, "low": c - 0.5, "close": c, "volume": 1e6})
    out = confirmed_swing_chips(classify_swings(df))
    i = path.index(50, 10)
    assert not any(r["piv"] == i for r in out[i] or [])            # nothing about this low on the low's own bar
    assert [r["chip"] for r in out[i + 3]] == ["LL·sHL"]
    assert out[i + 3][0]["ref"][1] == 44.5


def _numbered(df):
    out = confirmed_swing_chips(classify_swings(df))
    from analyzers.tz_wlnbb.swing_classifier import number_swings
    hl, lh = number_swings(out)
    return [sorted((r["chip"], r.get("n")) for r in (v or [])) for v in out], hl, lh


def test_hl_lh_numbering_does_not_read_the_future_and_restarts():
    for seed in (1, 2, 3, 4):
        base = _frame(seed, 260)
        full, hl, lh = _numbered(base)
        for t in range(30, len(base), 7):
            ct, ht, lt = _numbered(base.iloc[:t + 1])
            assert ct[t] == full[t] and ht[t] == hl[t] and lt[t] == lh[t], (seed, t)
        # the HL count restarts at every LL and climbs by one per HL; unknown (None) before the first LL
        cnt = None
        for v in full:
            for chip, n in v:
                if chip in ("LL", "LL·sHL"):
                    cnt = 0
                elif chip == "HL":
                    if cnt is None:
                        assert n is None
                    else:
                        cnt += 1
                        assert n == cnt
