"""Unit tests for brain.expectation (pctile, Brain-exit kernel) and brain.drift (status rules, fail-closed seal).

Pure: no DuckDB, no frame build — synthetic inputs only, milliseconds.
"""
import hashlib
import os
import sys

import numpy as np
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from brain import drift as DR  # noqa: E402
from brain import expectation as X  # noqa: E402


# ───────── pctile ─────────
def _grid(sample):
    return list(np.percentile(np.asarray(sample, float), X.GRID))


def test_pctile_monotone_with_ties():
    rng = np.random.default_rng(0)
    # a Brain-like distribution: a big flat mass at the stop (-4%) plus a right tail
    s = np.r_[np.full(700, -4.0), rng.normal(3, 8, 300)]
    g = _grid(s)
    xs = np.linspace(-30, 40, 2001)
    p = [X.pctile_from_grid(g, x) for x in xs]
    assert all(b >= a for a, b in zip(p, p[1:])), "pctile must be non-decreasing in the realized return"
    assert p[0] == 0.0 and p[-1] == 100.0
    # the tie at -4 gets the middle of its probability mass (~0..70 -> ~35)
    assert 25 <= X.pctile_from_grid(g, -4.0) <= 45


def test_pctile_matches_empirical_cdf():
    rng = np.random.default_rng(1)
    s = rng.normal(0, 5, 5000)
    g = _grid(s)
    for x in (-5, 0, 2.5, 7):
        assert abs(X.pctile_from_grid(g, x) - (s < x).mean() * 100) < 1.5


def test_pctile_none_inputs():
    assert X.pctile_from_grid(None, 1.0) is None
    assert X.pctile_from_grid(_grid(np.arange(100.0)), float("nan")) is None


# ───────── Brain-exit kernel on a hand-built path ─────────
def _sim(o, h, l, c, atrp, mode=0, gap=False, below=np.nan, stop=np.nan):
    n = len(c)
    starts = np.zeros(n, np.int64); ends = np.full(n, n, np.int64)
    return X.brain_sim(np.array(o, float), np.array(h, float), np.array(l, float), np.array(c, float),
                       np.array(atrp, float), starts, ends, np.array([0], np.int64),
                       np.array([below]), np.array([stop]), mode, gap, 0.0)


def test_kernel_pullback_fill_then_structural_stop():
    # bar0 fire: low 98 close 100 -> stop = max(min(98*0.995, 96), 85) = 96
    o = [99, 99.0, 97.5, 96.5]
    h = [101, 99.5, 99.0, 97.0]
    l = [98, 98.5, 97.0, 95.0]     # bar2 dips under 98 and closes green -> fill at 98.5
    c = [100, 99.0, 98.5, 95.5]    # bar3 low 95 <= 96 -> exit AT 96 (gap-blind)
    f, q, e, st, r, hd, why = _sim(o, h, l, c, [0.02] * 4)
    assert f[0] == 1 and q[0] == 2 and e[0] == 98.5
    assert abs(st[0] - 96.0) < 1e-9
    assert why[0] == X.R_STOP and abs(r[0] - (96 / 98.5 - 1) * 100) < 1e-9


def test_kernel_expires_after_five_bars():
    o = [100] + [101] * 6; h = [101] + [102] * 6; l = [99] + [100] * 6; c = [100] + [101.5] * 6
    f, *_ = _sim(o, h, l, c, [0.02] * 7)
    assert f[0] == 0                       # never undercut low[D]=99 in D+1..D+5


def test_kernel_gap_aware_exits_at_open():
    o = [99, 99.0, 97.5, 94.0]; h = [101, 99.5, 99.0, 95.0]; l = [98, 98.5, 97.0, 93.0]; c = [100, 99.0, 98.5, 94.5]
    *_, r, hd, why = _sim(o, h, l, c, [0.02] * 4, gap=True)
    assert why[0] == X.R_STOP and abs(r[0] - (94.0 / 98.5 - 1) * 100) < 1e-9   # opened through the 96 stop


# ───────── drift status rules ─────────
P_OK = {"days": 40, "mean": 0.5, "hi": 1.5}


def test_status_no_fires_and_insufficient():
    assert DR.status_from(has_codes=False, ref_days=500, ref_q25=0.0, post=P_OK, quarters=[])[0] == "no_fires"
    assert DR.status_from(has_codes=True, ref_days=5, ref_q25=0.0, post=P_OK, quarters=[])[0] == "no_fires"
    assert DR.status_from(has_codes=True, ref_days=500, ref_q25=0.0, post={"days": 9, "mean": -5, "hi": -1},
                          quarters=[])[0] == "insufficient"


def test_status_broken_needs_two_consecutive_eligible_quarters():
    qs = [{"q": "2026Q3", "days": 30, "mean": -2, "hi": -0.5}, {"q": "2026Q4", "days": 30, "mean": -2, "hi": -0.2}]
    post = {"days": 60, "mean": -2, "hi": -0.4}
    assert DR.status_from(has_codes=True, ref_days=500, ref_q25=0.0, post=post, quarters=qs)[0] == "broken"
    # a gap quarter breaks consecutiveness
    qs_gap = [qs[0], {"q": "2027Q1", "days": 30, "mean": -2, "hi": -0.2}]
    assert DR.status_from(has_codes=True, ref_days=500, ref_q25=0.0, post=post, quarters=qs_gap)[0] == "weakening"
    # the second quarter too thin -> not broken
    qs_thin = [qs[0], {"q": "2026Q4", "days": 9, "mean": -2, "hi": -0.2}]
    assert DR.status_from(has_codes=True, ref_days=500, ref_q25=0.0, post=post, quarters=qs_thin)[0] == "weakening"


def test_status_weakening_triggers():
    q_ok = [{"q": "2026Q3", "days": 30, "mean": 0.5, "hi": 1.0}]
    # point below the validated p25
    assert DR.status_from(has_codes=True, ref_days=500, ref_q25=0.8, post=P_OK, quarters=q_ok)[0] == "weakening"
    # pooled CI entirely below 0
    assert DR.status_from(has_codes=True, ref_days=500, ref_q25=-5, post={"days": 40, "mean": -1, "hi": -0.1},
                          quarters=q_ok)[0] == "weakening"
    # latest eligible quarter CI below 0
    q_bad = q_ok + [{"q": "2026Q4", "days": 12, "mean": -1, "hi": -0.1}]
    assert DR.status_from(has_codes=True, ref_days=500, ref_q25=-5, post=P_OK, quarters=q_bad)[0] == "weakening"


def test_status_healthy():
    q = [{"q": "2026Q3", "days": 30, "mean": 0.5, "hi": 1.0}]
    assert DR.status_from(has_codes=True, ref_days=500, ref_q25=0.0, post=P_OK, quarters=q)[0] == "healthy"


def test_quarter_helpers():
    assert DR.quarter("2026-07-28") == "2026Q3" and DR.quarter("2026-12-31") == "2026Q4"
    assert DR.next_quarter("2026Q4") == "2027Q1" and DR.next_quarter("2026Q2") == "2026Q3"


def test_spec_seal_fails_closed(tmp_path, monkeypatch):
    spec = tmp_path / "spec.json"; seal = tmp_path / "seal.txt"
    spec.write_text('{"min_days": 10}')
    seal.write_text(hashlib.sha256(spec.read_bytes()).hexdigest()[:16])
    monkeypatch.setattr(DR, "SPEC", str(spec)); monkeypatch.setattr(DR, "SEAL", str(seal))
    assert DR.load_spec()[0]["min_days"] == 10
    spec.write_text('{"min_days": 5}')
    with pytest.raises(RuntimeError):
        DR.load_spec()


def test_real_spec_matches_seal():
    DR.load_spec()
