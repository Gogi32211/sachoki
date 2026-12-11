"""〽️ EW must be causal: the record of bar t may not change when later bars are added (feedback-no-hindsight-display)."""
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import elliott as E  # noqa: E402


def _walk(n=1500, seed=7):
    rng = np.random.default_rng(seed)
    c = 50 * np.exp(np.cumsum(rng.normal(0.0003, 0.02, n)))
    h = c * (1 + np.abs(rng.normal(0, 0.01, n))); l = c * (1 - np.abs(rng.normal(0, 0.01, n)))
    return h, l, c


def test_records_do_not_change_when_future_bars_arrive():
    h, l, c = _walk()
    full, _, _ = E.run(h, l, c, T={})
    for cut in (200, 451, 777, 1234, 1499):
        part, _, _ = E.run(h[:cut], l[:cut], c[:cut], T={})
        assert part == full[:cut], f"bar records changed after cut {cut}"


def test_pivots_are_known_only_on_their_confirm_bar():
    h, l, c = _walk(seed=11)
    piv, *_ = E.zigzag(h, l, c)
    assert all(ci > pi for pi, ci, _, _ in piv)
    for k, (pi, ci, _, _) in enumerate(piv[:40]):
        early, *_ = E.zigzag(h[:ci], l[:ci], c[:ci])          # bars up to ci - 1: pivot k does not exist yet
        assert early == piv[:k]


def test_rules_hold_in_every_count():
    h, l, c = _walk(seed=3)
    piv, dirn, ei, ep, npv = E.zigzag(h, l, c)
    for t in range(100, len(c)):
        st = E.state_at(piv, int(npv[t]), int(dirn[t]), int(ei[t]), float(ep[t]))
        if st is None:
            continue
        x = [st["s"] * p[1] for p in st["pts"]]
        assert all(v >= x[0] for v in x[2::2]), "the anchor is not the extreme of the count"
        assert E._valid(x, st["n"])


def test_v2_and_auto_are_causal():
    import elliott_v2 as V
    h, l, c = _walk(n=1300, seed=5)
    full, _, _ = V.run_v2(h, l, c, k=2.0, T={})
    auto = V.run_auto(h, l, c)
    for cut in (300, 640, 999, 1299):
        part, _, _ = V.run_v2(h[:cut], l[:cut], c[:cut], k=2.0, T={})
        assert part == full[:cut], f"v2 records changed after cut {cut}"
        assert V.run_auto(h[:cut], l[:cut], c[:cut]) == auto[:cut], f"auto records changed after cut {cut}"


def test_v2_counts_obey_their_rules():
    import elliott_v2 as V
    h, l, c = _walk(seed=9)
    recs, piv, _ = V.run_v2(h, l, c, k=2.0, T={})
    seen = 0
    for r in recs:
        if not r or "w" not in r:
            continue
        seen += 1
        assert r["m"] in ("imp", "corr")
        if r["m"] == "corr":
            assert r["w"] in ("A", "B", "C")
        if r.get("dg"):
            assert r["m"] == "imp" and r["w"] not in ("1", "2", "3")      # a diagonal impulse keeps ◇ through its A-B-C
    assert seen > 500
