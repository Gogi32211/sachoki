"""REGIME_SPLIT_V1 segments (no outcomes): non-analog 2004-21 regime days split into STRESS / BROAD."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "regime_analog_v1"))
import pandas as pd
from analogs import analogs, episodes


def segments(R, today="2026-10-28"):
    S, Z, dist, A, cut = analogs(R, today)
    H = S[S.index <= "2021-12-31"]; rest = H.drop(A)
    v70 = H.spy_vol.quantile(0.7)
    stress = rest[(rest.spy_dist < 0) | (rest.spy_vol > v70)].index
    broad = rest.drop(stress).index
    return H.index, {"STRESS": stress, "BROAD": broad}
