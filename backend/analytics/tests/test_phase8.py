"""L8 motion lab acceptance: known properties reproduced, causal states, survival sane."""
import numpy as np, pytest


def test_short_term_reversal_reproduced():
    from analytics.n82_persist import read
    R = {(r["L"], r["H"], r["fam"]): r for r in read()["rows"]}
    r = R[(5, "h5", "all")]
    assert r["ic"] < 0 and r["replicated"], r                 # the known reversal factor (ret5 −) — FACTORS N0.5


def test_anatomy_matched_and_within_atr():
    from analytics.n81_anatomy import read
    A = read()["events"]
    for ev in ("UP", "DOWN"):
        E = A[ev]
        assert E["auc_within_atr"] is not None and E["auc_within_atr"] < E["auc_2013_22"]   # volatility level explains most of the AUC
        assert any("J2" in r["label"] for r in E["replicated"])                               # pump state concentrates big moves


def test_life_survival_monotone():
    from analytics.n83_life import read
    L = read()
    for era, S in L["survival"]["all"].items():
        s = np.array(S); assert (np.diff(s) <= 1e-9).all() and 0 <= s[-1] <= s[0] <= 1, era
    assert 15 <= L["shape"]["median_life"] <= 40


def test_regime_today_causal():
    from analytics.n84_regime import read
    R = read(); assert 0 < R["current"]["breadth"] < 1 and R["current"]["state"]
    P = np.array(R["transition"]); rs = P.sum(1); assert np.allclose(rs[rs > 0], 1, atol=1e-2)
