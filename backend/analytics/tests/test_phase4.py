"""Phase 4 acceptance — the forecaster tournament (N5.2)."""
import os, json
import numpy as np, pandas as pd, pytest
from analytics import paths

T_P = os.path.join(paths.LAKE, "tournament.parquet"); L_P = os.path.join(paths.LAKE, "leaderboard.json")
pytestmark = pytest.mark.skipif(not os.path.exists(T_P), reason="tournament not built")


def _load():
    return pd.read_parquet(T_P), json.load(open(L_P))


def test_prequential_no_lookahead():
    """re-running the walk-forward with the data truncated at a snapshot S must give the same forecasts at S: a forecaster that
    used anything settled after S would change. Checked structurally: the first snapshot of F3-F5 must come after the first
    pair could settle (snapshot + 126 + 61 bars ≈ 9 month-ends), and every forecast exists before its own y matures."""
    T, _ = _load()
    snaps = np.sort(T.as_of.unique())
    for f in ("F3_regime", "F4_factor", "F5_context"):
        first = T[(T.F == f) & T.mu.notna()].as_of.min()
        assert np.searchsorted(snaps, first) >= 8, (f, first)
    first_p = T[T.p.notna()].as_of.min()
    assert np.searchsorted(snaps, first_p) >= 8, first_p


def test_truncation_invariance():
    """the strongest no-lookahead check: rebuild on beliefs truncated at an early snapshot and compare forecasts there."""
    import importlib, tempfile, shutil
    from analytics import n52_tournament as n52
    T, _ = _load()
    snaps = np.sort(T.as_of.unique()); cut = snaps[60]
    B = pd.read_parquet(os.path.join(paths.LAKE, "beliefs.parquet"))
    tmp = tempfile.mkdtemp()
    try:
        lake = paths.LAKE
        for fn in ("factors.parquet",):
            os.symlink(os.path.join(lake, fn), os.path.join(tmp, fn))
        os.symlink(os.path.join(lake, "atoms"), os.path.join(tmp, "atoms"))
        B[B.as_of <= cut].to_parquet(os.path.join(tmp, "beliefs.parquet"), index=False)
        paths.LAKE = tmp; importlib.reload(n52)
        n52.build(log=lambda *a: None)
        T2 = pd.read_parquet(os.path.join(tmp, "tournament.parquet"))
    finally:
        paths.LAKE = lake; importlib.reload(n52); shutil.rmtree(tmp)
    a = T[T.as_of == cut].set_index(["signal", "F"]).sort_index(); b = T2[T2.as_of == cut].set_index(["signal", "F"]).sort_index()
    for c in ("mu", "sd", "p"):
        x, z = a[c].to_numpy(), b.loc[a.index, c].to_numpy()
        assert np.allclose(x, z, atol=1e-6, equal_nan=True), c


def test_ensemble_vs_best_single():
    """the ensemble must not be worse than the best single forecaster on the test period by more than noise."""
    _, L = _load(); t = L["periods"]["2017-26"]
    best = max(v["logscore"] for f, v in t.items() if f != "F6_ensemble")
    assert t["F6_ensemble"]["logscore"] >= best - 0.01, (t["F6_ensemble"]["logscore"], best)


def test_calibration_target():
    """the production probability (champion, prequentially recalibrated) reaches ECE ≤ 0.03 on 2017-26."""
    _, L = _load(); t = L["periods"]["2017-26"][L["champion"]]
    assert t["ece_cal"] <= 0.03, t
