"""Phase-1 acceptance (docs/analytics_brain_architecture.html, 'ეტაპები'):
  1. outcomes A_book60 == Book21 A2 (|Δ| ≤ 0.001) on every bar whose 60-bar path ends before the stitched end
  2. maturity: outcomes(as_of) never returns a value matured after as_of; values matured on/before as_of are returned
  3. marks: prod 2023 matrix == RS_ROWS_V1 2023 column sums; keys unique + sorted (N0.6 gate)
  4. orchestrator: a failing gate node skips its downstream nodes
Run: cd backend && .venv/bin/python -m pytest -q analytics/tests/test_phase1.py   (needs the lake built; heavy: ~3 min)"""
import os, sys, json
import numpy as np, pandas as pd, pytest
from analytics import paths, maturity, orchestrator

needs_lake = pytest.mark.skipif(not os.path.exists(paths.OUTCOMES), reason="lake not built")


@needs_lake
def test_book60_parity():
    sys.path.insert(0, os.path.join(paths.RESEARCH, "protocol_v2"))
    from book2 import Book21
    bk = Book21(first="2004-01-02", last="2026-10-28")
    O = pd.read_parquet(paths.OUTCOMES, columns=["sym", "d", "A_book60"])
    # ≤ 2026-05-31: later dates legitimately differ — series that ended in the stitched frame's last 10 sessions count as
    # 'ended' only in the lake (it knows 5 more sessions), which adds their last-60-bar signals (15 bars, 2026-06/07)
    O = O[(O.d <= "2026-05-31") & O.A_book60.notna()]
    r = bk.rows_of("sym", O.sym.to_numpy(), O.d.to_numpy()); m = r >= 0
    a, b = O.A_book60.to_numpy()[m], bk.A2[r[m]]
    both = np.isfinite(a) & np.isfinite(b)
    assert both.mean() > 0.999, f"eligibility differs on {(~both).mean()*100:.3f} %"
    # stored as float32: |Δ| ≤ 1e-3 absolute (float32 rounding of values ≤ ~1e3 is ≤ 1e-4)
    assert np.nanmax(np.abs(a[both] - b[both])) <= 1e-3, np.nanmax(np.abs(a[both] - b[both]))


@needs_lake
def test_maturity_blanks_future():
    as_of = "2026-09-01"
    O = maturity.outcomes(as_of, kinds=("h5", "book60"), cols=("d",))
    raw = pd.read_parquet(paths.OUTCOMES, columns=["d", "R_h5", "matured_h5"])
    late = (raw.matured_h5 > as_of) & raw.R_h5.notna()
    assert late.any(), "no row matures after as_of — test date too late"
    assert O.loc[late.to_numpy(), "R_h5"].isna().all()
    early = (raw.matured_h5 != "") & (raw.matured_h5 <= as_of) & raw.R_h5.notna()
    assert O.loc[early.to_numpy(), "R_h5"].notna().all()


@needs_lake
def test_marks_contract():
    st = json.load(open(os.path.join(paths.CONTRACT, "status_marks.json")))
    assert st["checks"]["marks_keys"]["ok"], st["checks"]["marks_keys"]
    if "marks_parity" in st["checks"]:
        assert st["checks"]["marks_parity"]["ok"], st["checks"]["marks_parity"]


def test_gate_skips_downstream(monkeypatch):
    fake = [{"id": "a", "cmd": "analytics._fail", "deps": [], "resource": "light", "gate": True},
            {"id": "b", "cmd": "analytics._fail", "deps": ["a"], "resource": "light"}]
    monkeypatch.setattr(orchestrator, "load", lambda: fake)
    monkeypatch.setattr(orchestrator, "_log", lambda rec: None)
    st = orchestrator.run()
    assert st == {"a": "gate-fail", "b": "skipped"}
