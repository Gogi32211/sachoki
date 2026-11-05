"""Phase 6 acceptance — why engine (N4.4 / N5.4), monitors + report (L6 / N7.3), agents' CLI and skills."""
import os, json, glob
import numpy as np, pytest
from analytics import paths

SK = os.path.join(paths.ROOT, ".claude", "skills")
NEW = ("analytics-routine", "data-heal", "discovery-batch", "candidate-audit", "forecaster-tournament", "why-explainer", "date-diff", "brain-proposal")


def test_skills_exist_and_point_to_the_cli():
    for s in NEW:
        t = open(os.path.join(SK, s, "SKILL.md")).read()
        assert t.startswith("---\nname: " + s), s
        assert "analytics.cli" in t or "analytics.n44_why" in t, s


def test_cli_selftest():
    from analytics.cli import selftest
    assert selftest()


def test_why_explanations_use_replicated_contexts_only():
    from analytics.n44_why import read
    idx = read()["signals"]; assert len(idx) >= 20
    for s in idx:
        c = read(s["signal"])["card"]
        if c.get("model"):
            rep = {json.dumps(h["ctx"]) for h in c["helpers"] + c["hurters"]}
            assert {json.dumps(x) for x in c["model"]["contexts"]} <= rep, s["signal"]


def test_explain_one_fire():
    from analytics.n44_why import explain
    from analytics.engine import Store
    from analytics.bar_atoms import sym_of_tid
    st = Store.get(); r = int(st.atom_rows("EDGE:🧊Coil-Floor")[5000])
    e = explain("EDGE:🧊Coil-Floor", sym_of_tid(st.tid[r]), str(st.days[st.day[r]]))
    assert e.get("fired_here") is True and "expected_idio" in e, e
    assert abs(e["base"] + sum(c["pp"] for c in e["contributions"]) - e["expected_idio"]) < 0.1


def test_monitors_sane():
    from analytics import monitors
    d = monitors.drift()
    assert len(d) < 0.05 * 1886, len(d)                       # calibrated CUSUM: a handful, not hundreds
    fw = {f["name"]: f for f in monitors.forward_guard()}
    assert "S2D_RALLY_FWD_V1" in fw and fw["S2D_RALLY_FWD_V1"]["seal"] == "17cf51bc85e02eea"
    R = monitors.report(log=lambda *a: None)
    assert os.path.exists(os.path.join(monitors.REPD, f"daily_{R['date']}.md")) and "alerts" in R


def test_audit_runs():
    from analytics.cli import audit
    b = os.path.join(paths.LAKE, "discovery", "20261105_rw")
    if not os.path.isdir(b):
        pytest.skip("batch missing")
    out = json.loads(audit("20261105_rw", "a|EDGE:G3→G3"))
    assert out["verdict"] in ("PASS", "KILL") and "without_top20_tickers" in out["checks"]
