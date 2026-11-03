"""📙 SHADOW book — the observation journal follows every selected candidate with STRICT's entry and exit, no slot limit.

THE CONTRACT. A pullback order fills on the first bar within 5 bars after the fire that undercuts the fire-bar low and
closes green (at that close); a reclaim closing at/below the structural stop is no trade; an order with no trigger in 5
bars expires. An open position exits stop-first at entry × 0.85 (a gap fills at the open), on the ATR trail from the peak,
or after 60 bars. One live order / position per ticker; a fire event is acted on once, also on a re-run. Gate-vetoed
fires enter as the "vetoed" control. Hermetic: a DuckDB file with the 1D store's columns in a temp dir, no network.
"""
from __future__ import annotations

import datetime as dt
import os
import sys

import duckdb
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from brain import shadow as S   # noqa: E402

D0 = dt.date(2026, 1, 5)


def _d(i):  # i-th business day after D0
    d, k = D0, 0
    while k < i:
        d += dt.timedelta(days=1)
        if d.weekday() < 5:
            k += 1
    return d.isoformat()


@pytest.fixture()
def env(tmp_path, monkeypatch):
    db = str(tmp_path / "1d.duckdb")
    con = duckdb.connect(db)
    con.execute("CREATE TABLE bars (ticker VARCHAR, date DATE, universe VARCHAR, open DOUBLE, high DOUBLE, low DOUBLE, "
                "close DOUBLE, atr_14 DOUBLE)")
    con.close()
    for k in ("P_PENDING", "P_OPEN", "P_CLOSED", "P_EXPIRED", "P_META"):
        monkeypatch.setattr(S, k, str(tmp_path / "shadow" / os.path.basename(getattr(S, k))))
    monkeypatch.setattr(S, "SDIR", str(tmp_path / "shadow"))
    monkeypatch.setattr(S, "REPORT", str(tmp_path / "shadow.json"))
    import studio.db
    from brain import runlog
    monkeypatch.setattr(runlog, "PATH", str(tmp_path / "runs.jsonl"))
    monkeypatch.setattr(studio.db, "tf_db_path", lambda tf: db)

    def add(tk, rows, universes=("sp500",)):
        c = duckdb.connect(db)
        for u in universes:
            c.executemany("INSERT INTO bars VALUES (?,?,?,?,?,?,?,?)", [(tk, _d(i), u, o, h, l, cl, 0.2) for i, (o, h, l, cl) in rows])
        c.close()
    return add


def _res(dec=(), gate=(), held=()):
    decs = [{"ticker": t, "edge": "E1", "edge_title": "Edge one", "tier": "core", "sector": "Tech", "entry": 10.0,
             "struct_stop": ss, "pullback": {"below": below, "fire_date": _d(0)}} for t, below, ss in dec]
    trace = [{"ticker": t, "stage": "not_allocated"} for t, *_ in dec]
    trace += [{"ticker": t, "stage": "gate", "edge": "E2", "reason": "gate: G9", "fire_bar": [below, _d(0)]} for t, below in gate]
    return {"as_of": _d(0), "decisions_all": decs, "trace": trace,
            "decisions_held": [{"ticker": t, "edge": "E3", "tier": "core", "struct_stop": ss,
                                "pullback": {"below": below, "fire_date": _d(0)}} for t, below, ss in held]}


def test_fill_expire_invalidate_and_vetoed_control(env):
    env("AAA", [(1, (10.1, 10.3, 9.8, 10.2))])                 # dips under 10 and closes green → fills at 10.2
    env("BBB", [(i, (11, 11.5, 10.6, 11.2)) for i in range(1, 6)])   # never undercuts 10.5 in 5 bars → expires
    env("CCC", [(1, (9.0, 9.3, 8.8, 9.2))])                    # reclaim close 9.2 ≤ structural stop 9.5 → no trade
    env("VVV", [(1, (5.0, 5.2, 4.8, 5.1))])                    # gate-vetoed fire → control fills too
    env("HHH", [(1, (20.0, 20.5, 19.5, 20.4))])                # already open in STRICT → still observed, stage "held"
    S.observe(_res([("AAA", 10.0, 9.0), ("BBB", 10.5, 9.0), ("CCC", 9.9, 9.5)], [("VVV", 4.9)], [("HHH", 19.8, 18.0)]), [], apply=True)
    S.observe(None, None, apply=True)                         # next day: resolve the orders
    pos = {p["ticker"]: p for p in S._jload(S.P_OPEN, [])}
    exp = {e["ticker"]: e["why"] for e in S._lines(S.P_EXPIRED)}
    assert set(pos) == {"AAA", "VVV", "HHH"}
    assert pos["HHH"]["stage"] == "held" and pos["HHH"]["cls"] == "passed" and pos["HHH"]["rank"] is None
    assert pos["AAA"]["entry"] == 10.2 and pos["AAA"]["stop"] == round(10.2 * 0.85, 4) and pos["AAA"]["cls"] == "passed"
    assert pos["VVV"]["cls"] == "vetoed" and pos["VVV"]["edge"] == "E2"
    assert "no dip-and-reclaim" in exp["BBB"] and "invalidated" in exp["CCC"]


def test_exits_and_one_event_once(env):
    env("AAA", [(1, (10.1, 10.3, 9.8, 10.2)), (2, (10.5, 13.0, 10.4, 12.8)), (3, (12.0, 12.1, 9.5, 9.7))],
        universes=("sp500", "nasdaq"))                         # stored twice (multi-universe) — one bar per date
    env("GAP", [(1, (9.9, 10.3, 9.8, 10.0)), (2, (8.0, 8.2, 7.5, 7.9))])   # gaps through the 15 % stop → fills at the open
    env("SPY", [(1, (100, 101, 99, 100.0)), (2, (100, 103, 100, 102.0)), (3, (102, 102, 100, 101.0))], universes=("index",))
    r = _res([("AAA", 10.0, 9.0), ("GAP", 10.0, 9.0)])
    S.observe(r, [], apply=True)
    S.observe(r, [], apply=True)                               # re-run with the same candidates: no second order
    S.observe(None, None, apply=True)
    cl = {c["ticker"]: c for c in S._lines(S.P_CLOSED)}
    assert set(cl) == {"AAA", "GAP"} and S._jload(S.P_OPEN, []) == [] and S._jload(S.P_PENDING, []) == []
    a = cl["AAA"]                                              # ATR 0.2/10.2 × 12 = 23.5 % trail from the 13.0 peak
    assert a["reason"].startswith("trail-24") and a["exit"] == round(13.0 * (1 - a["trail"]), 4) and a["bars_held"] == 2
    g = cl["GAP"]
    assert g["reason"] == "hard stop (gap)" and g["exit"] == 8.0 and g["ret_pct"] == -20.0 and g["pnl"] == -200.0
    assert g["spy_ret_pct"] == 2.0 and g["excess_pct"] == -22.0               # SPY +2 % over the same days (d1 → d2)
    S.observe(r, [], apply=True)                               # the same fire after it closed is not traded again
    assert S._jload(S.P_PENDING, []) == []
    s = S.summary()
    assert s["by_class"]["passed"]["n"] == 2 and s["by_stage"]["not allocated (no slot)"]["n"] == 2
    assert s["by_class"]["passed"]["day_mean_vs_spy"] is not None


# ── 🔁 loop-closer rules (R1 gates · R2 rank · R3 setup) — fire only on enough DAYS with a CI that excludes the bar ──
def _rows(cls, stage, days, ret, edge="E1", gate=None, per_day=2):
    out = []
    for i in range(days):
        for k in range(per_day):
            out.append({"cls": cls, "stage": stage, "edge": edge, "edge_title": edge, "gate": gate,
                        "fire_date": _d(i), "ret_pct": ret + (0.3 if k else -0.3)})
    return out


def test_monitor_rules_fire_and_stay_quiet():
    p = _rows("passed", "not_allocated", 45, -0.5) + _rows("passed", "allocated", 45, -0.6, per_day=1)
    v = _rows("vetoed", "gate", 45, +1.5, edge="E2", gate="gate: G9 — reason")
    m = S.monitor(p + v)
    assert m["gates_all"]["fires"] and m["gates_each"]["G9"]["fires"]          # vetoed beat passed by ~2 pp on 45 days
    assert m["rank"]["fires"]                                                   # allocated no better than no-slot
    assert m["setups"]["E1"]["fires"] and m["setups"]["E1"]["n"] == 135        # passed setup reliably negative
    few = S.monitor(_rows("passed", "not_allocated", 10, -0.5) + _rows("vetoed", "gate", 10, 1.5, edge="E2", gate="gate: G9"))
    assert not few["gates_all"]["fires"] and not few["setups"]["E1"]["fires"]   # 10 days: never a proposal
    good = S.monitor(_rows("passed", "allocated", 45, 2.0, per_day=1) + _rows("passed", "not_allocated", 45, 0.5))
    assert not good["rank"]["fires"] and not good["setups"]["E1"]["fires"]      # allocated better, setup positive → quiet


def test_loopclose_turns_fired_rules_into_proposals(monkeypatch):
    from brain import loopclose as L
    fired = {"fires": True, "days": 45, "mean": -2.0, "lo": -2.4, "hi": -1.6}
    quiet = {"fires": False, "days": 5, "mean": 0.1, "lo": -1.0, "hi": 1.2}
    mon = {"rules": {}, "gates_all": fired, "gates_each": {"G9": fired, "G3": quiet}, "rank": quiet,
           "setups": {"E1": {**fired, "n": 90, "title": "Edge one"}, "E5": {**fired, "n": 90, "title": "Already halved"}}}
    monkeypatch.setattr(S, "monitor", lambda closed=None: mon)
    monkeypatch.setattr(L, "overrides", lambda: {"E5": {"mult": 0.5}})
    monkeypatch.setattr(L, "_j", lambda p, d: d)                               # no queue / drift / audit files
    ids = {c["id"]: c for c in L._candidates()}
    assert set(ids) == {"shadow_gates_all", "shadow_gate_G9", "shadow_half_E1"}
    assert ids["shadow_half_E1"]["kind"] == "size_setup" and ids["shadow_half_E1"]["mult"] == 0.5
    assert ids["shadow_gate_G9"]["kind"] == "review" and ids["shadow_gate_G9"]["mult"] is None


def test_ls_flag_report_only(tmp_path, monkeypatch):
    """🧩 LS ≤ 10 is stamped from the LS history by (ticker, fire_date) and only SPLITS the report — nothing is vetoed."""
    import pandas as pd
    hist = tmp_path / "ls.parquet"
    pd.DataFrame({"ticker": ["AAA", "BBB"], "date": ["2026-01-05", "2026-01-05"], "ls": [0.1, 0.9], "ls_pct": [4, 80],
                  "lsg_pct": [9, 70], "ins": [False, False]}).to_parquet(hist, index=False)
    monkeypatch.setattr(S, "LS_HIST", str(hist))
    rows = [{"ticker": "AAA", "fire_date": "2026-01-05"}, {"ticker": "BBB", "fire_date": "2026-01-05"},
            {"ticker": "CCC", "fire_date": "2026-01-05"}]
    assert S._stamp_ls(rows, "2026-01-06") == 2
    assert rows[0]["ls_pct"] == 4 and rows[0]["lsg_pct"] == 9 and rows[1]["ls_pct"] == 80 and "ls_pct" not in rows[2]
    closed = [{**rows[0], "cls": "passed", "ret_pct": -5.0}, {**rows[1], "cls": "passed", "ret_pct": 3.0},
              {"ticker": "BBB", "fire_date": "2026-01-05", "cls": "vetoed", "ret_pct": 1.0}]   # unstamped → looked up late
    r = S._ls_report(closed, [], [rows[2]])
    assert r["passed"]["LS<=10"]["n"] == 1 and r["passed"]["LS>10"]["n"] == 1
    assert r["vetoed"]["LS>10"]["n"] == 1 and r["unstamped"] == 1
    assert r["passed_paired_le_minus_gt"]["mean"] == -8.0
    monkeypatch.setattr(S, "LS_HIST", str(tmp_path / "missing.parquet"))
    assert S._ls_lookup(rows) == {}
