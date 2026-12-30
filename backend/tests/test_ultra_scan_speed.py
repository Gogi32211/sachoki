"""Speed changes of the Ultra scan (2026-12-30) must not change a number: TURN% / TURN%+ for all rows in one call equals one
call per row, the direct JSON equals FastAPI's encoder, and frame-derived maps are rebuilt exactly when the frame is."""
import datetime as dt
import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def test_turn_in_one_call_equals_row_by_row(monkeypatch):
    import vol15_latest as V
    rng = np.random.default_rng(1); vm, loc, imap, rows = {}, {}, {}, []
    pick = lambda x: None if rng.random() < 0.15 else x
    for i in range(300):
        t = f"T{i}"; c = float(rng.uniform(2, 90)); o = c * float(rng.uniform(.95, 1.05))
        raw = tuple(pick(float(rng.uniform(.3, 7))) for _ in range(5))
        vm[t] = {"date": "2026-12-29", "o": 1.0, "c": 1.0, "m": 1.0, "crel": None, "raw": raw}
        bar = {"o": o, "h": max(o, c) * 1.02, "l": min(o, c) * .98, "c": c, "pc": pick(c * .99), "atr": pick(c * .03),
               "rsi": pick(float(rng.uniform(10, 90))), "rsi2": pick("OS"), "cci": pick(float(rng.uniform(-300, 300)))}
        loc[t] = ("2026-12-29", int(rng.integers(-1, 20)), bar)
        if rng.random() < .8:
            imap[(t, "2026-12-29")] = {"rsi_last_1h": pick(40.0), "rsi_last_4h": 55.0, "rsi_min_1h": pick(25.0), "rev_1h": 1,
                                       "rev_4h": pick(0), "green_last_1h": 1}
        rows.append({"ticker": t, "scan_date": "2026-12-29"})
    monkeypatch.setattr(V, "latest_vol15_map", lambda: vm)
    monkeypatch.setattr(V, "latest_location_map", lambda: loc)
    monkeypatch.setattr(V, "latest_intraday_map", lambda: imap)
    together = V.attach([dict(r) for r in rows])
    alone = [V.attach([dict(r)])[0] for r in rows]
    assert together == alone
    assert sum("turn_plus" in r for r in together) > 50


def test_direct_json_equals_fastapi_encoder():
    from fastapi.encoders import jsonable_encoder
    from studio_api import _json_response, _sanitize_for_json
    x = {"results": [{"a": float("nan"), "b": 1.5, "c": None, "d": dt.date(2026, 12, 29), "e": "🟢REV ქართ", "f": (1, 2), "g": True,
                      "h": np.float64(2.5), "i": {"k": [float("inf"), 3]}}]}
    r = _json_response(x)
    assert json.loads(r.body) == json.loads(json.dumps(jsonable_encoder(_sanitize_for_json(x))))
    assert r.headers["content-type"].startswith("application/json")


def test_edge_map_follows_the_frame(monkeypatch):
    import edge_replay as E
    calls = []

    def frame(*_):
        calls.append(1)
        return {}, "2026-12-29"
    monkeypatch.setattr(E, "_frame", frame)
    monkeypatch.setattr(E, "_FRAME_SEQ", [7])
    monkeypatch.setattr(E, "_EDGE_MAP_CACHE", [7, {"AAA": [("G3", 0)]}])
    assert E.latest_edges_map(build=True) == {"AAA": [("G3", 0)]} and not calls
    E._FRAME_SEQ[0] = 8
    assert E.latest_edges_map(build=True) == {} and calls


def test_key_mark_prefilter_equals_the_regex():
    import ast
    import re
    src = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "main.py")).read()
    fn = next(n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == "_has_key_mark")
    pat = re.search(r'_KEY_MARK = _re_guard\.compile\(rb"(.+)"\)', src).group(1)
    ns = {"_KEY_MARK": re.compile(pat.encode())}
    exec(ast.unparse(fn), ns)
    for s in (b"u?apiKey=abc", b"API-KEY=1", b"api_token=2", b"x ToKeN=", b"Api_Key=", b"monkey=1", b"apikey:1", b"", b"api key=",
              b'{"a":"b=c"}', b"token", b"=token"):
        assert ns["_has_key_mark"](s) == bool(ns["_KEY_MARK"].search(s)), s
    assert ns["_has_key_mark"](b"https://x/y?apiKey=abc") and not ns["_has_key_mark"](b'{"ticker":"KEY"}')
