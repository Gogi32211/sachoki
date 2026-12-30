"""refresh_ob_days keeps ONE whole-market frame: the canonical one, rebuilt; every other (now stale) window is dropped."""
import json

import pandas as pd

import edge_replay as E


def test_refresh_keeps_only_the_canonical_frame(tmp_path, monkeypatch):
    (tmp_path / "backend").mkdir()
    (tmp_path / "data").mkdir()
    monkeypatch.setattr(E, "__file__", str(tmp_path / "backend" / "edge_replay.py"))
    pulls = []

    def pull(months, dv, ticker=None):
        pulls.append((months, dv))
        close = [10, 9, 9.2, 9.5, 9.9, 9.4, 9.1, 9.0]             # red bar 1, +4 % three bars later = order block
        return pd.DataFrame({"ticker": "AAA", "date": pd.bdate_range("2026-12-01", periods=8),
                             "open": [10, 10, 9, 9.2, 9.5, 9.9, 9.4, 9.1], "close": close,
                             "low": [c - 0.3 for c in close]}), "2026-12-10"

    monkeypatch.setattr(E, "_pull", pull)
    monkeypatch.setattr(E, "_prep", lambda d: d)
    monkeypatch.setattr(E, "_CACHE", type(E._CACHE)({(72, 3_000_000): ("old", ""), (60, 5_000_000): ("old", ""),
                                                      E._CANON_KEY: ("old", "")}))
    n = E.refresh_ob_days()
    assert list(E._CACHE) == [E._CANON_KEY]
    assert E._CACHE[E._CANON_KEY][1] == "2026-12-10"
    assert pulls == [(72, 3_000_000), E._CANON_KEY]
    saved = json.loads((tmp_path / "data" / "ob_days.json").read_text())
    assert n == sum(len(v) for v in saved.values()) > 0
