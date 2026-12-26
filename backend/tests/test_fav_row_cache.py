"""⭐ row: the combinations are computed once per lake build, also when several charts ask at the same time, and survive a restart."""
import threading
import time
from types import SimpleNamespace

import numpy as np

from analytics import engine, fav_row as F


def test_one_computation_saved_per_build(tmp_path, monkeypatch):
    src = tmp_path / "outcomes"
    src.write_text("x")
    calls = []

    def slow(st, terms):
        calls.append(terms[0]["atom"])
        time.sleep(.02)
        return np.arange(len(calls) * 3)

    st = SimpleNamespace(built="b1")
    favs = [{"row": True, "kind": "combo", "terms": [{"atom": a}]} for a in "xyz"]
    monkeypatch.setattr(F.paths, "OUTCOMES", str(src))
    monkeypatch.setattr(F, "FILE", str(tmp_path / "fav.npz"))
    monkeypatch.setattr(F, "favourites", lambda: favs)
    monkeypatch.setattr(engine, "rows_for", slow)
    monkeypatch.setattr(engine.Store, "get", classmethod(lambda c: st))

    def restart():
        monkeypatch.setattr(F, "_RC", {})
        monkeypatch.setattr(F, "_DISK", {"sig": None, "rows": {}, "dirty": False})

    restart()
    T = [threading.Thread(target=F.warm) for _ in range(4)]
    [t.start() for t in T], [t.join() for t in T]
    assert calls == list("xyz")
    want = [F._rows(st, f).tolist() for f in favs]
    restart()
    F.warm()
    assert calls == list("xyz") and [F._rows(st, f).tolist() for f in favs] == want          # read from disk
    st.built = "b2"
    F.warm()
    assert calls == list("xyzxyz")                                                           # a new lake build: computed again
    (tmp_path / "fav.npz").write_bytes(b"broken")
    restart()
    F.warm()
    assert len(calls) == 9
