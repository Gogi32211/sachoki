"""Phase-2 acceptance (combination engine):
  1. known sealed / profiled numbers are reproduced exactly: Coil-Floor and Washout 2004-21 Book60 day-mean (DYNAMIC_PROFILE_V1)
  2. the atom store == the mark store (independent path through marks.load)
  3. lag and sequence terms == a brute-force pandas shift on the same chains
  4. a 4-term combination with components evaluates in < 30 s (cached store)"""
import os, time
import numpy as np, pandas as pd, pytest
from analytics import paths, engine, marks

pytestmark = pytest.mark.skipif(not os.path.exists(os.path.join(paths.LAKE, "atoms", "atoms.json")), reason="atoms not built")
EXP = {"from": "2004-01-01", "to": "2021-09-30", "as_of": "2026-11-05", "who": "test"}


def test_known_numbers():
    for atom, dm, lo, hi, days in (("EDGE:🧊Coil-Floor", 0.704, 0.468, 0.939, 4148), ("EDGE:Washout", -0.208, -0.45, 0.034, 4301)):
        b = engine.evaluate({**EXP, "terms": [{"atom": atom}]}, ledger=False)["kinds"]["book60"]
        assert (b["day_mean"], b["ci"][0], b["ci"][1], b["days"]) == (dm, lo, hi, days), (atom, b)


def _flag(name):
    st = engine.Store.get(); f = np.zeros(st.N, bool)
    for era, y in [("hist", y) for y in range(2004, 2022)] + [("prod", y) for y in range(2021, 2027)]:
        try:
            X, rows, names = marks.load(y, era)
        except FileNotFoundError:
            continue
        j = names.index(name); col = X[:, j].tocoo().row; r = rows[col]; f[r[r >= 0]] = True
    return f


def test_atoms_equal_marks():
    st = engine.Store.get()
    for nm in ("sig_wk_up", "sig_t1"):
        assert np.array_equal(np.flatnonzero(_flag(nm)), st.atom_rows(nm)), nm


def test_lag_and_sequence_bruteforce():
    st = engine.Store.get(); tid = pd.Series(np.asarray(st.tid))
    a, b = _flag("sig_wk_up"), _flag("sig_wk_dn")
    sa = pd.Series(a)
    lag2 = sa.groupby(tid).shift(2).fillna(False).to_numpy(bool)
    assert np.array_equal(np.flatnonzero(lag2), engine._term_rows(st, {"atom": "sig_wk_up", "lag": 2}))
    prev = np.zeros(st.N, bool)
    for k in (1, 2):
        prev |= sa.groupby(tid).shift(k).fillna(False).to_numpy(bool)
    seq = np.flatnonzero(b & prev)
    assert np.array_equal(seq, engine._term_rows(st, {"seq": ["sig_wk_up", "sig_wk_dn"], "within": 2}))


def test_speed():
    engine.evaluate({**EXP, "terms": [{"atom": "sig_t1"}]}, ledger=False)          # warm the store
    t = time.time()
    engine.evaluate({"as_of": "2026-11-05", "who": "test", "terms": [{"atom": "sig_t1"}, {"atom": "C:rs", "in": [1]},
                     {"atom": "P:ret20", "in": [0, 1]}, {"seq": ["sig_wk_up", "sig_wk_dn"], "within": 2}]}, ledger=False)
    assert time.time() - t < 30
