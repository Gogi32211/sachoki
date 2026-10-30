"""conf20.py — 📉CONF20: the 20-feature score fit on 2004-12 only (CONF20_V1, sealed c56b838 / result b8127c8).
Display only (user 2026-10-30 "orive"): on 2013-21 it ranked bars every year (daily IC +0.048) and its bottom decile
under-performed by −0.83 pp, but noise-trained placebo models reach −0.3..−0.5 there → a WEAK veto candidate,
forward-sealed as CONF20_FWD_V1 (read >= 2027-07-01). Not used by the Brain or any gate.
Model frozen in data/conf20_model.json; features are conf_score.build_features definitions."""
from __future__ import annotations
import json, os
import numpy as np

_M: list = [None]


def model() -> dict:
    if _M[0] is None:
        with open(os.path.join(os.path.dirname(__file__), "data", "conf20_model.json")) as f:
            _M[0] = json.load(f)["model"]
    return _M[0]


def compute(df):
    """df: the per-ticker frame used by conf_score (main.py CONF path). Returns (score, tail, top) arrays/lists:
    tail = 'LO' (<= TRAIN p10, weak-veto zone) / 'HI' (>= TRAIN p90) / None; top = the 3 largest contributions."""
    import conf_score as cs
    m = model(); feats = m["features"]; betas = np.asarray(m["betas"], float); p10, p90 = m["p10_p90_train"]
    F = cs.build_features(df, set(feats))
    X = np.column_stack([F[f].astype(float) for f in feats])
    contrib = X * betas
    score = contrib.sum(1)
    tail = np.where(score <= p10, "LO", np.where(score >= p90, "HI", ""))
    top = []
    for row in contrib:
        nz = np.flatnonzero(row != 0)
        o = nz[np.argsort(-np.abs(row[nz]))][:3]
        top.append(" · ".join(f"{feats[j]}({row[j]:+.2f})" for j in o))
    return score, tail, top
