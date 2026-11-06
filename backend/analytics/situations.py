"""🌊 Situations — one word for what the market looks like when a combination fires (user 2026-11-06: "одним словом").

A combination's FINGERPRINT = the mean of the 11 dense path axes (P:ret5 … P:rsi, quintiles 0-4 centred to −2..+2) over its event
rows, at t and at t-5 / t-10 / t-20 (the time profile). Only data known on the close of t is used — never an outcome.
A SITUATION = a few conditions on that fingerprint (situations_v0.json, frozen + hashed before any outcome is read). The word of a
combination = the situation whose conditions it meets (all → exact; all but one → "≈"; otherwise "❓ unknown", stored for the
weekly clustering + naming-agent step). Row level (for "search by word"): a row is IN a situation when its own centred values meet
the conditions rounded to whole quintile steps (x ≥ a → x ≥ max(1, round(a)); x ≤ a → x ≤ min(-1, round(a)); |x| ≤ a → x == 0)."""
import os, json, hashlib, time
import numpy as np
from . import paths

AXES = ["ret5", "ret20", "ret60", "dd60", "pos20", "volr", "atrchg", "e20", "e50", "e200", "rsi"]
LAGS = (0, 5, 10, 20)
HERE = os.path.dirname(os.path.abspath(__file__))
DICT_P = os.path.join(HERE, "situations_v0.json")
UNKNOWN = os.path.join(paths.LAKE, "situations", "unknown.jsonl")


def dictionary():
    d = json.load(open(DICT_P)); d["hash"] = hashlib.sha256(open(DICT_P, "rb").read()).hexdigest()[:12]; return d


def _dense(st):
    return {a: np.asarray(st.dense_arr(f"P:{a}")) for a in AXES}


def profile(st, R, D=None):
    """{lag: {axis: centred mean}} over rows R (lake rows); lagged rows must be on the same chain."""
    D = D or _dense(st); R = np.asarray(R, np.int64); tid = np.asarray(st.tid); out = {}
    if len(R) > 200_000:                                                       # random, not the first rows (rows are ticker-ordered)
        R = np.random.default_rng(20261124).choice(R, 200_000, replace=False)
    for L in LAGS:
        r = R - L; ok = r >= 0; ok[ok] &= tid[r[ok]] == tid[R[ok]]; r = r[ok]
        out[L] = {}
        for a in AXES:
            v = D[a][r]; v = v[v >= 0]
            out[L][a] = round(float(v.mean() - 2.0), 3) if len(v) else None
    return out


def _cond_ok(x, c):
    if x is None:
        return False, -9.0
    op, a = c["op"], c["v"]
    m = (x - a) if op == ">=" else (a - x) if op == "<=" else (a - abs(x))
    return m >= 0, m


def label(prof, dic=None):
    """best situation for a fingerprint: {word, emoji, status exact|approx|unknown, score, met, total}"""
    dic = dic or dictionary(); best = None
    for s in dic["situations"]:
        res = [_cond_ok(prof.get(c.get("lag", 0), {}).get(c["axis"]), c) for c in s["conds"]]
        met = sum(r[0] for r in res); tot = len(res); margin = float(np.mean([r[1] for r in res]))
        if s["id"] == "neutral" and met < tot:
            continue                                                           # "nothing special" only when it really is
        key = (met / tot, margin)
        if best is None or key > best[0]:
            best = (key, s, met, tot, margin)
    (_, s, met, tot, margin) = best
    status = "exact" if met == tot else "approx" if met == tot - 1 and tot >= 3 else "unknown"
    if status == "unknown":
        return {"word": "უცნობი", "emoji": "❓", "status": status, "score": round(margin, 2), "near": s["word"], "met": met, "total": tot}
    return {"word": s["word"], "emoji": s["emoji"], "id": s["id"], "status": status, "score": round(margin, 2), "met": met, "total": tot}


def remember_unknown(rec):
    os.makedirs(os.path.dirname(UNKNOWN), exist_ok=True)
    with open(UNKNOWN, "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _row_mask(st, s, D, rows):
    """rows whose OWN centred values meet the situation's conditions (whole quintile steps); lags on the same chain."""
    tid = np.asarray(st.tid); base = np.asarray(rows, np.int64); m = np.ones(len(base), bool)
    for c in s["conds"]:
        L = c.get("lag", 0); r = base - L; ok = r >= 0; ok[ok] &= tid[r[ok]] == tid[base[ok]]
        raw = np.full(len(base), -1, np.int16); raw[ok] = D[c["axis"]][r[ok]]
        v = raw - 2; ok &= raw >= 0
        if c["op"] == ">=":
            m &= ok & (v >= max(1, int(round(c["v"]))))
        elif c["op"] == "<=":
            m &= ok & (v <= min(-1, int(round(c["v"]))))
        else:
            m &= ok & (v == 0)
    return m


def situation_rows(st, sid, lo="2004-01-01", hi="2099-12-31"):
    dic = dictionary(); s = next(x for x in dic["situations"] if x["id"] == sid); D = _dense(st)
    dl, dh = int(np.searchsorted(st.days, lo)), int(np.searchsorted(st.days, hi, side="right") - 1)
    E = np.flatnonzero(np.asarray(st.elig)).astype(np.int64); dd = np.asarray(st.day[E]); E = E[(dd >= dl) & (dd <= dh)]
    return E[_row_mask(st, s, D, E)]


def search(sid, terms=None, mode="20y", log=None, stop=None, as_of=None):
    """🔎 search by word: the situation on its own over history, the combination on its own, the combination INSIDE the situation
    and outside it — per window (select / check as the miner) and horizon (h5 / h10 / h20 / book60). Descriptive."""
    from .engine import Store, rows_for
    from .bar_miner import MODES, KINDS, _day_cell, Cancelled
    t0 = time.time()

    def say(p, m):
        if stop is not None and stop.is_set():
            raise Cancelled()
        if log:
            log(p, f"[{time.time() - t0:5.1f}s] {m}")
    st = Store.get(); dic = dictionary(); s = next(x for x in dic["situations"] if x["id"] == sid); D = _dense(st)
    (s_lo, s_hi), (c_lo, _) = MODES[mode]; as_of = as_of or time.strftime("%Y-%m-%d")
    aod = int(np.searchsorted(st.days, as_of, side="right") - 1); dlo = int(np.searchsorted(st.days, s_lo))
    dmid = int(np.searchsorted(st.days, s_hi, side="right") - 1); dcut = int(np.searchsorted(st.days, c_lo))
    say(5, f"{s['emoji']} {s['word']} · რეჟიმი {mode} · სამყარო")
    E = np.flatnonzero(np.asarray(st.elig)).astype(np.int64); dd = np.asarray(st.day[E]); E = E[(dd >= dlo) & (dd <= aod)]
    day = np.asarray(st.day[E]).astype(np.int32); win = np.full(len(E), -1, np.int8); win[day <= dmid] = 0; win[day >= dcut] = 1
    say(25, f"სამყარო {len(E):,} ბარი · სიტუაციის ბარები")
    S = _row_mask(st, s, D, E)
    C = None
    if terms:
        say(45, "კომბინაციის ბარები"); R = rows_for(st, terms, st.days[dlo], as_of); C = np.isin(E, R)
    groups = {"situation": S}
    if C is not None:
        groups.update({"code": C, "code_in_situation": C & S, "code_outside": C & ~S})
    out = {}
    for gi, (g, m) in enumerate(groups.items()):
        say(55 + 10 * gi, f"დათვლა: {g}")
        out[g] = {}
        for k in KINDS:
            a = np.asarray(st.Akind[k][E], np.float64); mk = np.asarray(st.Mkind[k][E]); ok = m & np.isfinite(a) & (mk >= 0) & (mk <= aod)
            out[g][k] = {w: _day_cell(a[ok & (win == i)], day[ok & (win == i)]) for i, w in ((0, "select"), (1, "check"))}
    share = None if C is None else round(float((C & S).sum() / max(C.sum(), 1)), 3)
    return {"situation": {k: s[k] for k in ("id", "word", "emoji", "mechanism", "conds")}, "dict_version": dic["version"], "dict_hash": dic["hash"],
            "mode": mode, "windows": {"select": [s_lo, s_hi], "check": [c_lo, as_of]}, "terms": terms, "share_code_in_situation": share,
            "situation_share_of_universe": round(float(S.mean()), 4), "groups": out, "secs": round(time.time() - t0, 1),
            "label": "descriptive — the situation is defined on data known at t; only the CHECK window is evidence"}
