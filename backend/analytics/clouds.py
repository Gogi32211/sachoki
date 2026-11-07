"""☁️ situation clouds on the Superchart (user 2026-11-06: "see as a cloud where this structure is"). Analytics only.

For one ticker: the runs of days on which ALL the given observable words (words.py, with their lags, same chain) are true →
zones [start, end]; consecutive runs separated by ≤ `gap` bars are merged so one situation does not flicker into slivers.
With `terms` (the code the situation was saved from) its fires on this ticker are returned too, each marked inside / outside
a zone. Structure is causal (swings stamped on their confirmation bar), so a zone starts the day the situation was knowable."""
import json, os
import numpy as np
from . import paths
from .bar_atoms import _index
from .words import mask, BYID, VERSION


def _structure_ok(st):
    try:
        c = json.load(open(os.path.join(paths.LAKE, "structure", "census.json")))
        return c.get("rows") == len(st.tid) and c.get("built") == st.built, c.get("built")       # same lake build, not just the same size
    except Exception:
        return False, None


def zones(ticker, words, terms=None, gap=2):
    st, C = _index()
    ok, built = _structure_ok(st)
    if not ok:
        return {"error": "სტრუქტურის ფენა ჯერ ძველი ლეიკისაა — ღამის განახლება (n31_structure) მალე დაასრულებს; ხელით: python -m analytics.structure build"}
    specs = [w if isinstance(w, dict) else {"id": w, "lag": 0} for w in words or []]
    if not specs or any(w["id"] not in BYID for w in specs):
        return {"error": "words = [{id, lag}]"}
    chains = C["by"].get((ticker or "").upper(), [])
    if not chains:
        return {"error": f"{ticker} ლეიკში არ არის"}
    tid = np.asarray(st.tid); out_z, out_f = [], []
    R_all = None
    if terms:
        from .engine import rows_for
        a0 = min(C["first"][j] for j in chains); d0 = st.days[int(st.day[a0])]
        R_all = np.asarray(rows_for(st, terms, d0, st.days[-1]), np.int64)
    open_ = False
    for j in chains:
        a, b = int(C["first"][j]), int(C["ends"][j]); rows = np.arange(a, b, dtype=np.int64)
        W = np.ones(len(rows), bool)
        for w in specs:
            L = int(w.get("lag", 0)); r_ = rows - L; ok_ = r_ >= a
            m_ = np.zeros(len(rows), bool); m_[ok_] = mask(w["id"], r_[ok_]); W &= m_
        days = np.asarray(st.day[a:b]); on = np.flatnonzero(W); inz = np.zeros(len(rows), bool)
        if len(on):
            br = np.flatnonzero(np.diff(on) > gap + 1)                          # merge runs separated by ≤ gap bars
            for s, e in zip(np.r_[0, br + 1], np.r_[br, len(on) - 1]):
                i0, i1 = int(on[s]), int(on[e]); inz[i0:i1 + 1] = True
                out_z.append({"start": st.days[int(days[i0])], "end": st.days[int(days[i1])], "n": int(W[i0:i1 + 1].sum()), "bars": i1 - i0 + 1})
            if W[-1] and int(days[-1]) == len(st.days) - 1:
                open_ = True
        if R_all is not None:
            fr = R_all[(R_all >= a) & (R_all < b)]
            out_f += [{"d": st.days[int(st.day[r])], "inside": bool(inz[r - a])} for r in fr.tolist()]
    out_z.sort(key=lambda z: z["start"]); out_f.sort(key=lambda f: f["d"])
    return {"ticker": ticker.upper(), "words": [{"id": w["id"], "lag": int(w.get("lag", 0)), "ka": BYID[w["id"]][1], "emoji": BYID[w["id"]][3]} for w in specs],
            "version": VERSION, "zones": out_z, "open": open_, "fires": out_f, "gap": gap, "last_day": st.days[-1], "structure_built": built,
            "days_in": int(sum(z["n"] for z in out_z)), "fires_in": sum(f["inside"] for f in out_f), "label": "descriptive — observable structure, causal; not a buy signal"}


def today(words, terms=None, max_streak=60):
    """🌊 every ticker where the situation holds on the last lake day (+ how many days in a row), and the code's fires today:
    both · situation only · code only. Descriptive watchlist, not a buy signal."""
    st, C = _index()
    ok, built = _structure_ok(st)
    if not ok:
        return {"error": "სტრუქტურის ფენა ჯერ ძველი ლეიკისაა — ღამის განახლება (n31_structure) მალე დაასრულებს; ხელით: python -m analytics.structure build"}
    specs = [w if isinstance(w, dict) else {"id": w, "lag": 0} for w in words or []]
    if not specs or any(w["id"] not in BYID for w in specs):
        return {"error": "words = [{id, lag}]"}
    D = len(st.days) - 1; tid = np.asarray(st.tid); first = np.asarray(C["first"])
    E = np.flatnonzero(np.asarray(st.day) == D).astype(np.int64)
    sym_of = dict(enumerate(C["cur"]))                     # current symbol per chain (OAC chain → HIMS)

    def held(R):
        W = np.ones(len(R), bool)
        for w in specs:
            r_ = R - int(w.get("lag", 0)); ok_ = r_ >= 0; ok_[ok_] &= tid[r_[ok_]] == tid[R[ok_]]
            m_ = np.zeros(len(R), bool); m_[ok_] = mask(w["id"], r_[ok_]); W &= m_
        return W
    W = held(E)
    streak = W.astype(np.int32); alive = W.copy()
    for k in range(1, max_streak):                                              # consecutive days in the situation, back from today
        R = E - k; okk = alive & (R >= 0); okk[okk] &= tid[R[okk]] == tid[E[okk]]
        if not okk.any():
            break
        h = np.zeros(len(E), bool); h[okk] = held(R[okk]); alive = h; streak += h
    code = np.zeros(len(E), bool)
    if terms:
        from .engine import rows_for
        code = np.isin(E, np.asarray(rows_for(st, terms, st.days[D], st.days[D]), np.int64))
    chain = np.searchsorted(first, E, side="right") - 1
    rows = [{"ticker": sym_of.get(int(c), "?"), "situation": bool(w), "code": bool(cd), "streak": int(sk)}
            for c, w, cd, sk in zip(chain.tolist(), W.tolist(), code.tolist(), streak.tolist()) if w or cd]
    rows.sort(key=lambda r: (-(r["situation"] and r["code"]), -r["situation"], r["streak"], r["ticker"]))
    return {"day": st.days[D], "words": [{"id": w["id"], "lag": int(w.get("lag", 0)), "ka": BYID[w["id"]][1]} for w in specs],
            "n_universe": int(len(E)), "both": sum(r["situation"] and r["code"] for r in rows), "situation_only": sum(r["situation"] and not r["code"] for r in rows),
            "code_only": sum(r["code"] and not r["situation"] for r in rows), "rows": rows, "structure_built": built,
            "label": "descriptive — who is in this observable structure on the last lake day; not a buy signal"}


def summary(ticker, favs, gap=2):
    """for the ☁️ picker: per saved situation on this ticker — zones, days in, open today, last zone end (words only, no code)."""
    out = []
    for f in favs or []:
        r = zones(ticker, f.get("words"), None, gap)
        if r.get("error"):
            out.append({"id": f.get("id"), "error": r["error"]}); continue
        z = r["zones"]
        out.append({"id": f.get("id"), "zones": len(z), "days_in": r["days_in"], "open": r["open"], "last": z[-1]["end"] if z else None})
    return {"ticker": (ticker or "").upper(), "rows": out}
