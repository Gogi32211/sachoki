"""⭐ my-favourites row on the Superchart (user 2026-11-08: "superchartze minda davamatot erti xazi … chveni Sercheuli situaciebi da
signalebi … rom gamochndnen Sesabamis barebSi … romeli emtxveva ertmanets"). Display only — never read by the Brain.

Favourites (analytics/saved.py) with row = true (toggled in Analytics → 📁 Saved, "📊 Superchart").
  situation S…  — ON on every bar where ALL its observable words hold (words.mask with lags, same chain; event words count for
                  5 bars — words.EV), exactly the ☁️ cloud rule without merging gaps.
  combination C… — its signal code (terms) fires on that bar (engine.rows_for, the same rows the console and miner use).
Per bar: b["fav"] = ["S3", "C2", …]; b["fav_t"] = {id: label} on those bars only. Lake days only (the lake is built nightly, so
today's bar appears after tonight's build)."""
import json
import numpy as np
from .saved import favourites, code
from .words import mask, BYID

_RC = {}          # (lake built, terms json) → combination fire rows over the whole lake


def _label(f):
    if f["kind"] == "situation":
        s = " ∧ ".join(f"{BYID[w['id']][3]} {BYID[w['id']][1]}" + (f" @~{w['lag']}დ" if w.get("lag") else "") for w in f.get("words") or [] if w["id"] in BYID)
    else:
        s = " ∧ ".join((f.get("labels") or [t.get("atom", "?") for t in f.get("terms") or []]))
    c = code(f); nm = f.get("name") or ""
    nm = f" „{nm}“" if nm and nm not in (f["id"], c) else ""
    old = f" (ძველი {f['id']})" if c != f["id"] else ""
    return f"{c}{nm}{old} — {s}"


def marks(ticker):
    favs = [f for f in favourites() if f.get("row")]
    if not favs:
        return {}, {}
    from .bar_atoms import _index
    from .clouds import _structure_ok
    st, C = _index()
    chains = C["by"].get((ticker or "").upper(), [])
    if not chains:
        return {}, {}
    sok, _ = _structure_ok(st)
    out, lab = {}, {}
    for f in favs:
        lab[code(f)] = _label(f)
        if f["kind"] == "situation":
            ws = [w for w in f.get("words") or [] if w["id"] in BYID]
            if not sok or not ws:
                continue
            for j in chains:
                a, b = int(C["first"][j]), int(C["ends"][j]); rows = np.arange(a, b, dtype=np.int64); W = np.ones(len(rows), bool)
                for w in ws:
                    L = int(w.get("lag") or 0); r_ = rows - L; ok_ = r_ >= a
                    m_ = np.zeros(len(rows), bool); m_[ok_] = mask(w["id"], r_[ok_]); W &= m_
                for i in np.flatnonzero(W):
                    out.setdefault(st.days[int(st.day[a + i])], []).append(code(f))
        elif f.get("terms"):
            k = (st.built, json.dumps(f["terms"], sort_keys=True))
            if k not in _RC:
                from .engine import rows_for
                if len(_RC) > 1024:                                 # one entry per saved combination (70+ on 11-08 — 64 thrashed: 6.6 s per chart)
                    _RC.clear()
                _RC[k] = np.asarray(rows_for(st, f["terms"]), np.int64)
            R = _RC[k]
            for j in chains:
                a, b = int(C["first"][j]), int(C["ends"][j])
                for r in R[(R >= a) & (R < b)].tolist():
                    out.setdefault(st.days[int(st.day[r])], []).append(code(f))
    return out, lab


def attach_bars(result, ticker):
    out, lab = marks(ticker)
    if not out:
        return
    def order(c):                                                     # S3, S3-1, S3-2, S12, S12-1 … then C…
        p, _, k = c.partition("-")
        return (p[0] != "S", int(p[1:]) if p[1:].isdigit() else 0, int(k) if k.isdigit() else 0)
    for b in result:
        ids = out.get(str(b.get("date"))[:10])
        if ids:
            ids = sorted(set(ids), key=order)
            b["fav"] = ids; b["fav_t"] = {i: lab.get(i, i) for i in ids}
