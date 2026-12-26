"""⭐ my-favourites row on the Superchart (user 2026-11-08: "superchartze minda davamatot erti xazi … chveni Sercheuli situaciebi da
signalebi … rom gamochndnen Sesabamis barebSi … romeli emtxveva ertmanets"). Display only — never read by the Brain.

Favourites (analytics/saved.py) with row = true (toggled in Analytics → 📁 Saved, "📊 Superchart").
  situation S…  — ON on every bar where ALL its observable words hold (words.mask with lags, same chain; event words count for
                  5 bars — words.EV), exactly the ☁️ cloud rule without merging gaps.
  combination C… — its signal code (terms) fires on that bar (engine.rows_for, the same rows the console and miner use).
Per bar: b["fav"] = ["S3", "C2", …]; b["fav_t"] = {id: label} on those bars only. Lake days only (the lake is built nightly, so
today's bar appears after tonight's build)."""
import hashlib, json, os, threading
import numpy as np
from . import paths
from .saved import favourites, code
from .words import mask, BYID

_RC = {}          # (lake built, terms json) → combination fire rows over the whole lake
_FAM = {}         # (lake built, signals key) → {code: (family id, representative, size)}, {family id: tooltip}
FAM_C = 0.6       # S_SIGNAL_TWINS_V1: two signals are one family when ≥ 60 % of the smaller one's fire bars are the other's


_LOCK = threading.RLock()                                          # one computation at a time: 196 combinations take 140 s and ~3 GB, and every
FILE = os.path.join(paths.LAKE, "fav_rows.npz")                    # chart opened meanwhile used to start its own copy (2026-12-26: 24 GB, app stuck)
_DISK = {"sig": None, "rows": {}, "dirty": False}


def _id(f):
    return hashlib.sha1(json.dumps(f["terms"], sort_keys=True).encode()).hexdigest()


def _disk(st):
    """the saved rows of this very lake build ({} when the file belongs to another one)"""
    sig = f"{st.built}|{os.path.getmtime(paths.OUTCOMES)}"
    if _DISK["sig"] != sig:
        rows = {}
        try:
            with np.load(FILE, allow_pickle=False) as z:
                if str(z["sig"]) == sig:
                    ends = np.cumsum(z["n"])
                    rows = {str(k): z_ for k, z_ in zip(z["ids"], np.split(z["rows"], ends[:-1]))}
        except Exception:                                           # no file yet, or an unreadable one: compute
            rows = {}
        _DISK.update(sig=sig, rows=rows, dirty=False)
    return _DISK["rows"]


def _save():
    if not _DISK["dirty"]:
        return
    _DISK["dirty"] = False
    R = _DISK["rows"]
    try:
        tmp = f"{FILE}.{os.getpid()}.tmp.npz"
        np.savez(tmp, sig=_DISK["sig"], ids=np.array(list(R)), n=np.array([len(r) for r in R.values()], np.int64), rows=np.concatenate(list(R.values())))
        os.replace(tmp, FILE)
    except OSError:                                                 # the SSD is away: the rows stay in memory
        pass


def _rows(st, f):
    k = (st.built, json.dumps(f["terms"], sort_keys=True))
    if k not in _RC:
        with _LOCK:
            if k in _RC:
                return _RC[k]
            if len(_RC) > 1024:                                     # one entry per saved combination (70+ on 11-08 — 64 thrashed: 6.6 s per chart)
                _RC.clear()
            D = _disk(st)
            if _id(f) not in D:
                from .engine import rows_for
                D[_id(f)] = np.asarray(rows_for(st, f["terms"]), np.int64)
                _DISK["dirty"] = True
            _RC[k] = D[_id(f)]
            return _RC[k]
    return _RC[k]


def warm():
    """all combinations of the row, saved on disk for this lake build (nightly, and on the first chart if the nightly did not)"""
    from .engine import Store
    st = Store.get()
    with _LOCK:
        for f in favourites():
            if f.get("row") and f["kind"] != "situation" and f.get("terms"):
                _rows(st, f)
        _save()


def families(st, favs):
    """👯 signal families (user 2026-11-10 "ki, ojaxebad daajgufe" after S_SIGNAL_TWINS_V1: 196 signals ≈ 76 families):
    union-find over saved combinations whose fire sets overlap by containment ≥ FAM_C (|a ∩ b| / min(|a|, |b|)).
    Representative = the member with the most fires; label atoms = those carried by ≥ half of the members (context C:… left out)."""
    cb = [f for f in favs if f["kind"] != "situation" and f.get("terms")]
    key = (st.built, tuple(sorted(code(f) + json.dumps(f["terms"], sort_keys=True) for f in cb)))
    if key in _FAM:
        return _FAM[key]
    from scipy import sparse
    R = [np.unique(_rows(st, f)) for f in cb]
    n = np.array([len(r) for r in R])
    fam_of, tips = {}, {}
    if len(cb) and n.sum():
        allr = np.unique(np.concatenate(R))
        M = sparse.csr_matrix((np.ones(int(n.sum()), np.float32), (np.repeat(np.arange(len(R)), n), np.concatenate([np.searchsorted(allr, r) for r in R]))),
                              shape=(len(R), len(allr)))
        I = (M @ M.T).toarray(); mn = np.minimum.outer(n, n).astype(float)
        with np.errstate(divide="ignore", invalid="ignore"):
            C = np.where(mn > 0, I / mn, 0.0)
        par = list(range(len(cb)))

        def find(x):
            while par[x] != x:
                par[x] = par[par[x]]; x = par[x]
            return x
        for a, b in zip(*np.nonzero(np.triu(C >= FAM_C, 1))):
            par[find(a)] = find(b)
        grp = {}
        for i in range(len(cb)):
            grp.setdefault(find(i), []).append(i)
        for mem in grp.values():
            big = max(mem, key=lambda i: n[i]); fid = code(cb[big])
            cnt = {}
            for i in mem:
                for t in {t.get("atom") for t in cb[i]["terms"] if t.get("atom") and not t["atom"].startswith("C:")}:
                    cnt[t] = cnt.get(t, 0) + 1
            shared = [a for a, c in sorted(cnt.items(), key=lambda kv: -kv[1]) if c * 2 >= len(mem)][:3]
            U = len(np.unique(np.concatenate([R[i] for i in mem])))
            for i in mem:
                fam_of[code(cb[i])] = (fid, len(mem))
            tips[fid] = (f"👯 ოჯახი {fid} — {len(mem)} სიგნალი ერთი მოვლენის სხვადასხვა ჩანაწერია (≥ {int(FAM_C * 100)} % საერთო ბარები)"
                         + (f"; საერთო: {' ∧ '.join(shared)}" if shared else "")
                         + f"; {fid} მარტო ფარავს ოჯახის ბარების {round(100 * n[big] / max(U, 1))} %-ს. წევრები: {', '.join(sorted(code(cb[i]) for i in mem))}")
    if len(_FAM) > 8:
        _FAM.clear()
    _FAM[key] = (fam_of, tips)
    return _FAM[key]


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
    with _LOCK:
        st, C = _index()
    chains = C["by"].get((ticker or "").upper(), [])
    if not chains:
        return {}, {}
    sok, _ = _structure_ok(st)
    warm()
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
            R = _rows(st, f)
            for j in chains:
                a, b = int(C["first"][j]), int(C["ends"][j])
                for r in R[(R >= a) & (R < b)].tolist():
                    out.setdefault(st.days[int(st.day[r])], []).append(code(f))
    return out, lab


def attach_bars(result, ticker):
    out, lab = marks(ticker)
    if not out:
        return
    try:
        from .engine import Store
        fam_of, tips = families(Store.get(), [f for f in favourites() if f.get("row")])
    except Exception:                                                 # families are a display nicety; never break the chart
        fam_of, tips = {}, {}
    def order(c):                                                     # S3, S3-1, S3-2, S12, S12-1 … then C…
        p, _, k = c.partition("-")
        return (p[0] != "S", int(p[1:]) if p[1:].isdigit() else 0, int(k) if k.isdigit() else 0)
    for b in result:
        ids = out.get(str(b.get("date"))[:10])
        if ids:
            ids = sorted(set(ids), key=order)
            b["fav"] = ids; b["fav_t"] = {i: lab.get(i, i) for i in ids}
            fm = {i: list(fam_of[i]) for i in ids if i in fam_of and fam_of[i][1] > 1}
            if fm:
                b["fav_fam"] = fm; b["fav_famt"] = {v[0]: tips.get(v[0], v[0]) for v in fm.values()}


if __name__ == "__main__":
    import time
    t = time.time(); warm(); print(f"fav rows: {len(_DISK['rows'])} combinations, {time.time() - t:.0f} s")
