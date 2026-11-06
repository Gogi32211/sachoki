"""👯 Twin atoms: the same signal under different names (sig_conso = combo_sig:CONSO = T|v2|WATCH). Two atoms are twins when their
rows from 2021-07-01 on (where every mark exists) have Jaccard ≥ 0.98, and, when both also have 20-year history, their full-history
rows do too. Nested pairs (a narrow key ≥ 98 % inside a broad one) are NOT twins and are never merged here — that relation is
directional (see V4-U, project_v4u_unique).

Built once per atom-store build (~10 s: bottom-128 hash sketches → candidate pairs with counts within 2 % → exact Jaccard) and
cached in atoms/twins.json. Representative = the 20-year member first, then the most fires, then the shortest name."""
import os, json
import numpy as np
from .engine import Store, A

P = os.path.join(A, "twins.json"); J_MIN = 0.98; SK = 128
_C = {}


def _rows(st, j, cut=None, day=None):
    a = int(st.indptr[j]); r = np.asarray(st.rows[a:a + int(st.nrows[j])])
    return r if cut is None else r[day[r] >= cut]


def _jac(x, y):
    i = len(np.intersect1d(x, y, assume_unique=True)); u = len(x) + len(y) - i
    return i / u if u else 0.0


def build(st):
    names = st.meta["names"]; K = len(names); cov = st.meta.get("coverage") or {}
    hist = [n.startswith("EDGE:") or bool((cov.get(n) or {}).get("hist")) for n in names]
    day = np.asarray(st.day); cut = int(np.searchsorted(st.days, "2021-07-01"))
    cnt = np.zeros(K, np.int64); sk = [np.zeros(0, np.uint64)] * K; M = np.uint64(0x9E3779B97F4A7C15)
    for j in range(K):
        if st.nrows[j] == 0:
            continue
        r = _rows(st, j, cut, day); cnt[j] = len(r)
        h = (r.astype(np.uint64) * M) >> np.uint64(1)
        sk[j] = np.sort(np.partition(h, SK - 1)[:SK]) if len(h) > SK else np.sort(h)
    o = np.argsort(cnt); par = list(range(K))

    def f(x):
        while par[x] != x:
            par[x] = par[par[x]]; x = par[x]
        return x
    for ii, i in enumerate(o):
        if cnt[i] == 0:
            continue
        for j in o[ii + 1:]:
            if cnt[j] > cnt[i] / J_MIN:
                break
            u = np.union1d(sk[i], sk[j])[:SK]
            if len(np.intersect1d(np.intersect1d(sk[i], sk[j]), u)) < 0.9 * len(u):
                continue                                                       # sketch says clearly different
            if _jac(_rows(st, i, cut, day), _rows(st, j, cut, day)) < J_MIN:
                continue
            if hist[i] and hist[j] and _jac(_rows(st, i), _rows(st, j)) < J_MIN:
                continue                                                       # same since 2021, different in 2004-21
            par[f(i)] = f(j)
    g = {}
    for i in range(K):
        g.setdefault(f(i), []).append(i)
    groups = []
    for v in g.values():
        if len(v) > 1:
            v = sorted(v, key=lambda i: (not hist[i], -int(st.nrows[i]), len(names[i]), names[i]))
            groups.append([names[i] for i in v])
    out = {"built": st.built, "rule": f"Jaccard ≥ {J_MIN} on rows ≥ 2021-07-01 (and full history when both have it)",
           "groups": sorted(groups, key=len, reverse=True)}
    json.dump(out, open(P, "w"), ensure_ascii=False, indent=0)
    return out


def twin_map():
    """name → its twin group (representative first) for every atom that has a twin."""
    st = Store.get()
    if _C.get("built") != st.built:
        d = json.load(open(P)) if os.path.exists(P) else None
        if not d or d.get("built") != st.built:
            d = build(st)
        _C.clear(); _C["built"] = st.built
        _C["map"] = {n: grp for grp in d["groups"] for n in grp}
    return _C["map"]
