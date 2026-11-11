"""🔬 Superchart bar → console: every atom that fired on one (ticker, day) lake row, grouped by family, plus the bar's dense context
(P: quintiles, C: band / ATR q / RS / SPY state / junk tier). Lets the console start from a bar the user is looking at instead of
typed names. Read-only; the ticker→chain index is built once per atom-store build (dictionary-encoded, ~50 MB)."""
import os, json
import numpy as np
import pyarrow.parquet as pq
from . import paths

_C = {}
A = os.path.join(paths.LAKE, "atoms")
DENSE_LABEL = {"P:ret5": "ret 5 დ.", "P:ret20": "ret 20 დ.", "P:ret60": "ret 60 დ.", "P:dd60": "ვარდნა 60 დ.", "P:pos20": "პოზიცია 20 დ.",
               "P:volr": "მოცულობა / 20 დ.", "P:atrchg": "ATR ცვლილება", "P:e20": "EMA20-მდე", "P:e50": "EMA50-მდე", "P:e200": "EMA200-მდე",
               "P:rsi": "RSI", "C:band": "ფასის ზოლი", "C:atrq": "ATR კვინტილი", "C:rs": "RS", "C:spy": "SPY რეჟიმი", "C:junk": "junk tier"}
STATE = {"C:band": ["<$21", "$21-89", "≥$89"], "C:rs": ["RS დაკარგული", "RS intact"], "C:spy": ["SPY↑ დაბალი vol", "SPY↑ მაღალი vol", "SPY↓ დაბალი vol", "SPY↓ მაღალი vol"],
         "C:junk": ["J0 სუფთა", "J1 მყიფე", "J2 pump", "J3 ჩამოშლა"]}


def _index():
    from .engine import Store
    st = Store.get()
    if _C.get("built") != st.built:
        tid = np.asarray(st.tid); first = np.flatnonzero(np.r_[True, tid[1:] != tid[:-1]])
        t = pq.read_table(paths.BARS, columns=["sym"], read_dictionary=["sym"]).column("sym").combine_chunks()
        dic = np.asarray(t.dictionary.to_pylist(), dtype=object); si = np.asarray(t.indices).astype(np.int64)
        # every symbol a chain ever traded under (2026-11-07: renamed chains like OAC → HIMS were found only by their first
        # symbol). A symbol maps to the chains whose CURRENT (last-row) symbol it is; old names only when no chain uses them now
        # (a reused ticker never pulls in an unrelated older company).
        ends = np.r_[first[1:], len(tid)]
        cur = [str(dic[si[e - 1]]).split("~")[0].upper() for e in ends]
        chain = np.repeat(np.arange(len(first)), np.diff(np.r_[first, len(tid)]))
        pairs = np.unique(chain * (len(dic) + 1) + si)
        by, old = {}, {}
        for j, c in enumerate(cur):
            by.setdefault(c, []).append(j)
        for j, k in zip(pairs // (len(dic) + 1), pairs % (len(dic) + 1)):
            nm = str(dic[k]).split("~")[0].upper()
            if nm != cur[int(j)]:
                lst = old.setdefault(nm, [])
                if not lst or lst[-1] != int(j):
                    lst.append(int(j))
        for nm, js in old.items():
            by.setdefault(nm, js)
        _C.update(built=st.built, first=first, ends=ends, by=by, cur=cur)
    return st, _C


def bar_atoms(ticker, d):
    st, C = _index(); day = int(np.searchsorted(st.days, d))
    if day >= len(st.days) or st.days[day] != d:
        return {"error": f"{d} არ არის სავაჭრო დღე ლეიკში (ბოლო: {st.days[-1]})"}
    row = None
    for j in C["by"].get(ticker.upper(), []):
        a, b = C["first"][j], C["ends"][j]; k = a + int(np.searchsorted(np.asarray(st.day[a:b]), day))
        if k < b and st.day[k] == day:
            row = int(k); break
    if row is None:
        return {"error": f"{ticker} {d} ლეიკში არ არის (სია ახლდება ღამით; ახალი დღეები ჩნდება მეორე დილით)"}
    meta = st.meta; cov = meta.get("coverage") or {}; out = []
    for j, nm in enumerate(meta["names"]):
        a = st.indptr[j]; n = int(st.nrows[j])
        if n == 0:
            continue
        seg = st.rows[a:a + n]; p = int(np.searchsorted(seg, row))
        if p < n and int(seg[p]) == row:
            c = cov.get(nm) or {}
            out.append({"atom": nm, "family": meta["family"][j] or nm.split(":")[0], "kind": meta["kind"][j], "fires": n,
                        "hist": nm.startswith("EDGE:") or bool(c.get("hist"))})
    # 👯 one chip per twin group: the first member (in preference order) that fired here; the others ride along as aliases
    from .twins import twin_map
    tw = twin_map(); fired = {x["atom"]: x for x in out}; keep = []; done = set()
    for x in out:
        grp = tw.get(x["atom"])
        if not grp:
            keep.append(x); continue
        if grp[0] in done:
            continue
        here = [n for n in grp if n in fired]; rep = dict(fired[here[0]]); done.add(grp[0])
        rep["alias"] = here[1:]; rep["hist"] = any(fired[n]["hist"] for n in here); keep.append(rep)
    out = keep
    ctx = []
    for k, lbl in DENSE_LABEL.items():
        p = os.path.join(A, "dense", f"{k}.npy")
        if not os.path.exists(p):
            continue
        v = int(np.load(p, mmap_mode="r")[row])
        if v < 0:
            continue
        ctx.append({"atom": k, "label": lbl, "value": v, "text": STATE[k][v] if k in STATE else f"q{v + 1} / 5"})
    return {"ticker": ticker.upper(), "d": d, "row": row, "eligible": bool(st.elig[row]), "atoms": out, "context": ctx,
            "twins_merged": sum(len(x.get("alias", [])) for x in out)}


def sym_of_tid(t):
    """chain id → ticker (the part before '~')."""
    st, C = _index()
    cur = C["cur"]
    return cur[int(t)] if 0 <= int(t) < len(cur) else "?"


def range_atoms(ticker, d0, d1, max_bars=60):
    """🔬 Superchart range → console: for every bar from d0 to d1 (one chain, ≤ max_bars), which atoms fired (twins collapsed
    as in bar_atoms), the P:/C: context per bar and the price path. Read-only, one pass over the atom segments."""
    import duckdb
    from .twins import twin_map
    st, C = _index(); lo, hi = int(np.searchsorted(st.days, d0)), int(np.searchsorted(st.days, d1, side="right") - 1)
    if hi < lo:
        return {"error": f"{d0} → {d1}: სავაჭრო დღე არ არის ლეიკში"}
    rows = None
    for j in C["by"].get(ticker.upper(), []):
        a, b = C["first"][j], C["ends"][j]; dd = np.asarray(st.day[a:b])
        k0, k1 = a + int(np.searchsorted(dd, lo)), a + int(np.searchsorted(dd, hi, side="right"))
        if k1 > k0:
            rows = np.arange(k0, k1); break
    if rows is None:
        return {"error": f"{ticker} {d0} → {d1} ლეიკში არ არის"}
    if len(rows) > max_bars:
        return {"error": f"დიაპაზონი {len(rows)} ბარია — მაქსიმუმ {max_bars}"}
    r0, r1 = int(rows[0]), int(rows[-1]); days = [str(st.days[int(x)]) for x in np.asarray(st.day[r0:r1 + 1])]
    meta = st.meta; cov = meta.get("coverage") or {}; out = {}
    for j, nm in enumerate(meta["names"]):
        a = st.indptr[j]; n = int(st.nrows[j])
        if n == 0:
            continue
        seg = st.rows[a:a + n]; p0, p1 = int(np.searchsorted(seg, r0)), int(np.searchsorted(seg, r1, side="right"))
        if p1 > p0:
            c = cov.get(nm) or {}
            out[nm] = {"atom": nm, "family": meta["family"][j] or nm.split(":")[0], "fires": n,
                       "hist": nm.startswith("EDGE:") or bool(c.get("hist")), "bars": [int(x) - r0 for x in np.asarray(seg[p0:p1])]}
    tw = twin_map(); keep = []; done = set()
    for nm, x in out.items():
        grp = tw.get(nm)
        if not grp:
            keep.append(x); continue
        if grp[0] in done:
            continue
        here = [g for g in grp if g in out]; done.add(grp[0])
        rep = dict(out[here[0]]); rep["alias"] = here[1:]; rep["hist"] = any(out[g]["hist"] for g in here)
        rep["bars"] = sorted(set().union(*(out[g]["bars"] for g in here))); keep.append(rep)
    keep.sort(key=lambda x: (x["bars"][0], -len(x["bars"]), x["atom"]))
    ctx = []
    for k, lbl in DENSE_LABEL.items():
        p = os.path.join(A, "dense", f"{k}.npy")
        if not os.path.exists(p):
            continue
        v = np.asarray(np.load(p, mmap_mode="r")[r0:r1 + 1]).astype(int)
        ctx.append({"atom": k, "label": lbl, "values": v.tolist(),
                    "text": [(STATE[k][x] if k in STATE else f"q{x + 1}") if x >= 0 else "—" for x in v]})
    with duckdb.connect() as _c:                      # own connection, never the shared default (deadlock 2026-11-11)
        px = _c.execute(f"select d, open, high, low, close, volume, avg_vol_20d from '{paths.BARS}' "
                        f"where sym = '{ticker.upper().replace(chr(39), '')}' and d between '{days[0]}' and '{days[-1]}' order by d").df()
    path = None
    if len(px):
        c0 = float(px.open.iloc[0]); hh = px.high.cummax()
        path = {"open_first": round(c0, 2), "close_last": round(float(px.close.iloc[-1]), 2),
                "ret_pct": round((float(px.close.iloc[-1]) / c0 - 1) * 100, 2),
                "max_up_pct": round((float(px.high.max()) / c0 - 1) * 100, 2), "max_dn_pct": round((float(px.low.min()) / c0 - 1) * 100, 2),
                "max_dd_pct": round(float(((px.low / hh) - 1).min()) * 100, 2),
                "vol_x": [round(float(v / a_), 2) if a_ else None for v, a_ in zip(px.volume, px.avg_vol_20d)],
                "close": [round(float(x), 2) for x in px.close]}
    return {"ticker": ticker.upper(), "d0": days[0], "d1": days[-1], "days": days, "n": len(days), "atoms": keep, "context": ctx,
            "path": path, "eligible_last": bool(st.elig[r1]), "twins_merged": sum(len(x.get("alias", [])) for x in keep)}
