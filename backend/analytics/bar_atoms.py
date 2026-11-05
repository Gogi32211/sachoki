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
        syms = np.asarray(t.dictionary.to_pylist(), dtype=object)[np.asarray(t.indices)[first]]
        by = {}
        for j, s in enumerate(syms):
            by.setdefault(str(s).split("~")[0].upper(), []).append(j)
        _C.update(built=st.built, first=first, ends=np.r_[first[1:], len(tid)], by=by)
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
    ctx = []
    for k, lbl in DENSE_LABEL.items():
        p = os.path.join(A, "dense", f"{k}.npy")
        if not os.path.exists(p):
            continue
        v = int(np.load(p, mmap_mode="r")[row])
        if v < 0:
            continue
        ctx.append({"atom": k, "label": lbl, "value": v, "text": STATE[k][v] if k in STATE else f"q{v + 1} / 5"})
    return {"ticker": ticker.upper(), "d": d, "row": row, "eligible": bool(st.elig[row]), "atoms": out, "context": ctx}


def sym_of_tid(t):
    """chain id → ticker (the part before '~')."""
    st, C = _index()
    if "inv" not in C:
        C["inv"] = {j: s for s, js in C["by"].items() for j in js}
    return C["inv"].get(int(t), "?")
