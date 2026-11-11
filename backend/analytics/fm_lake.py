"""🧮 Fama-MacBeth check for the Analytics console (2026-11-12, user "daamate ghilaki analitikis centrshi").

For any console combination: is its effect there ABOVE the factors we already know? Every 5th day of the lake calendar one
cross-sectional OLS over the eligible bars with a matured Book60 outcome:

    A_book60_i = a + b · fires_i + Σ c_k · control_k,i          (A winsorised 0.5/99.5 % per day)

controls (known at the close of t): rs (C:rs), mom12_1, ret60, rev5 (5-day reversal), dd60 (distance to the 60-day high), max21
(lottery), atrp (log ATR %), price (log close), dvol (log $ volume); continuous ones winsorised 1/99 % and z-scored per day.
b = pp of A_book60 when the combination fires vs not, the controls held fixed; Newey-West t (12 lags = the 60-bar overlap at
5-day sampling). The same method as research_out/protocol_v2/fm.py (the research harness, on the Book21 unit). Descriptive only.

The control table is built once per lake build (~1 min, cached in the process; a new lake build replaces it). No fork, no subprocess.
"""
import threading, time
import numpy as np, pandas as pd
from . import paths
from .engine import Store, rows_for

CONTROLS = ("rs", "mom12_1", "ret60", "rev5", "dd60", "max21", "atrp", "price", "dvol")
WINDOWS = {"2004-12": ("2004-01-02", "2012-12-31"), "2013-21": ("2013-01-02", "2021-12-31"), "2022-26": ("2022-01-03", "2099-12-31")}
_CACHE = {"built": None, "C": None}; _LOCK = threading.Lock()


def _nw(x, lags=12):
    x = np.asarray(x, float); x = x[np.isfinite(x)]; n = len(x)
    if n < 30:
        return None, None
    m = x.mean(); e = x - m; v = e @ e / n
    for L in range(1, min(lags, n - 1) + 1):
        v += 2 * (1 - L / (lags + 1)) * (e[L:] @ e[:-L]) / n
    se = np.sqrt(v / n)
    return float(m), (float(m / se) if se > 0 else None)


def _controls(st, log):
    with _LOCK:
        if _CACHE["built"] == st.built and _CACHE["C"] is not None:
            return _CACHE["C"]
        t0 = time.time(); log(5, "🧮 ფაქტორების ცხრილი იგება (ერთხელ ყოველ ლეიკზე, ~1 წთ)…")
        N = st.N; days = np.asarray(st.days); day = np.asarray(st.day).astype(np.int64)
        A = np.asarray(st.Akind["book60"], np.float64); M = np.asarray(st.Mkind["book60"])
        keep = np.zeros(len(days), bool); keep[::5] = True
        rows = np.flatnonzero(np.asarray(st.elig) & np.isfinite(A) & (M >= 0) & keep[day])
        B = pd.read_parquet(paths.BARS, columns=["ticker", "close", "atr_14", "avg_vol_20d"])
        c = B.close.to_numpy(float); tk = B.ticker.to_numpy()
        start = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; stt = np.repeat(start, np.diff(np.r_[start, N]))[rows]
        def lag(k):
            j = rows - k; o = np.full(len(rows), np.nan); g = j >= stt; o[g] = c[j[g]]; return o
        C = pd.DataFrame({"mom12_1": lag(21) / lag(252) - 1, "ret60": c[rows] / lag(60) - 1, "rev5": c[rows] / lag(5) - 1})
        mx = np.full(len(rows), -np.inf); m21 = np.full(len(rows), -np.inf)
        for k in range(60):
            j = rows - k; g = j >= stt
            mx[g] = np.maximum(mx[g], c[j[g]])
            if k < 21:
                jj = j - 1; g2 = g & (jj >= stt)
                m21[g2] = np.maximum(m21[g2], c[j[g2]] / c[jj[g2]] - 1)
        cnt = rows - stt + 1
        C["dd60"] = np.where(cnt >= 60, c[rows] / mx - 1, np.nan); C["max21"] = np.where(cnt >= 22, m21, np.nan)
        C["atrp"] = np.log(np.maximum(B.atr_14.to_numpy(float)[rows] / c[rows] * 100, 1e-6)); C["price"] = np.log(np.maximum(c[rows], 1e-6))
        C["dvol"] = np.log(np.maximum(c[rows] * B.avg_vol_20d.to_numpy(float)[rows], 1.0)); del B, c, tk
        rs = np.asarray(st.dense_arr("C:rs"))[rows].astype(float); rs[rs < 0] = np.nan; C["rs"] = rs
        C["row"] = rows; C["day"] = days[day[rows]]; C["y"] = A[rows]
        g = C.groupby("day")
        for k in CONTROLS:
            if k == "rs":
                continue
            lo, hi = g[k].transform(lambda s: s.quantile(0.01)), g[k].transform(lambda s: s.quantile(0.99))
            v = C[k].clip(lo, hi); C[k] = ((v - v.groupby(C.day).transform("mean")) / v.groupby(C.day).transform("std")).astype("float32")
        lo, hi = g.y.transform(lambda s: s.quantile(0.005)), g.y.transform(lambda s: s.quantile(0.995)); C["y"] = C.y.clip(lo, hi)
        _CACHE.update(built=st.built, C=C)
        log(40, f"ფაქტორების ცხრილი მზადაა: {len(C):,} სტრიქონი, {C.day.nunique()} დღე · {time.time() - t0:.0f} წმ")
        return C


def _daily(C, cols, stop):
    out = {}
    for d, g in C.groupby("day", sort=True):
        if stop is not None and stop.is_set():
            raise RuntimeError("cancelled")
        g = g.dropna(subset=cols + ["y"])
        if len(g) < 100 or g.fires.sum() < 3:
            continue
        X = np.c_[np.ones(len(g)), g[cols].to_numpy(float)]
        if np.linalg.matrix_rank(X) < X.shape[1]:
            continue
        b, *_ = np.linalg.lstsq(X, g.y.to_numpy(float), rcond=None); out[d] = b[1:]
    P = pd.DataFrame.from_dict(out, orient="index", columns=cols)
    P.index = P.index.astype(str)
    return P.sort_index()


def check(terms, lo="2004-01-01", hi="2099-12-31", log=lambda p, m: None, stop=None):
    st = Store.get(); C = _controls(st, log)
    R = rows_for(st, terms, lo, hi)
    D = C.copy(); D["fires"] = np.isin(D.row.to_numpy(), R).astype(float)
    n_f = int(D.fires.sum()); log(50, f"კომბინაცია: {len(R):,} მოვლენა, აქედან {n_f:,} ყოველ მე-5 დღეზე (რეგრესიაში)")
    if n_f < 30:
        return {"error": f"ძალიან ცოტა მოვლენაა რეგრესიისთვის ({n_f} ყოველ მე-5 დღეზე; საჭიროა ≥ 30)"}
    res = {"events": int(len(R)), "fires_sampled": n_f, "controls": list(CONTROLS), "windows": {}, "lake_built": st.built}
    for label, cols, p0 in (("alone", ["fires"], 55), ("with_controls", ["fires"] + list(CONTROLS), 75)):
        log(p0, "რეგრესია " + ("მარტო…" if label == "alone" else "9 ფაქტორით…"))
        if label == "with_controls":
            dup = [k for k in CONTROLS if (m_ := D[k].notna().to_numpy()).any() and np.array_equal(D.fires.to_numpy()[m_], D[k].to_numpy()[m_].astype(float))]
            cols = ["fires"] + [k for k in CONTROLS if k not in dup]
            if dup:
                res["note"] = f"კომბინაცია თავად არის ფაქტორი ({', '.join(dup)}) — ის კონტროლიდან ამოვიღე"
        P = _daily(D[["day", "y"] + cols], cols, stop)
        for w, (a, b) in list(WINDOWS.items()) + [("სულ", ("2004-01-02", "2099-12-31"))]:
            p = P[(P.index >= a) & (P.index <= b)]
            m, t = _nw(p.fires.to_numpy()) if len(p) else (None, None)
            res["windows"].setdefault(w, {})[label] = {"coef": None if m is None else round(m, 3), "nw_t": None if t is None else round(t, 2), "days": int(len(p))}
    full = res["windows"]["სულ"]
    a, c = full["alone"].get("coef"), full["with_controls"].get("coef")
    res["absorbed_pct"] = None if not a or c is None or abs(a) < 0.05 else round((1 - c / a) * 100)
    res["label"] = "descriptive — not a verdict (a sealed study decides)"
    log(100, "მზადაა")
    return res
