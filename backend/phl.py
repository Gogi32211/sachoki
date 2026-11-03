"""
backend/phl.py — 🔺P(HL): probability that a real-time CANDIDATE higher low becomes a confirmed HL pivot (and an HL followed by a
HH), from the bar's 3-bar TZ+L sequence. Display / context only: EDGE_PROBABLE_HL_V1 (2026-11-04) = 0/3 NULL — the model calibrates
out of sample (top tercile 46 % → HL vs 23 % bottom) but buying on it does not beat the setup's average.

CANDIDATE_HL at bar t: low[t] <= the lows of t-3..t-1 AND low[t] > the low of the last CONFIRMED Williams 3-3 pivot low
(pivot p is known at p + 3). Key = TZ+L of t-2, t-1, t (e.g. Z2GL46>Z2GL46>T3L34).
Table: data/phl_table.parquet, fitted ONCE on the 20-year Book21 frame 2004-2021-09 (python phl.py build), shrunk to the base with
weight 50 bars. Bars: /api/bar_signals tf=1d → b["phl"] (% HL), b["phl_hh"] (% HL then HH), b["phl_n"] (history bars of the key).
"""
from __future__ import annotations

import os

import numpy as np

_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TABLE = os.path.join(_DIR, "data", "phl_table.parquet")
SHR = 50.0
_T: dict = {}


def _table() -> dict:
    if not _T and os.path.exists(TABLE):
        import pandas as pd
        t = pd.read_parquet(TABLE)
        base = t[t.key == "__BASE__"].iloc[0]
        _T["base"] = (float(base.p_hl), float(base.p_hlhh))
        _T["map"] = {k: (float(a), float(b), int(n)) for k, a, b, n in zip(t.key, t.p_hl, t.p_hlhh, t.n) if k != "__BASE__"}
    return _T


def candidates(high: np.ndarray, low: np.ndarray) -> np.ndarray:
    """Real-time CANDIDATE_HL flags (uses only bars <= t; the production pivot rule, equal lows count)."""
    n = len(low); cand = np.zeros(n, bool); conf = -1.0
    for t in range(n):
        p = t - 3
        if 3 <= p and p + 3 < n and low[p] == low[p - 3:p + 4].min():
            conf = low[p]
        if t >= 3 and conf > 0 and low[t] <= low[t - 3:t].min() and low[t] > conf:
            cand[t] = True
    return cand


def attach_bars(result: list, ticker: str) -> None:
    """Adds phl / phl_hh / phl_n to candidate-HL bars of /api/bar_signals (tf=1d)."""
    T = _table()
    if not T or len(result) < 8:
        return
    hi = np.array([float(b.get("high") or np.nan) for b in result]); lo = np.array([float(b.get("low") or np.nan) for b in result])
    if np.isnan(lo).any():
        return
    cand = candidates(hi, lo)
    tok = [f"{b.get('tz') or ''}{b.get('l_chart') or ''}" for b in result]
    for t in np.flatnonzero(cand):
        if t < 2 or not all(tok[t - 2:t + 1]):
            continue
        k = ">".join(tok[t - 2:t + 1])
        p, q, n = T["map"].get(k, (T["base"][0], T["base"][1], 0))
        result[t]["phl"] = round(p * 100); result[t]["phl_hh"] = round(q * 100); result[t]["phl_n"] = n


def build() -> None:
    """Fit the key → P table on Book21 2004-2021-09 (one-off; ~1 min, ~6 GB)."""
    import sys
    import duckdb
    import pandas as pd
    ro = os.path.join(_DIR, "research_out")
    sys.path.insert(0, os.path.join(ro, "protocol_v2"))
    from book2 import Book21
    from numba import njit

    @njit(cache=False)
    def scan(h, l, starts, ends):
        N = len(h); typ = np.zeros(N, np.int8); htyp = np.zeros(N, np.int8); cand = np.zeros(N, np.bool_); nxt = np.zeros(N, np.int8)
        for s, e in zip(starts, ends):
            pl = -1.0; ph = -1.0
            for i in range(s + 3, e - 3):
                lo_ = True; hi_ = True
                for j in range(i - 3, i + 4):
                    if l[j] < l[i]:
                        lo_ = False
                    if h[j] > h[i]:
                        hi_ = False
                if hi_:
                    if ph > 0:
                        htyp[i] = 2 if h[i] > ph else 1
                    ph = h[i]
                if lo_:
                    if pl > 0:
                        typ[i] = 2 if l[i] > pl else 1
                    pl = l[i]
            last = 0
            for i in range(e - 1, s - 1, -1):
                if htyp[i] > 0:
                    last = htyp[i]
                if typ[i] > 0:
                    nxt[i] = last
            conf = -1.0
            for t in range(s, e):
                p = t - 3
                if p >= s + 3 and p < e - 3:
                    ok = True
                    for j in range(p - 3, p + 4):
                        if l[j] < l[p]:
                            ok = False; break
                    if ok:
                        conf = l[p]
                if t >= s + 3 and conf > 0 and l[t] <= l[t - 1] and l[t] <= l[t - 2] and l[t] <= l[t - 3] and l[t] > conf:
                    cand[t] = True
        return typ, nxt, cand

    bk = Book21(first="2004-01-02", last="2021-09-30"); n = bk.n
    st = np.asarray(bk.starts, np.int64); en = np.r_[st[1:], n].astype(np.int64)
    typ, nxt, cand = scan(bk.h.astype(float), bk.l.astype(float), st, en)
    kd = os.path.join(ro, "rare_seq_v1b", "data")
    c = duckdb.connect()
    c.register("bkx", pd.DataFrame({"sym": bk.B["sym"].to_numpy(), "d": bk.D, "row": np.arange(n)}))
    K = c.execute(f"SELECT b.row, d.key FROM '{kd}/keys.parquet' k JOIN '{kd}/dict_F1.parquet' d ON d.id = k.id1 "
                  f"JOIN bkx b ON b.sym = k.ticker AND b.d = k.date").df()
    r = K.row.to_numpy(np.int64)
    m = bk.ok[r] & cand[r]
    df = pd.DataFrame({"key": K.key.to_numpy()[m], "hl": (typ[r[m]] == 2).astype(float), "hh": ((typ[r[m]] == 2) & (nxt[r[m]] == 2)).astype(float)})
    b1, b2 = df.hl.mean(), df.hh.mean()
    g = df.groupby("key").agg(n=("hl", "size"), hl=("hl", "sum"), hh=("hh", "sum")).reset_index()
    g["p_hl"] = (g.hl + SHR * b1) / (g.n + SHR); g["p_hlhh"] = (g.hh + SHR * b2) / (g.n + SHR)
    out = pd.concat([g[["key", "n", "p_hl", "p_hlhh"]], pd.DataFrame([{"key": "__BASE__", "n": len(df), "p_hl": b1, "p_hlhh": b2}])])
    out.to_parquet(TABLE, index=False)
    print("candidate-HL bars", len(df), "keys", len(g), "base", round(b1, 3), round(b2, 3), "→", TABLE)


if __name__ == "__main__":
    import sys
    if sys.argv[1:] == ["build"]:
        build()
