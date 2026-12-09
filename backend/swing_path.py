"""
backend/swing_path.py — 🛤 PATH: how good the path LL → H1 → HL1 → H2 → HL2 looks, and how often such an LL held (user 2026-12-09:
"superchartze chveneba gvinda namdvilad … tableshic rom chandes"). DESCRIPTION ONLY: the shape predicts how often the LL holds the next
120 bars (LL_HL1_PATH_V1, LL_HL2_PATH_V1, Book21 2004-26), but buying the pullback / the HL does not beat a same-geometry placebo
(BOTTOM_STRUCT_TRADE_V1 0/3, PULLBACK_ENTRY_V1 0/10 after the audit).

Pivots: the app's 3-3 rule (equal values count), known on pivot + 3 — the same scan as research_out/ll_count_turn_v1 (parity with
analyzers/tz_wlnbb/swing_classifier 60/60 tickers). A path starts at an LL that has an earlier HL in the series; HL1 / HL2 are the next
non-equal pivot lows if they are higher lows (EQL is skipped, any LL restarts — the Superchart HL numbering).
  leg 1 good = H1 − LL ≥ 4 ATR14 (Wilder, on the LL bar) and the pullback to HL1 gave back < 50 % of that rally
  leg 2 good = H2 > H1 and the pullback to HL2 gave back < 50 % of the HL1 → H2 rally
P(the LL holds 120 bars), 2004-21 pooled (2004-12 / 2013-21 / 2022-26):
  HL1: leg 1 good 58 % (57 / 58 / 53) · not 31 % (30 / 31 / 26) · all 36 %
  HL2: ✓✓ 74 % (74 / 75 / 73) · ✓✗ 64 % (63 / 65 / 59) · ✗✓ 59 % (57 / 60 / 55) · ✗✗ 39 % (38 / 40 / 34)
Bars (/api/bar_signals 1D): b["spath"] = {"ev": "hl1"|"hl2"|"brk", "s1", "s2", "p", "r1", "pb1", "r2", "pb2", "ll", "hl1", "hl2"} on
the bar the event becomes known (pivot + 3; "brk" = the first bar trading below the LL after the HL1).
HH side (↓, 2026-12-09, HH_LH_PATH_V1): b["spath_t"] = {"ev": "lh1"|"lh2"|"brk_t", …} for HH → L1 → LH1 → L2 → LH2 — see
top_path_events below; Ultra r["spath_t"].
Store: data/swing_path.parquet — every ticker's current path at the last 1D bar (Ultra filters): python swing_path.py build.
"""
from __future__ import annotations

import json
import os
import sys
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
STORE = os.path.join(ROOT, "data", "swing_path.parquet")
META = os.path.join(ROOT, "data", "swing_path.meta.json")
LOOK = 2500                      # = struct_signals.LOOK (the whole Studio 1D history the Superchart shows)
OPEN = 120                       # the measured horizon: a path is "open" in the Ultra table for 120 bars after its HL

P_HL1 = {True: 58, False: 31}
P_HL2 = {(True, True): 74, (True, False): 64, (False, True): 59, (False, False): 39}
ERAS_HL1 = {True: "57 / 58 / 53", False: "30 / 31 / 26"}
ERAS_HL2 = {(True, True): "74 / 75 / 73", (True, False): "63 / 65 / 59", (False, True): "57 / 60 / 55", (False, False): "38 / 40 / 34"}


def wilder_atr(h: np.ndarray, l: np.ndarray, c: np.ndarray, n: int = 14) -> np.ndarray:
    m = len(c); out = np.full(m, np.nan)
    if m < n:
        return out
    pc = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    out[n - 1] = tr[:n].mean()
    for i in range(n, m):
        out[i] = (out[i - 1] * (n - 1) + tr[i]) / n
    return out


def path_events(h: np.ndarray, l: np.ndarray, c: np.ndarray) -> tuple[dict, dict | None]:
    """({confirmation bar: event dict}, the path open at the last bar or None). Uses only bars ≤ each event's bar."""
    n = len(h)
    ev: dict = {}
    if n < 20 or not (np.isfinite(h).all() and np.isfinite(l).all()):
        return ev, None
    atr = wilder_atr(h, l, c)
    pl = -1.0; run = -1; cur = None
    for cb in range(6, n):
        if cur is not None and cur["stage"] >= 1 and not cur["broken"] and l[cb] < cur["low"]:
            cur["broken"] = True
            ev[cb] = {"ev": "brk", "s1": cur["s1"], "s2": cur.get("s2"), "ll": cur["ll"]}
        i = cb - 3
        if l[i] != l[i - 3:i + 4].min():
            continue
        p = float(l[i])
        if pl > 0:
            if p > pl:
                mm = run; run = 0
                if cur is not None and not cur["broken"] and cur["stage"] < 2:
                    if cur["stage"] == 0:
                        a = cur["ll"]
                        if i - a < 2:
                            cur = None
                        else:
                            k = a + 1 + int(np.argmax(h[a + 1:i])); rally = h[k] - cur["low"]
                            pb1 = (h[k] - p) / rally if rally > 0 else np.nan
                            s1 = bool(rally >= 4 * cur["atr"] and pb1 < 0.5)
                            cur.update(stage=1, h1=float(h[k]), q1=i, q1low=p, s1=s1, r1=rally / cur["atr"], pb1=pb1, conf=cb)
                            ev[cb] = {"ev": "hl1", "s1": s1, "p": P_HL1[s1], "r1": round(float(rally / cur["atr"]), 1),
                                      "pb1": round(float(pb1) * 100), "ll": a, "hl1": i}
                    else:
                        b = cur["q1"]
                        if i - b < 2:
                            cur["stage"] = 3                 # too short to measure (excluded in the study)
                        else:
                            k = b + 1 + int(np.argmax(h[b + 1:i])); r2 = h[k] - cur["q1low"]
                            pb2 = (h[k] - p) / r2 if r2 > 0 else np.nan
                            s2 = bool(h[k] > cur["h1"] and pb2 < 0.5)
                            cur.update(stage=2, s2=s2, conf=cb, q2=i)
                            ev[cb] = {"ev": "hl2", "s1": cur["s1"], "s2": s2, "p": P_HL2[(cur["s1"], s2)],
                                      "r1": round(float(cur["r1"]), 1), "pb1": round(float(cur["pb1"]) * 100),
                                      "r2": round(float(r2 / cur["atr"]), 1), "pb2": round(float(pb2) * 100),
                                      "hh": bool(h[k] > cur["h1"]), "ll": cur["ll"], "hl1": b, "hl2": i}
            elif p < pl:
                if run >= 0:
                    run += 1; mm = run
                else:
                    mm = -1
                cur = ({"ll": i, "low": p, "atr": float(atr[i]), "stage": 0, "broken": False}
                       if mm >= 1 and np.isfinite(atr[i]) and atr[i] > 0 else None)
        pl = p
    state = None
    if cur is not None and cur["stage"] in (1, 2) and not cur["broken"]:
        s2 = cur.get("s2") if cur["stage"] == 2 else None
        state = {"st": cur["stage"], "s1": cur["s1"], "s2": s2,
                 "p": P_HL2[(cur["s1"], s2)] if cur["stage"] == 2 else P_HL1[cur["s1"]],
                 "conf": cur["conf"], "ll": cur["ll"], "age": n - 1 - cur["conf"]}
    return ev, state


# ── top side (user 2026-12-09 "imave striqonshi gaakete ↓ nishnit"): HH → L1 → LH1 → L2 → LH2, HH_LH_PATH_V1 ───────────────────
# leg 1 top-like = the bounce to LH1 gave back < 55.4 % of the HH → L1 drop and LH1 sits ≥ 1.714 ATR (on the HH bar) under the HH
# leg 2 top-like = the bounce to LH2 gave back < 56.1 % of the LH1 → L2 drop and LH2 comes ≥ 23 bars after the HH
# (thresholds = the 2004-12 terciles that selected the profile; read on 2013-21 / 2022-26). P(the HH is not exceeded 120 bars):
#   LH1: leg 1 ✓ 48 % (49 / 47 / 50) · ✗ 22 % (23 / 21 / 24) · all 29 %
#   LH2: ✓✓ 74 % (74 / 74 / 70) · ✓✗ 55 % (57 / 53 / 56) · ✗✓ 58 % (58 / 57 / 56) · ✗✗ 32 % (33 / 31 / 34)
# Book60 A2 after a top-like path ≈ 0 (+0.1 / −0.3 / −0.5): the HH holding is not the stock lagging — description only.
T_B1, T_BELOW, T_B2, T_BARS = 0.554, 1.714, 0.561, 23
P_LH1 = {True: 48, False: 22}
P_LH2 = {(True, True): 74, (True, False): 55, (False, True): 58, (False, False): 32}


def top_path_events(h: np.ndarray, l: np.ndarray, c: np.ndarray) -> tuple[dict, dict | None]:
    """({confirmation bar: event dict}, the top path open at the last bar or None). App high-pivot rule: a bar that is both the
    window high and the window low (with an earlier pivot low) counts as a low — no high chip (research_out/hh_count_turn_v1)."""
    n = len(h)
    ev: dict = {}
    if n < 20 or not (np.isfinite(h).all() and np.isfinite(l).all()):
        return ev, None
    atr = wilder_atr(h, l, c)
    ph = -1.0; pl = -1.0; run = -1; cur = None
    for cb in range(6, n):
        if cur is not None and cur["stage"] >= 1 and not cur["broken"] and h[cb] > cur["high"]:
            cur["broken"] = True
            ev[cb] = {"ev": "brk_t", "s1": cur["s1"], "s2": cur.get("s2"), "hh": cur["hh"]}
        i = cb - 3
        ish = h[i] == h[i - 3:i + 4].max(); isl = l[i] == l[i - 3:i + 4].min()
        if ish and isl and pl > 0:
            ph = float(h[i])
        elif ish:
            p = float(h[i])
            if ph > 0:
                if p > ph:
                    if run >= 0:
                        run += 1; mm = run
                    else:
                        mm = -1
                    cur = ({"hh": i, "high": p, "atr": float(atr[i]), "stage": 0, "broken": False}
                           if mm >= 1 and np.isfinite(atr[i]) and atr[i] > 0 else None)
                elif p < ph:
                    run = 0
                    if cur is not None and not cur["broken"] and cur["stage"] < 2:
                        if cur["stage"] == 0:
                            a = cur["hh"]
                            if i - a < 2:
                                cur = None
                            else:
                                k = a + 1 + int(np.argmin(l[a + 1:i])); drop = cur["high"] - l[k]
                                b1 = (p - l[k]) / drop if drop > 0 else np.nan
                                below = (cur["high"] - p) / cur["atr"]
                                s1 = bool(b1 < T_B1 and below >= T_BELOW)
                                cur.update(stage=1, q1=i, q1high=p, s1=s1, d1=drop / cur["atr"], b1=b1, below=below, conf=cb)
                                ev[cb] = {"ev": "lh1", "s1": s1, "p": P_LH1[s1], "d1": round(float(drop / cur["atr"]), 1),
                                          "b1": round(float(b1) * 100), "bl": round(float(below), 1), "hh": a, "lh1": i}
                        else:
                            b = cur["q1"]
                            if i - b < 2:
                                cur["stage"] = 3
                            else:
                                k = b + 1 + int(np.argmin(l[b + 1:i])); d2 = cur["q1high"] - l[k]
                                b2 = (p - l[k]) / d2 if d2 > 0 else np.nan
                                bars = i - cur["hh"]
                                s2 = bool(b2 < T_B2 and bars >= T_BARS)
                                cur.update(stage=2, s2=s2, conf=cb)
                                ev[cb] = {"ev": "lh2", "s1": cur["s1"], "s2": s2, "p": P_LH2[(cur["s1"], s2)],
                                          "d1": round(float(cur["d1"]), 1), "b1": round(float(cur["b1"]) * 100), "bl": round(float(cur["below"]), 1),
                                          "b2": round(float(b2) * 100), "bars": int(bars), "hh": cur["hh"], "lh1": b, "lh2": i}
            ph = p
        if isl:
            pl = float(l[i])
    state = None
    if cur is not None and cur["stage"] in (1, 2) and not cur["broken"]:
        s2 = cur.get("s2") if cur["stage"] == 2 else None
        state = {"st": cur["stage"], "s1": cur["s1"], "s2": s2,
                 "p": P_LH2[(cur["s1"], s2)] if cur["stage"] == 2 else P_LH1[cur["s1"]],
                 "conf": cur["conf"], "hh": cur["hh"], "age": n - 1 - cur["conf"]}
    return ev, state


def chip(e: dict) -> str:
    """Superchart / CSV text of an event: 🛤1✓58 · 🛤✓✗64 · 🛤✗LL · 🛤↓1✓48 · 🛤↓✓✓74 · 🛤✗HH."""
    m = lambda x: "✓" if x else "✗"  # noqa: E731
    return {"hl1": lambda: f"🛤1{m(e['s1'])}{e.get('p')}", "hl2": lambda: f"🛤{m(e['s1'])}{m(e.get('s2'))}{e.get('p')}",
            "brk": lambda: "🛤✗LL", "lh1": lambda: f"🛤↓1{m(e['s1'])}{e.get('p')}",
            "lh2": lambda: f"🛤↓{m(e['s1'])}{m(e.get('s2'))}{e.get('p')}", "brk_t": lambda: "🛤✗HH"}[e["ev"]]()


def attach_bars(result: list, ticker: str = "") -> None:
    """/api/bar_signals tf=1d: b["spath"] (LL side) and b["spath_t"] (HH side, ↓) on the bars where a path event becomes known."""
    if not result or len(result) < 20:
        return
    try:
        h = np.array([float(b.get("high")) for b in result]); l = np.array([float(b.get("low")) for b in result])
        c = np.array([float(b.get("close")) for b in result])
    except (TypeError, ValueError):
        return
    d = [str(b.get("date"))[:10] for b in result]
    for field, (ev, _), keys in (("spath", path_events(h, l, c), ("ll", "hl1", "hl2")),
                                 ("spath_t", top_path_events(h, l, c), ("hh", "lh1", "lh2"))):
        for k, e in ev.items():
            e = dict(e)
            for key in keys:
                if key in e:
                    e[key] = d[e[key]]
            result[k][field] = e


# ── nightly store → Ultra ───────────────────────────────────────────────────────────────────────────────────────────────────
COLS = ["ticker", "bar", "st", "s1", "s2", "p", "conf", "ll", "age", "t_st", "t_s1", "t_s2", "t_p", "t_conf", "t_hh", "t_age"]


def build() -> None:
    import pandas as pd
    sys.path.insert(0, HERE)
    from ai_journal.spike_zones import _load
    t0 = time.time()
    G = _load("1d", None, LOOK).sort_values(["ticker", "date"]).reset_index(drop=True)
    G["date"] = G["date"].astype(str).str[:10]
    last_bar = str(G["date"].max())
    rows = []
    for tk, idx in G.groupby("ticker", sort=False).indices.items():
        g = G.iloc[idx]
        d = g["date"].tolist()
        h, l, c = g["high"].to_numpy(float), g["low"].to_numpy(float), g["close"].to_numpy(float)
        _, st = path_events(h, l, c)
        _, tt = top_path_events(h, l, c)
        st = st if st is not None and st["age"] <= OPEN else None
        tt = tt if tt is not None and tt["age"] <= OPEN else None
        if st is None and tt is None:
            continue
        b = (None,) * 7 if st is None else (st["st"], bool(st["s1"]), None if st["s2"] is None else bool(st["s2"]), int(st["p"]),
                                           d[st["conf"]], d[st["ll"]], int(st["age"]))
        t = (None,) * 7 if tt is None else (tt["st"], bool(tt["s1"]), None if tt["s2"] is None else bool(tt["s2"]), int(tt["p"]),
                                           d[tt["conf"]], d[tt["hh"]], int(tt["age"]))
        rows.append((tk, d[-1], *b, *t))
    out = pd.DataFrame(rows, columns=COLS)
    for k in ("st", "t_st", "p", "t_p", "age", "t_age"):
        out[k] = out[k].astype("Int32")
    n_tk = G["ticker"].nunique()
    if n_tk < 1000:
        raise SystemExit(f"swing path store: only {n_tk} tickers — not replacing the store")
    tmp = STORE + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, STORE)
    now = out[out.bar == last_bar]
    meta = {"last_bar": last_bar, "tickers": int(n_tk), "open_paths": int(out.st.notna().sum()), "open_top_paths": int(out.t_st.notna().sum()),
            "built": time.strftime("%Y-%m-%d %H:%M"), "secs": round(time.time() - t0),
            "now": {"hl1_good": int(((now.st == 1) & (now.s1 == True)).sum()), "hl1_not": int(((now.st == 1) & (now.s1 == False)).sum()),  # noqa: E712
                    "hl2_both": int(((now.st == 2) & (now.s1 == True) & (now.s2 == True)).sum()), "hl2_any": int((now.st == 2).sum()),  # noqa: E712
                    "lh1_good": int(((now.t_st == 1) & (now.t_s1 == True)).sum()), "lh2_both": int(((now.t_st == 2) & (now.t_s1 == True) & (now.t_s2 == True)).sum()),  # noqa: E712
                    "lh2_any": int((now.t_st == 2).sum())}}
    with open(META + ".tmp", "w") as f:
        json.dump(meta, f)
    os.replace(META + ".tmp", META)
    print(f"swing path store: {n_tk:,} tickers · {meta['open_paths']:,} open LL paths · {meta['open_top_paths']:,} open HH paths at {last_bar} "
          f"· {meta['now']} · {meta['secs']}s")


_LATEST: list = [0.0, {}, ""]


def latest_map(ttl: int = 1800) -> tuple[dict, str]:
    if _LATEST[1] and time.time() - _LATEST[0] < ttl:
        return _LATEST[1], _LATEST[2]
    m, last = {}, ""
    try:
        if os.path.exists(STORE):
            import duckdb
            with duckdb.connect() as con:            # own connection, never the shared default
                df = con.execute(f"SELECT * FROM '{STORE}'").df()
            import pandas as pd
            na = lambda x: x is None or bool(pd.isna(x))  # noqa: E731 — the store uses nullable Int32 / boolean columns
            has_t = "t_st" in df.columns
            for r in df.itertuples(index=False):
                e = {"bar": r.bar}
                if not na(r.st):
                    e["b"] = {"st": int(r.st), "s1": bool(r.s1), "s2": None if na(r.s2) else bool(r.s2),
                              "p": int(r.p), "conf": r.conf, "ll": r.ll, "age": int(r.age)}
                if has_t and not na(r.t_st):
                    e["t"] = {"st": int(r.t_st), "s1": bool(r.t_s1), "s2": None if na(r.t_s2) else bool(r.t_s2),
                              "p": int(r.t_p), "conf": r.t_conf, "hh": r.t_hh, "age": int(r.t_age)}
                m[str(r.ticker).upper()] = e
            with open(META) as f:
                last = json.load(f).get("last_bar") or ""
    except Exception:
        import logging
        logging.getLogger(__name__).warning("swing path store read failed", exc_info=True)
    _LATEST[0], _LATEST[1], _LATEST[2] = time.time(), m, last
    return m, last


def attach_latest(results: list) -> list:
    """Ultra rows: r["spath"] (LL side) / r["spath_t"] (HH side) = the paths open at the store's last bar (≤ 120 bars after their HL /
    LH), only when the row's scan date is that bar — an older scan date gets nothing (no back-filled history)."""
    m, last = latest_map()
    if not m:
        return results
    for r in results:
        sd = str(r.get("scan_date") or r.get("vol15_date") or "")[:10] or last
        e = m.get((r.get("ticker") or "").upper())
        if e and sd == e["bar"]:
            if "b" in e:
                r["spath"] = e["b"]
            if "t" in e:
                r["spath_t"] = e["t"]
    return results


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        build()
    else:
        print(__doc__)
