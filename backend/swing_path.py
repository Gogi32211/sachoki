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


def chip(e: dict) -> str:
    """Superchart / CSV text of an event: 🛤1✓58 · 🛤✓✗64 · 🛤✗ (LL broke)."""
    if e["ev"] == "hl1":
        return f"🛤1{'✓' if e['s1'] else '✗'}{e['p']}"
    if e["ev"] == "hl2":
        return f"🛤{'✓' if e['s1'] else '✗'}{'✓' if e['s2'] else '✗'}{e['p']}"
    return "🛤✗LL"


def attach_bars(result: list, ticker: str = "") -> None:
    """/api/bar_signals tf=1d: b["spath"] on the bars where a path event becomes known."""
    if not result or len(result) < 20:
        return
    try:
        h = np.array([float(b.get("high")) for b in result]); l = np.array([float(b.get("low")) for b in result])
        c = np.array([float(b.get("close")) for b in result])
    except (TypeError, ValueError):
        return
    ev, _ = path_events(h, l, c)
    d = [str(b.get("date"))[:10] for b in result]
    for k, e in ev.items():
        e = dict(e)
        for key in ("ll", "hl1", "hl2"):
            if key in e:
                e[key] = d[e[key]]
        result[k]["spath"] = e


# ── nightly store → Ultra ───────────────────────────────────────────────────────────────────────────────────────────────────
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
        _, st = path_events(g["high"].to_numpy(float), g["low"].to_numpy(float), g["close"].to_numpy(float))
        if st is None or st["age"] > OPEN:
            continue
        rows.append((tk, d[-1], st["st"], bool(st["s1"]), None if st["s2"] is None else bool(st["s2"]), int(st["p"]),
                     d[st["conf"]], d[st["ll"]], int(st["age"])))
    out = pd.DataFrame(rows, columns=["ticker", "bar", "st", "s1", "s2", "p", "conf", "ll", "age"])
    n_tk = G["ticker"].nunique()
    if n_tk < 1000:
        raise SystemExit(f"swing path store: only {n_tk} tickers — not replacing the store")
    tmp = STORE + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, STORE)
    now = out[out.bar == last_bar]
    meta = {"last_bar": last_bar, "tickers": int(n_tk), "open_paths": int(len(out)), "built": time.strftime("%Y-%m-%d %H:%M"),
            "secs": round(time.time() - t0),
            "now": {"hl1_good": int(((now.st == 1) & now.s1).sum()), "hl1_not": int(((now.st == 1) & ~now.s1).sum()),
                    "hl2_both": int(((now.st == 2) & now.s1 & (now.s2 == True)).sum()),  # noqa: E712
                    "hl2_any": int((now.st == 2).sum())}}
    with open(META + ".tmp", "w") as f:
        json.dump(meta, f)
    os.replace(META + ".tmp", META)
    print(f"swing path store: {n_tk:,} tickers · {len(out):,} open paths at {last_bar} · {meta['now']} · {meta['secs']}s")


_LATEST: list = [0.0, {}, ""]


def latest_map(ttl: int = 1800) -> tuple[dict, str]:
    if _LATEST[1] and time.time() - _LATEST[0] < ttl:
        return _LATEST[1], _LATEST[2]
    m, last = {}, ""
    try:
        if os.path.exists(STORE):
            import duckdb
            with duckdb.connect() as con:            # own connection, never the shared default
                for tk, bar, st, s1, s2, p, conf, ll, age in con.execute(f"SELECT * FROM '{STORE}'").fetchall():
                    m[str(tk).upper()] = {"st": int(st), "s1": bool(s1), "s2": None if s2 is None else bool(s2), "p": int(p),
                                          "conf": conf, "ll": ll, "age": int(age), "bar": bar}
            with open(META) as f:
                last = json.load(f).get("last_bar") or ""
    except Exception:
        pass
    _LATEST[0], _LATEST[1], _LATEST[2] = time.time(), m, last
    return m, last


def attach_latest(results: list) -> list:
    """Ultra rows: r["spath"] = the path open at the store's last bar (≤ 120 bars after its HL), only when the row's scan date is
    that bar — an older scan date gets nothing (no back-filled history)."""
    m, last = latest_map()
    if not m:
        return results
    for r in results:
        sd = str(r.get("scan_date") or r.get("vol15_date") or "")[:10] or last
        e = m.get((r.get("ticker") or "").upper())
        if e and sd == e["bar"]:
            r["spath"] = {k: e[k] for k in ("st", "s1", "s2", "p", "conf", "ll", "age")}
    return results


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        build()
    else:
        print(__doc__)
