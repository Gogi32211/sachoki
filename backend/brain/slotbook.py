"""brain/slotbook.py — 🌡 SLOTS paper book (2026-12-14, user "ki, daamate mesame wigni").

📘 STRICT's own trades with the vol-target slot limit applied — a third PAPER book beside STRICT / FULL. Nothing else in the Brain
reads it and it changes no decision: STRICT and FULL stay exactly as they are.

  rule    REGIME_EXPO_V1 (seal 5f23e076021c7a71), R2: limit(d) = round(10 × clip(16 % / SPY 20-day realised vol at the close of d−1,
          0.3, 1)). 2004-21 it was BETTER (Sharpe 44/50, maxDD −68→−43 / −50→−31), 2022-26 worse (14/50, missed the April-2025
          rebound). Forward VOLTGT_FWD_V1 is read 2028-02-07; this book is the live paper view of the same rule until then.
  start   a clone of STRICT at the close of the start session (same positions, same cash).
  day d   1) STRICT exits dated before d are mirrored (same price);
          2) more open positions than limit(d) → the excess is sold at d's OPEN, in a fixed pseudo-random order (hash of
             ticker + date), like the study's engine;
          3) STRICT exits dated d are mirrored (same price);
          4) STRICT fills dated d are copied (same shares, same entry) while open positions < limit(d); the rest are skipped;
          5) mark to market at d's close.
  money   STRICT's accounting: pnl = (exit − entry) × shares, no extra costs; equity = cash + open positions at the last close.
Prices come only from COMPLETE daily bars in the 1D store (read-only), sessions up to the last complete US session; the run is
idempotent (it resumes after the last processed session). State: brain/book_slots.json. No broker, no real money.
"""
from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(HERE, "book_slots.json")
STRICT = os.path.join(HERE, "book.json")
STUDY = "REGIME_EXPO_V1 5f23e076021c7a71"
FORWARD = "VOLTGT_FWD_V1, read 2028-02-07"


def _key(t: str, opened: str) -> str:
    return f"{t}|{str(opened)[:10]}"


def _load() -> dict | None:
    if os.path.exists(STATE):
        with open(STATE) as f:
            return json.load(f)
    return None


def _save(st: dict) -> None:
    tmp = STATE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(st, f, indent=1, default=str)
    os.replace(tmp, STATE)


def _strict() -> tuple[dict, list]:
    """STRICT ledger as rows: every filled position ever taken, open or closed (exit_day = the bar the exit happened on)."""
    with open(STRICT) as f:
        doc = json.load(f)
    rows = []
    for p in doc.get("positions", []):
        if not p.get("filled", True) or not p.get("shares") or not p.get("entry"):
            continue
        rows.append({"ticker": p["ticker"], "opened": str(p.get("opened", ""))[:10], "entry": float(p["entry"]), "shares": float(p["shares"]),
                     "edge": p.get("edge_title") or p.get("edge"), "exit_day": None, "exit": None, "why": None})
    for c in doc.get("closed", []):
        if not c.get("shares") or not c.get("entry") or c.get("exit") is None:
            continue
        rows.append({"ticker": c["ticker"], "opened": str(c.get("opened", ""))[:10], "entry": float(c["entry"]), "shares": float(c["shares"]),
                     "edge": c.get("edge_title") or c.get("edge"), "exit_day": str(c.get("exit_date") or c.get("closed") or "")[:10],
                     "exit": float(c["exit"]), "why": c.get("reason")})
    return doc, rows


def _bars(tickers: list, lo: str) -> dict:
    """{(ticker, d): (open, close)} from the 1D store (read-only), d >= lo."""
    import duckdb
    from studio.db import tf_db_path
    tk = sorted({t for t in tickers if t})
    if not tk:
        return {}
    con = duckdb.connect(tf_db_path("1d"), read_only=True)
    try:
        ph = ",".join("?" * len(tk))
        rows = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, any_value(open) o, any_value(close) c FROM bars
                               WHERE ticker IN ({ph}) AND CAST(date AS VARCHAR)[:10] >= ? GROUP BY 1, 2""", tk + [lo]).fetchall()
    finally:
        con.close()
    return {(t, d): (float(o) if o is not None else None, float(c) if c is not None else None) for t, d, o, c in rows}


def _expected() -> str:
    """The last complete US session (New York date), as live.preflight() defines it."""
    import datetime as _dt
    from zoneinfo import ZoneInfo
    from .heartbeat import last_session_before
    return last_session_before(_dt.datetime.now(ZoneInfo("America/New_York")).date()).isoformat()


def _limit(spy_closes: list) -> tuple[int | None, float | None]:
    """Slot limit from the 21 SPY closes ending at the previous session (20 log returns, ddof 1) — policy.vol_target_shadow()."""
    from .policy import SLOTS, VT_TARGET, VT_FLOOR
    c = np.array(spy_closes[-21:], float)
    if len(c) < 21 or not np.all(np.isfinite(c)) or np.any(c <= 0):
        return None, None
    rv = float(np.std(np.diff(np.log(c)), ddof=1) * np.sqrt(252))
    return int(round(SLOTS * min(max(VT_TARGET / max(rv, 1e-9), VT_FLOOR), 1.0))), rv


def _strict_equity(doc: dict, rows: list, d: str, px: dict) -> float:
    """STRICT mark-to-market equity at the close of d, replayed from its ledger (the same marks as this book)."""
    eq = float(doc.get("starting_capital", 10000.0))
    for r in rows:
        if r["opened"] > d:
            continue
        if r["exit_day"] and r["exit_day"] <= d:
            eq += (r["exit"] - r["entry"]) * r["shares"]
        else:
            c = px.get(r["ticker"])
            if c:
                eq += (c - r["entry"]) * r["shares"]
    return eq


def update(apply: bool = True, start: str | None = None) -> dict:
    """Book every complete session after the last processed one (first call: clone STRICT at the last complete session, or at
    `start` — used only for dry-run checks of the mechanics). apply=False computes without saving."""
    doc, rows = _strict()
    by_key = {_key(r["ticker"], r["opened"]): r for r in rows}
    expected = _expected()
    st = _load()
    lo = "2026-10-01" if st is None else st["start"]
    lo_bars = (np.datetime64(lo) - np.timedelta64(60, "D")).astype(str)
    B = _bars(["SPY"] + [r["ticker"] for r in rows], lo_bars)
    days = sorted(d for (t, d) in B if t == "SPY" and d <= expected)
    if not days:
        return {"status": "no SPY bars up to the last complete session", "expected": expected}
    spy = {d: B[("SPY", d)][1] for d in days}
    last_px: dict = {}                                                    # latest known close per ticker while walking the days

    def marks(upto: str) -> dict:
        out = {}
        for (t, d), (_, c) in B.items():
            if d <= upto and c and (t not in out or d > out[t][0]):
                out[t] = (d, c)
        return {t: v[1] for t, v in out.items()}

    log: list = []
    if st is None:                                                        # ── clone STRICT at the close of the start session
        s0 = start if (start and start in days) else days[-1]; px0 = marks(s0)
        cash = float(doc.get("starting_capital", 10000.0)); opn = {}
        for r in rows:
            if r["opened"] > s0:
                continue
            if r["exit_day"] and r["exit_day"] <= s0:
                cash += (r["exit"] - r["entry"]) * r["shares"]
            else:
                cash -= r["entry"] * r["shares"]
                opn[r["ticker"]] = {"key": _key(r["ticker"], r["opened"]), "opened": r["opened"], "entry": r["entry"], "shares": r["shares"],
                                    "edge": r["edge"], "last_close": px0.get(r["ticker"], r["entry"])}
        eq0 = cash + sum(p["shares"] * p["last_close"] for p in opn.values())
        st = {"start": s0, "last_day": s0, "cash": round(cash, 4), "equity0": round(eq0, 2), "open": opn, "closed": [], "trimmed": [],
              "skipped": [], "handled": sorted(_key(r["ticker"], r["opened"]) for r in rows if r["opened"] <= s0),
              "curve": [{"d": s0, "equity": round(eq0, 2), "strict": round(eq0, 2), "n_open": len(opn), "limit": None, "rv20": None, "spy": spy[s0]}],
              "created": datetime.now().isoformat(timespec="seconds"), "study": STUDY, "forward": FORWARD}
        log.append(f"{s0} cloned STRICT: {len(opn)} open, equity {eq0:.2f}")
    handled = set(st.get("handled", []))
    todo = [d for d in days if d > st["last_day"]]

    def close(t: str, px: float, d: str, why: str) -> None:
        p = st["open"].pop(t)
        st["cash"] += p["shares"] * px
        st["closed"].append({"ticker": t, "opened": p["opened"], "entry": p["entry"], "shares": p["shares"], "exit": round(px, 4), "exit_day": d,
                             "pnl": round((px - p["entry"]) * p["shares"], 2), "ret_pct": round((px / p["entry"] - 1) * 100, 2), "why": why})
        log.append(f"{d} SELL {t} @ {px:.2f} ({why})")

    def mirror_exits(d: str, strictly_before: bool) -> None:
        for t in list(st["open"]):
            r = by_key.get(st["open"][t]["key"])
            if r and r["exit_day"] and (r["exit_day"] < d if strictly_before else r["exit_day"] <= d):
                close(t, r["exit"], r["exit_day"], f"STRICT: {r['why'] or 'exit'}")

    for d in todo:
        i = days.index(d)
        L, rv = _limit([spy[x] for x in days[:i]])                       # closes up to d−1
        for t, p in st["open"].items():                                   # split adjustments made in STRICT (same value, new shares)
            r = by_key.get(p["key"])
            if r and (r["shares"] != p["shares"] or r["entry"] != p["entry"]) and \
                    abs(r["shares"] * r["entry"] - p["shares"] * p["entry"]) <= 0.02 * p["shares"] * p["entry"]:
                p["shares"], p["entry"] = r["shares"], r["entry"]
        mirror_exits(d, strictly_before=True)
        if L is not None and len(st["open"]) > L:                         # ── trim the excess at the open, fixed pseudo-random order
            n_ex = len(st["open"]) - L
            for t in sorted(st["open"], key=lambda x: hashlib.sha256(f"{x}|{d}".encode()).hexdigest()):
                if n_ex <= 0:
                    break
                o = (B.get((t, d)) or (None, None))[0]
                if not o or o <= 0:
                    continue
                p = st["open"][t]
                st["trimmed"].append({"ticker": t, "d": d, "px": round(o, 4), "shares": p["shares"], "entry": p["entry"], "key": p["key"],
                                      "limit": L, "rv20": round(rv, 4)})
                close(t, o, d, f"limit {L}/10 (SPY vol {rv * 100:.1f} %)"); n_ex -= 1
        mirror_exits(d, strictly_before=False)
        for r in rows:                                                    # ── copy STRICT fills while there is room
            k = _key(r["ticker"], r["opened"])
            if k in handled or r["opened"] > d or r["opened"] <= st["start"]:
                continue
            handled.add(k)
            if L is None or len(st["open"]) < L:
                st["cash"] -= r["entry"] * r["shares"]
                st["open"][r["ticker"]] = {"key": k, "opened": r["opened"], "entry": r["entry"], "shares": r["shares"], "edge": r["edge"],
                                           "last_close": r["entry"]}
                log.append(f"{d} BUY {r['ticker']} @ {r['entry']:.2f} (STRICT fill {r['opened']})")
            else:
                st["skipped"].append({"ticker": r["ticker"], "opened": r["opened"], "entry": r["entry"], "shares": r["shares"], "key": k,
                                      "limit": L, "rv20": round(rv, 4), "edge": r["edge"]})
                log.append(f"{d} SKIP {r['ticker']} (limit {L}/10, open {len(st['open'])})")
        mirror_exits(d, strictly_before=False)                            # a fill that STRICT also closed by d
        px = marks(d)
        for t, p in st["open"].items():
            if px.get(t):
                p["last_close"] = px[t]
        eq = st["cash"] + sum(p["shares"] * p["last_close"] for p in st["open"].values())
        st["curve"].append({"d": d, "equity": round(eq, 2), "strict": round(_strict_equity(doc, rows, d, px), 2), "n_open": len(st["open"]),
                            "limit": L, "rv20": round(rv, 4) if rv is not None else None, "spy": spy[d]})
        st["last_day"] = d
    st["handled"] = sorted(handled); st["cash"] = round(st["cash"], 4)
    if apply:
        _save(st)
    c = st["curve"][-1]
    return {"status": "booked" if todo else ("created" if log else "up to date"), "days": todo, "log": log[-60:], "last_day": st["last_day"],
            "open": len(st["open"]), "equity": c["equity"], "strict": c["strict"], "applied": bool(apply)}


def overview() -> dict:
    """Dashboard card: this book vs STRICT since the start, the current limit, what the limit sold / skipped and what those did after."""
    st = _load()
    if st is None:
        return {"start": None, "study": STUDY, "forward": FORWARD}
    _, rows = _strict(); by_key = {_key(r["ticker"], r["opened"]): r for r in rows}
    c0, c1 = st["curve"][0], st["curve"][-1]
    out = {"start": st["start"], "last_day": st["last_day"], "study": STUDY, "forward": FORWARD,
           "equity": c1["equity"], "strict": c1["strict"], "equity0": st["equity0"],
           "ret_pct": round((c1["equity"] / st["equity0"] - 1) * 100, 2), "strict_ret_pct": round((c1["strict"] / c0["strict"] - 1) * 100, 2),
           "spy_ret_pct": round((c1["spy"] / c0["spy"] - 1) * 100, 2) if c0.get("spy") and c1.get("spy") else None,
           "diff_dollars": round(c1["equity"] - c1["strict"], 2), "n_open": len(st["open"]), "last_limit": c1.get("limit"),
           "min_limit": min([r["limit"] for r in st["curve"] if r.get("limit") is not None] or [None], default=None) if len(st["curve"]) > 1 else None,
           "days": len(st["curve"]) - 1, "n_trimmed": len(st["trimmed"]), "n_skipped": len(st["skipped"]),
           "curve": [{"d": r["d"], "slots": round(r["equity"] / st["equity0"] * 100, 2), "strict": round(r["strict"] / c0["strict"] * 100, 2),
                      "limit": r.get("limit"), "n_open": r.get("n_open")} for r in st["curve"]]}
    out["diff_pp"] = round(out["ret_pct"] - out["strict_ret_pct"], 2)
    try:                                                                   # the limit the NEXT session will use (latest close)
        from .policy import vol_target_shadow
        v = vol_target_shadow()
        if not v.get("error"):
            out["next_limit"] = {"slots": v["slots"], "rv20": v["rv20"], "as_of": v["as_of"]}
    except Exception:
        pass
    last = {}
    try:
        B = _bars([x["ticker"] for x in st["trimmed"] + st["skipped"]] + list(st["open"]), st["start"])
        for (t, d), (_, c) in B.items():
            if c and (t not in last or d > last[t][0]):
                last[t] = (d, c)
    except Exception:
        pass

    def after(item: dict, ref: float) -> dict:
        """What STRICT made on this position after the limit removed / skipped it (+ = the limit cost money)."""
        r = by_key.get(item.get("key") or _key(item["ticker"], item.get("opened", "")))
        end = r["exit"] if r and r["exit_day"] else (last.get(item["ticker"]) or (None, None))[1]
        if not end or not ref:
            return {}
        return {"after_pct": round((end / ref - 1) * 100, 2), "after_dollars": round((end - ref) * item["shares"], 2),
                "still_open": not (r and r["exit_day"])}

    out["open"] = [{"ticker": t, "opened": p["opened"], "entry": round(p["entry"], 2), "last": round(p["last_close"], 2),
                    "ret_pct": round((p["last_close"] / p["entry"] - 1) * 100, 2)} for t, p in sorted(st["open"].items(), key=lambda kv: kv[1]["opened"])]
    out["trimmed"] = [{"ticker": x["ticker"], "d": x["d"], "px": round(x["px"], 2), "limit": x["limit"], **after(x, x["px"])} for x in st["trimmed"]][-40:]
    out["skipped"] = [{"ticker": x["ticker"], "d": x["opened"], "px": round(x["entry"], 2), "limit": x["limit"], **after(x, x["entry"])} for x in st["skipped"]][-40:]
    return out


if __name__ == "__main__":
    import sys
    print(json.dumps(update(apply="--apply" in sys.argv), indent=1, default=str))
