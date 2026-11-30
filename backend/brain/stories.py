"""brain/stories.py — 🎭 the storyteller: for every candidate, OUR story and the OPPOSITE story, each ending in a prediction
the bars will settle (user 2026-11-01: "the contrarian brain should reason in stories — who attacked, who absorbed, who is
trapped — not only in statistics").

A story is worth something only if it can be wrong, so every story ends in ONE prediction from a fixed vocabulary that this
module checks against the daily bars after the window passes. Over months the ledger shows where the opposite story keeps
being right (which setup, which context) — those become sealed studies. Report-only: nothing here changes a trade.

  pack()    reports/brain_daily/stories_pack.json — today's candidates with the last 10 bars, setup, gate trace, headlines
  record()  reads reports/brain_daily/stories_today.json (written by the routine, skill `brain-storyteller`), validates,
            resolves the levels against the signal bar and appends to brain/story_ledger.json
  score()   settles every prediction whose window has passed → reports/brain_daily/stories_quality.json

Prediction vocabulary (bars = sessions after the STORY bar = the last bar known when the story is written; signal_* levels = that bar):
  close_below   {"level": "signal_low"|"signal_open"|price, "bars": N}  some close < level within N bars
  close_above   {"level": "signal_high"|"signal_close"|price, "bars": N}  some close > level within N bars
  low_holds     {"level": "signal_low"|price, "bars": N}               no low < level within N bars
  return_over   {"bars": N, "pct": x}                                   close at bar N ≥ signal close × (1 + x/100)
  return_under  {"bars": N, "pct": x}                                   close at bar N ≤ signal close × (1 − x/100)
CLI: python -m brain.stories pack | record | score
"""
from __future__ import annotations
from brain.runlog import logged as _rl_logged

import json
import os
import sys
from datetime import datetime

_DIR = os.path.dirname(os.path.abspath(__file__))
REPORT = os.path.join(os.path.dirname(os.path.dirname(_DIR)), "reports", "brain_daily")
LEDGER = os.path.join(_DIR, "story_ledger.json")
KINDS = {"close_below", "close_above", "low_holds", "return_over", "return_under"}
MAX_BARS = 10


def _j(p, d):
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return d


def _save(p, obj):
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=str)
    os.replace(tmp, p)


def _bars(tickers: list, since: str) -> dict:
    """{ticker: [(date, o, h, l, c, v)]} from the 1D store, one row per date."""
    import duckdb
    from studio.paths import db_path
    if not tickers:
        return {}
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    try:
        ph = ",".join("?" * len(tickers))
        rows = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10], open, high, low, close, volume FROM bars
                               WHERE ticker IN ({ph}) AND date >= ? QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1
                               ORDER BY ticker, date""", list(tickers) + [since]).fetchall()
    finally:
        con.close()
    out = {}
    for t, d, o, h, l, c, v in rows:
        out.setdefault(t, []).append((d, float(o), float(h), float(l), float(c), float(v or 0)))
    return out


@_rl_logged("stories.pack")
def pack(limit: int = 20) -> dict:
    C = _j(os.path.join(REPORT, "full_candidates.json"), {})
    cands = C.get("candidates", [])
    decs = {d.get("ticker"): d for d in _j(os.path.join(REPORT, "full_decisions_today.json"), [])}
    cands = sorted(cands, key=lambda c: (not c.get("strict_allocated"), decs.get(c["ticker"], {}).get("action") != "take"))[:limit]
    from datetime import date, timedelta
    bars = _bars([c["ticker"] for c in cands], (date.today() - timedelta(days=30)).isoformat())
    out = []
    for c in cands:
        b = bars.get(c["ticker"], [])[-10:]
        dos = c.get("dossier") or {}
        out.append({"ticker": c["ticker"], "setup": c.get("edge_title"), "signal_date": (c.get("pullback") or {}).get("fire_date"),
                    "story_bar": b[-1][0] if b else None,      # predictions count from the LAST known bar (no look-ahead)
                    "strict_allocated": c.get("strict_allocated"), "full_decision": decs.get(c["ticker"], {}).get("action"),
                    "gate_trace": c.get("gate_trace"), "headlines": [(f"{h.get('date')} · " if h.get("date") else "") + (h.get("headline") or "") for h in ((dos.get("news") or {}).get("headlines") or [])][:5],
                    "last_bars": [{"d": x[0], "o": x[1], "h": x[2], "l": x[3], "c": x[4], "v": x[5]} for x in b]})
    p = {"built": datetime.now().strftime("%Y-%m-%d %H:%M"), "as_of": C.get("as_of"), "n": len(out), "candidates": out,
         "vocabulary": sorted(KINDS), "max_bars": MAX_BARS}
    os.makedirs(REPORT, exist_ok=True); _save(os.path.join(REPORT, "stories_pack.json"), p)
    return {"candidates": len(out)}


def _ok_pred(p: dict) -> str | None:
    if not isinstance(p, dict) or p.get("kind") not in KINDS:
        return f"kind must be one of {sorted(KINDS)}"
    if not 1 <= int(p.get("bars") or 0) <= MAX_BARS:
        return f"bars must be 1..{MAX_BARS}"
    if p["kind"] in ("return_over", "return_under") and p.get("pct") is None:
        return "pct required"
    if p["kind"] in ("close_below", "close_above", "low_holds") and p.get("level") is None:
        return "level required"
    return None


@_rl_logged("stories.record")
def record() -> dict:
    """validate today's stories and append them to the ledger with the signal bar resolved."""
    items = _j(os.path.join(REPORT, "stories_today.json"), [])
    led = _j(LEDGER, [])
    have = {(e["ticker"], e["signal_date"]) for e in led}
    bars = _bars(list({s.get("ticker") for s in items if s.get("ticker")}), "2026-01-01")
    added, errors = 0, []
    for s in items:
        t, sd = str(s.get("ticker", "")).upper(), s.get("story_bar") or s.get("signal_date")
        bad = [f"{side}: {e}" for side in ("ours", "contra") for e in [_ok_pred((s.get(side) or {}).get("prediction"))] if e]
        sb = next((x for x in bars.get(t, []) if x[0] == sd), None)
        if bad or not sb or (t, sd) in have:
            errors.append({"ticker": t, "why": bad or ("signal bar not found" if not sb else "already recorded")}); continue
        lv = {"signal_low": sb[3], "signal_high": sb[2], "signal_open": sb[1], "signal_close": sb[4]}
        for side in ("ours", "contra"):
            p = s[side]["prediction"]
            if isinstance(p.get("level"), str):
                p["level_value"] = lv.get(p["level"])
            elif p.get("level") is not None:
                p["level_value"] = float(p["level"])
        led.append({"ticker": t, "signal_date": sd, "fire_date": s.get("signal_date"), "setup": s.get("setup"), "made": datetime.now().strftime("%Y-%m-%d"),
                    "by": s.get("by", "routine"),
                    "signal_close": sb[4], "ours": s["ours"], "contra": s["contra"], "lean": s.get("lean"),
                    "confidence": s.get("confidence"), "why": s.get("why"), "scored": None})
        added += 1
    _save(LEDGER, led)
    return {"added": added, "errors": errors}


def _settle(p: dict, after: list, close0: float):
    n = int(p["bars"]); w = after[:n]
    if len(w) < n:
        return None
    k, lvl = p["kind"], p.get("level_value")
    if k == "close_below":
        return any(x[4] < lvl for x in w)
    if k == "close_above":
        return any(x[4] > lvl for x in w)
    if k == "low_holds":
        return all(x[3] >= lvl for x in w)
    if k == "return_over":
        return w[-1][4] >= close0 * (1 + float(p["pct"]) / 100)
    if k == "return_under":
        return w[-1][4] <= close0 * (1 - float(p["pct"]) / 100)
    return None


@_rl_logged("stories.score")
def score() -> dict:
    led = _j(LEDGER, [])
    open_ = [e for e in led if not e.get("scored")]
    bars = _bars(list({e["ticker"] for e in open_}), min([e["signal_date"] for e in open_], default="2026-01-01"))
    for e in open_:
        after = [x for x in bars.get(e["ticker"], []) if x[0] > e["signal_date"]]
        o, c = _settle(e["ours"]["prediction"], after, e["signal_close"]), _settle(e["contra"]["prediction"], after, e["signal_close"])
        if o is None or c is None:
            continue
        lean = e.get("lean")
        e["scored"] = {"ours_true": o, "contra_true": c, "lean_right": (o if lean == "ours" else c if lean == "contra" else None),
                       "at": datetime.now().strftime("%Y-%m-%d")}
    _save(LEDGER, led)
    sc = [e for e in led if e.get("scored")]
    by = {}
    for e in sc:
        b = by.setdefault(e.get("setup") or "?", {"n": 0, "ours": 0, "contra": 0})
        b["n"] += 1; b["ours"] += e["scored"]["ours_true"]; b["contra"] += e["scored"]["contra_true"]
    lean = [e["scored"]["lean_right"] for e in sc if e["scored"]["lean_right"] is not None]
    q = {"built": datetime.now().strftime("%Y-%m-%d %H:%M"), "stories": len(led), "scored": len(sc), "pending": len(led) - len(sc),
         "ours_true_pct": round(100 * sum(e["scored"]["ours_true"] for e in sc) / len(sc), 1) if sc else None,
         "contra_true_pct": round(100 * sum(e["scored"]["contra_true"] for e in sc) / len(sc), 1) if sc else None,
         "lean_right_pct": round(100 * sum(lean) / len(lean), 1) if lean else None,
         "by_setup": by, "recent": led[-25:]}
    os.makedirs(REPORT, exist_ok=True); _save(os.path.join(REPORT, "stories_quality.json"), q)
    return {k: q[k] for k in ("stories", "scored", "pending", "ours_true_pct", "contra_true_pct", "lean_right_pct")}


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "score"
    print(json.dumps({"pack": pack, "record": record, "score": score}[cmd](), ensure_ascii=False, indent=1, default=str))
