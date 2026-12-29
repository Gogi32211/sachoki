"""brain/answers.py — the Brain's answer system (user 2026-11-01: "design a system so the answers are much more
accurate — logic, skill or agent; do it 100 %").

Four parts:
  CATALOG     every question kind: where its answer comes from (sources in trust order), what evidence makes it
              ✅ confirmed vs 🟡 estimate vs ⚪ unknown, how long an answer stays valid, and what it drives.
  resolvers   deterministic code first (book files, SEC report dates, app news); what code cannot settle goes to the
              routine (Claude) through the `brain-question-resolver` skill, which writes the same structured answer.
  ledger      every machine-checkable answer is a PREDICTION (brain/answer_ledger.json). When reality arrives — the
              report is filed — it is scored. Accuracy per resolver is what makes an answer trustworthy, not its wording.
  audit       the routine's own judgement (📗 FULL take / skip) is scored the same way: what the taken and the skipped
              candidates did afterwards (decision_audit()).

Output for the Brain panel: reports/brain_daily/answer_quality.json (score() writes it; daily_report.py calls score()).
CLI:  backend/.venv/bin/python -m brain.answers score
"""
from __future__ import annotations
from brain.runlog import logged as _rl_logged

import json
import os
import re
import sys
from datetime import date, datetime, timedelta

_DIR = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.dirname(os.path.dirname(_DIR))
LEDGER = os.path.join(_DIR, "answer_ledger.json")
QUALITY = os.path.join(_ROOT, "reports", "brain_daily", "answer_quality.json")
BOOKS = (("STRICT", os.path.join(_DIR, "book.json")), ("FULL", os.path.join(_DIR, "book_full.json")))
HOLD_CAL_DAYS = 87          # 60 trading bars ≈ 87 calendar days

CATALOG = {
    "fill_price": {
        "question": "real fill of a paper position",
        "sources": ["book.json / book_full.json (the paper loop's recorded fill)"],
        "confirmed_when": "the position exists in a paper book — the recorded fill IS the fill (no broker)",
        "estimate_when": "never", "valid_days": None, "drives": "book entry (no-op for paper)",
    },
    "catalyst": {
        "question": "earnings / known catalyst before the target",
        "sources": ["SEC EDGAR report dates (earnings_feed: 10-Q / 10-K / 8-K 2.02)",
                    "same quarter last year + 364 d (backtested)", "app news headlines (/api/dashboard/ticker-news)"],
        "confirmed_when": "a report for the quarter is already filed (8-K 2.02 / 10-Q after the last known report)",
        "estimate_when": "date projected from last year's same quarter (news 'set to report' corroborates, not confirms)",
        "valid_days": 7, "drives": "report-only flag on the position (gate_earnings covers the post-report window)",
    },
    "outcome_logging": {"question": "log closed trades", "sources": ["auto_close"], "confirmed_when": "always",
                        "estimate_when": "never", "valid_days": None, "drives": "nothing (automatic)"},
    "config": {"question": "add the LLM API key", "sources": ["policy"], "confirmed_when": "always",
               "estimate_when": "never", "valid_days": None, "drives": "nothing (overlays are optional)"},
}

_NEWS_CUE = re.compile(r"(set to report|to report q[1-4]|gears up to report|ahead of .{0,40}(earnings|release|results)|"
                       r"earnings preview|what to expect|will report|to announce .{0,30}results|reports? (q[1-4]|earnings) "
                       r"(on|tomorrow|next week|this week))", re.I)


def _jload(p, default):
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return default


def _jsave(p, obj):
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1, ensure_ascii=False, default=str)
    os.replace(tmp, p)


# ───────────────────────────── earnings dates ─────────────────────────────
def events(ds: list) -> list:
    """report EVENTS: filing dates within 20 days (8-K 2.02 + the 10-Q a few days later) collapse to the first."""
    ev = []
    for x in sorted({date.fromisoformat(str(v)[:10]) for v in ds or []}):
        if not ev or (x - ev[-1]).days > 20:
            ev.append(x)
    return ev


OVERDUE_FEED_AGE_D = 3      # "expected date passed, nothing filed" is only knowable from a fresh feed
OVERDUE_GRACE_D = 10


def next_report(ds: list, today: date | None = None, feed_age_d: float | None = None):
    """(date, resolver) of the next report. yoy364 = same quarter last year + 364 d (backtest 2025-26: median error
    1 d, 89 % within 7 d); cadence91 = last + 91 d, the fallback (median 8 d, 49 %).
    overdue: the year-ago date passed 4-10 d before a FRESH feed was built and nothing was filed → the report is due any
    day, not a quarter later (KDP 2026-11-01: said 2027-02-23, reported 11-03). Replay of 2025-26: 73-80 % within 7 d with a
    feed 0-1 d old (old rule 9-14 %); with a feed ≥ 5 d old it is worse than the old rule, hence OVERDUE_FEED_AGE_D."""
    today = today or date.today()
    ev = events(ds)
    if not ev:
        return None, "none"
    if feed_age_d is not None and feed_age_d <= OVERDUE_FEED_AGE_D:
        built = today - timedelta(days=int(feed_age_d))
        due = [y + timedelta(days=364) for y in ev]
        if any((c - ev[-1]).days > 30 and built - timedelta(days=OVERDUE_GRACE_D) <= c < built - timedelta(days=3) for c in due):
            return today + timedelta(days=1), "sec_overdue"
    cands = sorted(y + timedelta(days=364) for y in ev if y + timedelta(days=364) >= today - timedelta(days=3))
    cands = [c for c in cands if (c - ev[-1]).days > 30]           # skip the year-ago twin of the latest report
    if cands:
        return cands[0], "sec_yoy364"
    nxt = ev[-1] + timedelta(days=91)
    while nxt < today:
        nxt += timedelta(days=91)
    return nxt, "sec_cadence91"


def backtest(feed: dict, since: str = "2025-01-01") -> dict:
    """Accuracy of both projections on every report since `since` (each predicted from the history before it)."""
    out = {}
    for name in ("sec_yoy364", "sec_cadence91"):
        errs = []
        for ds in feed.values():
            ev = events(ds)
            for i, x in enumerate(ev):
                if x < date.fromisoformat(since) or i == 0:
                    continue
                if name == "sec_cadence91":
                    p = ev[i - 1] + timedelta(days=91)
                else:
                    ly = [y for y in ev[:i] if 330 <= (x - y).days <= 400]
                    if not ly:
                        continue
                    p = min(ly, key=lambda y: abs((x - y).days - 364)) + timedelta(days=364)
                errs.append(abs((x - p).days))
        errs.sort()
        n = len(errs)
        out[name] = {"n": n, "median_err_d": errs[n // 2] if n else None,
                     "within_3d_pct": round(100 * sum(e <= 3 for e in errs) / n, 1) if n else None,
                     "within_7d_pct": round(100 * sum(e <= 7 for e in errs) / n, 1) if n else None}
    out["since"] = since
    out["built"] = date.today().isoformat()
    return out


def _feed():
    try:
        from earnings_feed import load as _eload, OUT as _eout
        import time
        return _eload(), (time.time() - os.path.getmtime(_eout)) / 86400
    except Exception:
        return {}, None


def _news_cues(tk: str) -> list:
    """headlines that say a report is imminent (corroboration only — the feed has no publish dates for most items)."""
    try:
        from .dossier import _news
        d = _news(tk)
    except Exception:
        return []
    out = []
    for h in d.get("headlines") or []:
        t = h.get("headline") or ""
        if _NEWS_CUE.search(t) and re.search(rf"\b{re.escape(tk)}\b", t):     # about THIS ticker, not a peer
            out.append(t)
    return out[:3]


def _position(tk: str):
    best = None
    for name, path in BOOKS:
        for p in _jload(path, {}).get("positions", []):
            if p.get("ticker") == tk and (best is None or str(p.get("opened", "")) > str(best[1].get("opened", ""))):
                best = (name, p, "open")
    if best:
        return best
    import glob
    arch = [("archive", f) for f in sorted(glob.glob(os.path.join(_DIR, "book_archive_*.json")))]
    for name, path in list(BOOKS) + arch:
        doc = _jload(path, {})
        rows = doc.get("closed", []) + (doc.get("positions", []) if name == "archive" else [])   # archived books keep open rows too
        for p in rows:
            if p.get("ticker") == tk and (best is None or str(p.get("closed", "")) > str(best[1].get("closed", ""))):
                best = (name, p, "closed")
    return best


# ───────────────────────────── resolvers ─────────────────────────────
def resolve_fill(tk: str):
    hit = _position(tk)
    if not hit or hit[1].get("entry") is None:
        return None
    book, p, state = hit
    return {"value": str(round(float(p["entry"]), 4)), "confidence": "confirmed", "resolver": "paper_book",
            "sources": [{"name": f"{book} paper book", "ref": f"opened {p.get('opened')} ({state})"}],
            "valid_until": None, "predicted": None,
            "note": "paper book: the recorded fill is the fill (no broker)"}


def resolve_catalyst(tk: str, feed: dict, feed_age_d: float | None, today: date | None = None):
    today = today or date.today()
    hit = _position(tk)
    opened = date.fromisoformat(str(hit[1].get("opened"))[:10]) if hit and hit[1].get("opened") else today
    end = opened + timedelta(days=HOLD_CAL_DAYS)
    ds = feed.get(tk) or []
    ev = events(ds)
    src = [{"name": "SEC EDGAR report dates (earnings_feed)", "ref": f"{len(ev)} report events, feed {feed_age_d:.0f} d old"
            if feed_age_d is not None else f"{len(ev)} report events"}]
    valid = (today + timedelta(days=CATALOG["catalyst"]["valid_days"])).isoformat()
    if not ev:
        cues = _news_cues(tk)
        return {"value": f"Unknown — no SEC report dates for {tk} (foreign filer or no 10-Q/8-K 2.02); "
                         + (f"news hints a report is near: “{cues[0]}”." if cues else "no news cue; treated as none."),
                "confidence": "unknown", "resolver": "none", "sources": src + [{"name": "news", "ref": c} for c in cues],
                "valid_until": valid, "predicted": None}
    last = ev[-1]
    # a report filed after the position opened = the event already happened inside the hold → confirmed fact
    if last >= opened:
        return {"value": f"Reported {last.isoformat()} — inside the hold (opened {opened.isoformat()}); the next one is "
                         f"≈ {next_report(ds, today, feed_age_d)[0]} (estimate).",
                "confidence": "confirmed", "resolver": "sec_filed", "sources": src, "valid_until": valid,
                "predicted": None}
    nxt, how = next_report(ds, today, feed_age_d)
    inside = opened <= nxt <= end
    cues = _news_cues(tk)
    tag = "estimate, news-corroborated" if cues and (nxt - today).days <= 21 else "estimate"
    acc = {"sec_yoy364": "median error 1 d, 89 % within 7 d", "sec_cadence91": "median error 8 d, 49 % within 7 d",
           "sec_overdue": "last year's date passed, nothing filed yet; 73-80 % within 7 d"}[how]
    return {"value": f"Next report ≈ {nxt.isoformat()} ({tag}; {how}: {acc}) — {'INSIDE' if inside else 'outside'} the "
                     f"60-bar hold (to ≈ {end.isoformat()}). Last filed {last.isoformat()}.",
            "confidence": "estimate", "resolver": how, "valid_until": valid,
            "sources": src + [{"name": "news", "ref": c} for c in cues],
            "predicted": {"next_report": nxt.isoformat(), "inside_hold": inside}}


POLICY = {
    "outcome_logging": "Automatic: the 18:35 paper loop closes trades (auto_close) and logs every outcome; no manual logging needed.",
    "config": "Not needed: the LLM overlays (critic / regime-synth / postmortem) are optional and fail-open; the daily "
              "routine (Claude) does the reasoning, and no API key is added by the routine.",
}


def resolve(r: dict, feed: dict, feed_age: float | None):
    kind, tk = r.get("kind"), r.get("ticker") or ""
    if kind == "fill_price":
        return resolve_fill(tk)
    if kind == "catalyst":
        return resolve_catalyst(tk, feed, feed_age)
    if kind in POLICY:
        return {"value": POLICY[kind], "confidence": "confirmed", "resolver": "policy", "sources": [{"name": "policy", "ref": "brain/answers.py"}],
                "valid_until": None, "predicted": None}
    return None


# ───────────────────────────── ledger ─────────────────────────────
def record_prediction(rid: str, tk: str, res: dict) -> None:
    """one ledger row per (request, predicted value): re-resolving to the same date does not duplicate it."""
    if not res.get("predicted") or not res["predicted"].get("next_report"):
        return
    led = _jload(LEDGER, {"predictions": []})
    key = (rid, res["predicted"]["next_report"])
    if any((p["id"], p["predicted"]) == key for p in led["predictions"]):
        return
    led["predictions"].append({"id": rid, "ticker": tk, "kind": "catalyst_next_report", "made_at": date.today().isoformat(),
                               "predicted": res["predicted"]["next_report"], "resolver": res["resolver"],
                               "confidence": res["confidence"], "scored": None})
    _jsave(LEDGER, led)


def score_ledger(feed: dict, today: date | None = None) -> dict:
    """score every open prediction whose report has arrived (first SEC event on/after made_at − 3 d), or mark it
    'missed' when 30 days past the predicted date nothing was filed."""
    today = today or date.today()
    led = _jload(LEDGER, {"predictions": []})
    for p in led["predictions"]:
        if p.get("scored"):
            continue
        ev = events(feed.get(p["ticker"]) or [])
        made, pred = date.fromisoformat(p["made_at"]), date.fromisoformat(p["predicted"])
        after = [x for x in ev if x >= made - timedelta(days=3)]
        if after:
            a = after[0]
            p["scored"] = {"actual": a.isoformat(), "err_days": (a - pred).days, "at": today.isoformat()}
        elif today > pred + timedelta(days=30):
            p["scored"] = {"actual": None, "err_days": None, "missed": True, "at": today.isoformat()}
    _jsave(LEDGER, led)
    rows = [p for p in led["predictions"] if p.get("scored") and p["scored"].get("err_days") is not None]
    out = {"predictions": len(led["predictions"]), "scored": len(rows),
           "pending": sum(1 for p in led["predictions"] if not p.get("scored")),
           "missed": sum(1 for p in led["predictions"] if (p.get("scored") or {}).get("missed"))}
    by = {}
    for p in rows:
        by.setdefault(p["resolver"], []).append(abs(p["scored"]["err_days"]))
    out["by_resolver"] = {k: {"n": len(v), "median_err_d": sorted(v)[len(v) // 2], "within_3d_pct": round(100 * sum(e <= 3 for e in v) / len(v), 1),
                              "within_7d_pct": round(100 * sum(e <= 7 for e in v) / len(v), 1)} for k, v in by.items()}
    out["recent"] = [{"ticker": p["ticker"], "predicted": p["predicted"], **(p["scored"] or {})} for p in rows[-8:]]
    return out


# ───────────────────────────── decision audit (📗 FULL) ─────────────────────────────
def decision_audit(horizons=(5, 20)) -> dict:
    """What happened after each FULL take / skip: return from the next open over H trading days (raw, %), takes vs
    skips, and the 'experiment' cells (FULL took what STRICT did not / skipped what STRICT allocated). Day-level
    counts reported — a handful of days is an anecdote, not a verdict."""
    from .fullbook import FULL_LOG
    log = _jload(FULL_LOG, [])
    if not log:
        return {"decisions": 0}
    import duckdb
    from studio.paths import db_path
    tks = sorted({e["ticker"] for e in log})
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    try:
        ph = ",".join("?" * len(tks))
        rows = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open, close FROM bars WHERE ticker IN ({ph})
                               AND date >= ? QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1
                               ORDER BY ticker, date""", tks + [min(e["date"] for e in log)]).fetchall()
    finally:
        con.close()
    px = {}
    for t, d, o, c in rows:
        px.setdefault(t, []).append((d, float(o), float(c)))
    out = {"decisions": len(log), "days": len({e["date"] for e in log}), "horizons": {}}
    for H in horizons:
        res = []
        for e in log:
            s = px.get(e["ticker"]) or []
            i = next((k for k, x in enumerate(s) if x[0] > e["date"]), None)           # entry = next session's open
            if i is None or i + H - 1 >= len(s):
                continue
            r = (s[i + H - 1][2] / s[i][1] - 1) * 100
            res.append({"date": e["date"], "action": e.get("action"), "strict": e.get("strict_allocated"),
                        "flags": e.get("flags") or [], "ret": r})

        def cell(f):
            x = [q["ret"] for q in res if f(q)]
            return {"n": len(x), "days": len({q["date"] for q in res if f(q)}),
                    "mean_pct": round(sum(x) / len(x), 2) if x else None}
        take, skip = cell(lambda q: q["action"] == "take"), cell(lambda q: q["action"] != "take")
        h = {"matured": len(res), "pending": len(log) - len(res), "take": take, "skip": skip,
             "take_minus_skip_pp": round(take["mean_pct"] - skip["mean_pct"], 2) if take["n"] and skip["n"] else None,
             "full_took_strict_did_not": cell(lambda q: q["action"] == "take" and q["strict"] is False),
             "full_skipped_strict_took": cell(lambda q: q["action"] != "take" and q["strict"] is True),
             "agree_take": cell(lambda q: q["action"] == "take" and q["strict"] is True)}
        flags = {}
        for q in res:
            for f in q["flags"]:
                flags.setdefault(f, []).append(q)
        h["by_flag"] = {f: {"n": len(v), "skip_share": round(sum(q["action"] != "take" for q in v) / len(v), 2),
                            "mean_pct": round(sum(q["ret"] for q in v) / len(v), 2)} for f, v in sorted(flags.items(), key=lambda kv: -len(kv[1]))[:12]}
        split = {}
        for f, v in flags.items():
            tk_ = [q["ret"] for q in v if q["action"] == "take"]; sk_ = [q["ret"] for q in v if q["action"] != "take"]
            if tk_ and sk_:
                split[f] = {"take_pct": round(sum(tk_) / len(tk_), 2), "skip_pct": round(sum(sk_) / len(sk_), 2),
                            "skip_minus_take_pp": round(sum(sk_) / len(sk_) - sum(tk_) / len(tk_), 2),
                            "n": len(v), "days": len({q["date"] for q in v})}
        h["by_flag_split"] = split
        out["horizons"][f"{H}d"] = h
    return out


# ───────────────────────────── entry points ─────────────────────────────
@_rl_logged("answers.score")
def score() -> dict:
    feed, age = _feed()
    led = _jload(LEDGER, {"predictions": []})
    bt = led.get("backtest")
    if not bt or (date.today() - date.fromisoformat(bt.get("built", "2000-01-01"))).days >= 7:
        bt = backtest(feed)
        led["backtest"] = bt
        _jsave(LEDGER, led)
    q = {"built": datetime.now().strftime("%Y-%m-%d %H:%M"), "catalyst_backtest": bt, "catalyst_live": score_ledger(feed)}
    try:
        q["full_decisions"] = decision_audit()
    except Exception as e:
        q["full_decisions"] = {"error": str(e)[:200]}
    reqs = _jload(os.path.join(_DIR, "requests.json"), [])
    ans = [r for r in reqs if r.get("status") == "answered"]
    q["answers"] = {"total": len(ans), "open": sum(1 for r in reqs if r.get("status") == "open"),
                    "by_confidence": {c: sum(1 for r in ans if r.get("confidence") == c) for c in ("confirmed", "estimate", "unknown")},
                    "untagged_legacy": sum(1 for r in ans if not r.get("confidence"))}
    os.makedirs(os.path.dirname(QUALITY), exist_ok=True)
    _jsave(QUALITY, q)
    return q


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "score"
    if cmd == "score":
        print(json.dumps(score(), ensure_ascii=False, indent=1, default=str))
    elif cmd == "catalog":
        print(json.dumps(CATALOG, ensure_ascii=False, indent=1))
