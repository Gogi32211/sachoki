"""brain/fullbook.py — 📗 Brain-FULL: a second paper book run side by side with the rule book (2026-10-24, user "давай").

Question it answers: does the context the rules never see (news, Company Intel, insiders, sector — brain/dossier.py)
make better decisions than the validated gates alone? Same day, same candidates, same entry and exit; only WHICH
candidates and WHAT SIZE differ.

  📘 STRICT  brain/book.json + pending.json     — the paper loop at 18:35 (rules + gates), unchanged
  📗 FULL    brain/book_full.json + pending_full.json — decided by the daily routine (Claude) from the dossier

Identical mechanics: the FULL book is driven by the SAME journal / pending / auto_close code with its file paths
swapped (full_book() context) — pullback entry (dip under the fire bar's low + green close within 5 bars), structural
stop, ATR×12 trail, 60-bar time stop. FULL may: take or skip any of today's eligible candidates (also ones STRICT did not
allocate), size ×0.5 … ×1.5. It may NOT invent a ticker without an Edge fire (every order needs an edge + fire bar).
Every decision is logged with its reason in brain/full_log.json; the comparison is read on DAYS, not trades, after
3-6 months. Paper only, no broker.

CLI (repo root):  backend/.venv/bin/python -m brain.fullbook candidates   → reports/brain_daily/full_candidates.json
                  backend/.venv/bin/python -m brain.fullbook apply        ← reports/brain_daily/full_decisions_today.json
                  backend/.venv/bin/python -m brain.fullbook status
(run from backend/ so `brain` imports; `--dry` previews apply)
"""
from __future__ import annotations

import contextlib
import datetime as dt
import json
import os
import sys

from . import journal, pending

_DIR = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.dirname(os.path.dirname(_DIR))
FULL_BOOK = os.path.join(_DIR, "book_full.json")
FULL_PENDING = os.path.join(_DIR, "pending_full.json")
FULL_LOG = os.path.join(_DIR, "full_log.json")
REPORTS = os.path.join(_ROOT, "reports", "brain_daily")
CANDS = os.path.join(REPORTS, "full_candidates.json")
DECS = os.path.join(REPORTS, "full_decisions_today.json")
FULL_START = "2026-10-26"               # first FULL decision day — both books are compared from here
SIZE_MIN, SIZE_MAX = 0.5, 1.5
MAX_SLOTS = 10                         # open + pending — only when policy is not book_equal (see _apply)
MAX_CANDS = 20                         # dossiers built per day (allocated first, then by the rule book's rank)


@contextlib.contextmanager
def full_book():
    """Point journal / pending at the FULL files for the duration (single-process CLI use only)."""
    old = (journal._PATH, pending._PATH)
    journal._PATH, pending._PATH = FULL_BOOK, FULL_PENDING
    try:
        yield
    finally:
        journal._PATH, pending._PATH = old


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


def _latest_ev_n(tickers: list) -> dict:
    """⚖️ ev_n on each ticker's latest stored bar (data/evidence.parquet)."""
    try:
        import pandas as pd
        ev = pd.read_parquet(os.path.join(_ROOT, "data", "evidence.parquet"), columns=["ticker", "date", "ev_n"],
                             filters=[("ticker", "in", [t for t in tickers if t])])
        ev = ev.sort_values("date").groupby("ticker").tail(1)
        return dict(zip(ev.ticker, ev.ev_n.astype(int)))
    except Exception:
        return {}


def candidates(max_age: int = 1) -> list:
    """Today's eligible candidates exactly as the rule book sees them, each with its dossier."""
    from .live import run_universe
    from .dossier import build_many
    res = run_universe(max_age=max_age)
    alloc = {d.get("ticker") for d in res.get("allocated", [])}
    # 2026-11-03: after the 18:35 paper loop STRICT's orders are live, and run_universe never re-allocates a ticker with
    # a live order — it hands the free order room to the next-ranked fires, so `strict_allocated` marked tickers STRICT
    # did NOT queue (11-03: PBI/AVT/CLMT/GPRK instead of MGNI/AAMI). Use the 18:35 run's own allocation (day_trace.json)
    # when it was built today on the same data session.
    tr = _jload(os.path.join(REPORTS, "day_trace.json"), {})
    if str(tr.get("built", ""))[:10] == dt.date.today().isoformat() and tr.get("as_of") == res.get("as_of"):
        alloc = {r.get("ticker") for r in tr.get("rows", []) if r.get("stage") in ("ordered", "allocated")}
    pool = res.get("watchlist") or res.get("decisions") or []
    # Inside one setup the rule book's order is arbitrary. WITHIN_SETUP_V1 (sealed 9cd90144, PASS): ⚖️ ev_n orders fires
    # of the same setup on the same day (+0.87 pp top-half vs bottom-half, every year 2024-26; 🏅 RANK failed MINE). So the
    # non-allocated pool keeps the rule book's setup order but sorts each setup's fires by ev_n, highest first.
    evm = _latest_ev_n([d.get("ticker") for d in pool])
    rest = [d for d in pool if d.get("ticker") not in alloc]
    first_pos = {}
    for k, d in enumerate(rest):
        first_pos.setdefault(d.get("edge"), k)
    rest.sort(key=lambda d: (first_pos[d.get("edge")], -(evm.get(d.get("ticker")) or 0)))
    # every allocated candidate + the best of the rest, MAX_CANDS in all (each dossier = 3 network reads)
    pool = [d for d in pool if d.get("ticker") in alloc] + rest
    pool = pool[:max(MAX_CANDS, len(alloc))]
    seen, rows = set(), []
    for d in pool:
        tk = d.get("ticker")
        if not tk or tk in seen:
            continue
        seen.add(tk)
        rows.append({"ticker": tk, "edge": d.get("edge"), "edge_title": d.get("edge_title"), "tier": d.get("tier"),
                     "strict_allocated": tk in alloc, "entry": d.get("entry"), "stop": d.get("stop"),
                     "target": d.get("target"), "shares": d.get("shares"), "risk_dollars": d.get("risk_dollars"),
                     "sector": d.get("sector"), "pullback": d.get("pullback"),
                     "size_mult": d.get("size_mult"), "struct_stop": d.get("struct_stop"), "policy": d.get("policy"),
                     "gate_trace": (d.get("log") or [])[-12:] if isinstance(d.get("log"), list) else str(d.get("log") or "")[:1200]})
    dos = build_many([r["ticker"] for r in rows]) if rows else {}
    for r in rows:
        r["dossier"] = dos.get(r["ticker"], {})
    out = {"as_of": res.get("as_of"), "built": dt.datetime.now().isoformat(timespec="seconds"),
           "regime": res.get("regime"), "n": len(rows), "candidates": rows}
    os.makedirs(REPORTS, exist_ok=True)
    _jsave(CANDS, out)
    return rows


def apply(dry: bool = False) -> dict:
    """Close / fill the FULL book, then queue today's FULL 'take' decisions as pullback orders (P0 pre-flight first)."""
    from .runlog import track
    from .live import preflight
    with track("fullbook.apply" if not dry else "fullbook.dry") as run:
        pf = preflight(); run.set(data_session=pf.get("data_session"))
        if not dry and not pf["ok"]:
            run.set("blocked", pf["reason"])
            return {"dry": dry, "blocked": pf["reason"], "preflight": pf}
        out = _apply(dry=dry)
        run.set(detail=f"placed {len(out.get('placed', []))} · closed {len(out.get('closed') or [])}")
        return out


def _apply(dry: bool = False) -> dict:
    from .live import auto_close
    cands = {c["ticker"]: c for c in _jload(CANDS, {}).get("candidates", [])}
    today = dt.date.today().isoformat()
    # 2026-10-29: a decisions file not written today is a past day's decisions (10-26's file was still on disk on 10-29,
    # after two catch-up runs skipped the FULL step). Re-reading it would log old reasons against new candidates. Stale
    # file → no decisions; apply then only maintains the book (closes + fills), which is safe on any catch-up run.
    fresh = os.path.exists(DECS) and dt.date.fromtimestamp(os.path.getmtime(DECS)).isoformat() == today
    decs = _jload(DECS, []) if fresh else []
    log = dedupe_log(_jload(FULL_LOG, []))
    _logged = {(e.get("date"), e.get("ticker")) for e in log}
    placed, skipped, errors = [], [], []
    with full_book():
        closes = auto_close(apply=not dry)
        fills = pending.check_fills(apply=not dry)
        # 2026-11-11 (routine): FULL runs only on routine days, so a fill can be back-dated several bars. auto_close ran
        # BEFORE the fill, so a stop already hit on a later bar stayed open until the next apply (SMTC/DELL/SCSC filled
        # 11-03, stopped 11-04/05, booked only 11-11). Re-run the exits over the newly filled positions.
        if fills.get("filled") and not dry:
            again = auto_close(apply=True)
            if again.get("closed"):
                closes = {**closes, "closed": (closes.get("closed") or []) + again["closed"]}
        held = {p["ticker"] for p in journal.open_positions()}
        queued = {o["ticker"] for o in pending.list_pending()}
        # 2026-11-03 (user yes: "FULL-s mieci STRICT-is slotebis wesi"): the same book_equal rule as STRICT — at most
        # policy.MAX_ORDERS live orders; the 10 slots bind when an order FILLS (pending.check_fills). The old cap counted
        # open + pending against 10, so 2 open + 8 orders blocked every take while STRICT kept queueing.
        from . import policy
        slots = (policy.MAX_ORDERS - len(queued)) if policy.book_equal() else (MAX_SLOTS - len(held) - len(queued))
        for d in decs:
            tk = str(d.get("ticker", "")).upper(); act = d.get("action")
            c = cands.get(tk)
            entry = {"date": today, "ticker": tk, "action": act, "size": d.get("size"), "reason": d.get("reason", ""),
                     "flags": d.get("flags", []), "strict_allocated": (c or {}).get("strict_allocated"),
                     "edge": (c or {}).get("edge")}
            if c is None:
                errors.append({"ticker": tk, "why": "not in today's candidates"}); entry["result"] = "rejected: not a candidate"
            elif act != "take":
                skipped.append({"ticker": tk, "why": d.get("reason", "")}); entry["result"] = "skipped"
            elif tk in held or tk in queued:
                skipped.append({"ticker": tk, "why": "already open / pending"}); entry["result"] = "already open/pending"
            elif slots <= 0:
                skipped.append({"ticker": tk, "why": f"no order room (max {policy.MAX_ORDERS} live orders)" if policy.book_equal() else f"no slot (max {MAX_SLOTS})"}); entry["result"] = "no slot"
            elif not c.get("pullback"):
                skipped.append({"ticker": tk, "why": "no pullback anchor"}); entry["result"] = "no anchor"
            else:
                size = min(SIZE_MAX, max(SIZE_MIN, float(d.get("size") or 1.0)))
                dec = dict(c); dec["shares"] = max(1, int(round(float(c.get("shares") or 0) * size)))
                dec["risk_dollars"] = round(float(c.get("risk_dollars") or 0) * size, 2)
                dec["size_mult"] = round(float(c.get("size_mult") or 1.0) * size, 4)   # 📏 book_equal re-sizes at the fill
                dec["log"] = f"FULL ×{size}: {d.get('reason', '')}"[:400]
                o = pending.place(dec, fire_date=c["pullback"]["fire_date"], below=c["pullback"]["below"], apply=not dry)
                if o.get("skipped"):
                    skipped.append({"ticker": tk, "why": o["skipped"]}); entry["result"] = o["skipped"]
                else:
                    placed.append({"ticker": tk, "size": size, "shares": dec["shares"], "below": c["pullback"]["below"]})
                    entry["result"] = "order placed"; slots -= 1
            # a second in-window apply the same day (11-24) re-read the same decisions file and logged every ticker twice,
            # the copy with result "already open/pending" — keep the first decision per (date, ticker), it is the real one
            if (entry.get("date"), entry.get("ticker")) not in _logged:
                log.append(entry); _logged.add((entry.get("date"), entry.get("ticker")))
        acct = journal.account_state()
    autoans = None
    if not dry:
        _jsave(FULL_LOG, log)
        try:                                              # ❓ FULL fills raise fill_/catalyst_ questions too (user 2026-11-01)
            from .requests_auto import auto_answer
            a = auto_answer(apply=True); autoans = {"answered": len(a["answered"]), "left": len(a["left"])}
        except Exception as e:
            autoans = {"error": str(e)[:160]}
    return {"dry": dry, "auto_answered": autoans, "closed": closes.get("closed"), "filled": fills.get("filled"), "expired": fills.get("expired"),
            "placed": placed, "skipped": skipped, "errors": errors, "account_full": acct,
            "decisions": "today" if fresh else "none (decisions file not written today — maintenance only)"}


def dedupe_log(log: list) -> list:
    """First entry per (date, ticker) — later same-day copies come from a repeated apply, not a new decision."""
    seen, out = set(), []
    for e in log:
        k = (e.get("date"), e.get("ticker"))
        if k in seen:
            continue
        seen.add(k); out.append(e)
    return out


def status() -> dict:
    """Both books side by side + how often FULL disagreed with STRICT."""
    strict = journal.account_state()
    with full_book():
        full = journal.account_state()
        full_open = journal.open_positions()
    log = _jload(FULL_LOG, [])
    days = sorted({e["date"] for e in log})
    took_not_alloc = sum(1 for e in log if e.get("action") == "take" and e.get("strict_allocated") is False)
    skipped_alloc = sum(1 for e in log if e.get("action") != "take" and e.get("strict_allocated") is True)
    return {"strict": strict, "full": full, "full_open": [p["ticker"] for p in full_open], "decision_days": len(days),
            "decisions": len(log), "full_took_what_strict_did_not": took_not_alloc,
            "full_skipped_what_strict_took": skipped_alloc}


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    if cmd == "candidates":
        rows = candidates()
        print(json.dumps({"n": len(rows), "tickers": [r["ticker"] for r in rows], "file": CANDS}, ensure_ascii=False))
    elif cmd == "apply":
        print(json.dumps(apply(dry="--dry" in sys.argv), ensure_ascii=False, default=str))
    else:
        print(json.dumps(status(), ensure_ascii=False, default=str, indent=1))
