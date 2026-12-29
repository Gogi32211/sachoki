"""brain/daily_report.py — the data behind the "Brain Daily" dashboard (2026-10-23, user: a daily Claude routine
that runs the brain, fixes what it needs and reports as an artifact).

READ-ONLY on the app: reads brain/book.json, brain/learning.json, the launchd logs, the DuckDB and data/ stores, and
writes ONLY reports/brain_daily/*.json (one JSON array of row objects per dashboard dataset):

  summary.json     one row: as_of, status, equity, realized, unrealized, open positions, candidates, taken today …
  history.json     one row per report day (appended / replaced for today) — the equity line
  health.json      check · status (OK / WARN / FAIL) · detail — nightly update, paper loop, brain learn, data freshness
  positions.json   open paper positions with the latest close and unrealized %
  decisions.json   the latest paper-loop auto-take result: taken / placed pullback orders / skipped
  closed.json      every closed paper trade (archive + current book)
  notes.json       the routine's own notes for today (reports/brain_daily/notes_today.json, written by the routine)
  band.json        📏 "is this normal?" — p5/p25/p50/p75/p95 of the 2004-21 10-slot account after L sessions (and vs SPY),
                   with both live books' paths since FULL_START (brain/band.py); compare/summary carry their percentiles
                   + brain learning-log entries of the last 7 days

Usage:  backend/.venv/bin/python backend/brain/daily_report.py
"""
from __future__ import annotations
import datetime as dt
import glob
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
BACKEND = os.path.dirname(HERE)
ROOT = os.path.dirname(BACKEND)
sys.path.insert(0, BACKEND)
from brain.runlog import logged as _rl_logged  # noqa: E402
from brain.runlog import last as _rl_last  # noqa: E402
OUT = os.path.join(ROOT, "reports", "brain_daily")
LOGS = os.path.expanduser("~/Library/Logs")
DATA = os.path.join(ROOT, "data")



def _eligible_today(as_of):
    """How many candidates the rule book saw on the paper loop's session (full_candidates.json, same as_of).
    summary.candidates is n_allocated, which reads 0 on a day the slots are full; this keeps the eligible count visible."""
    fc = _j(os.path.join(OUT, "full_candidates.json"), {})
    if not as_of or fc.get("as_of") != as_of:
        return None
    return fc.get("n", len(fc.get("candidates") or []))

def _j(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


def _tail(path, n=400):
    try:
        with open(path, errors="replace") as f:
            lines = f.readlines()
            return lines if n is None else lines[-n:]
    except Exception:
        return []


def _spy_closes() -> dict:
    """{session date: SPY close} — the yardstick the books are read against (user 2026-11-02: "да делай")."""
    import duckdb
    from studio.paths import db_path
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    try:
        return {d: float(c) for d, c in con.execute(
            "SELECT CAST(date AS VARCHAR)[:10], any_value(close) FROM bars WHERE ticker='SPY' GROUP BY date ORDER BY date").fetchall()}
    except Exception:
        return {}
    finally:
        con.close()


def _spy_before(spy: dict, day: str):
    """SPY close of the last session strictly before `day` (a report on day D at 19:15 Tbilisi is marked at D-1's close)."""
    ks = [k for k in spy if k < day]
    return spy[max(ks)] if ks else None


def _db_max_and_closes(tickers):
    import duckdb
    from studio.paths import db_path
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    try:
        dmax = str(con.execute("SELECT max(date) FROM bars WHERE universe <> 'index'").fetchone()[0])[:10]
        closes = {}
        if tickers:
            ph = ",".join("?" * len(tickers))
            for t, c, d in con.execute(f"""SELECT ticker, close, CAST(date AS VARCHAR)[:10] FROM bars WHERE ticker IN ({ph})
                    QUALIFY row_number() OVER (PARTITION BY ticker ORDER BY date DESC) = 1""", tickers).fetchall():
                closes[t] = (float(c), d)
    finally:
        con.close()
    return dmax, closes


def _store_max(path, col="date"):
    try:
        import pyarrow.parquet as pq
        import pandas as pd
        s = pd.read_parquet(path, columns=[col])[col]
        return str(s.max())[:10]
    except Exception:
        return None


def _last_take(pl: list) -> dict:
    """The last auto-take reply in the paper-loop log; {} when it is empty (curl timeout) or not JSON."""
    take = {}
    for i, l in enumerate(pl):
        if "auto-take:" in l and i + 1 < len(pl):
            line = pl[i + 1].strip()
            try:
                take = json.loads(line) if line.startswith("{") else {}
            except Exception:
                take = {"error": line[:200]}
    return take


def _trace_today(day: str | None = None) -> dict:
    """reports/brain_daily/day_trace.json when auto_take(apply) wrote it on `day` (default today), else {}."""
    tr = _j(os.path.join(OUT, "day_trace.json"), {})
    return tr if str(tr.get("built", ""))[:10] == (day or dt.date.today().isoformat()) and tr.get("funnel") else {}


def _take_from_trace(tr: dict) -> dict:
    """Rebuild the auto-take result from day_trace when the log reply is empty (the backend still applied the run)."""
    if not tr:
        return {}
    rows = tr.get("rows", [])
    def pick(*stages):
        seen, out = set(), []
        for r in rows:
            if r.get("stage") in stages and r.get("ticker") not in seen:
                seen.add(r.get("ticker"))
                out.append({"ticker": r.get("ticker"), "edge": r.get("edge"), "below": r.get("below"),
                            "entry": r.get("entry"), "shares": r.get("shares"),
                            "why": (r.get("reason") or "") + " (from day_trace — log reply empty)"})
        return out
    return {"n_allocated": tr["funnel"].get("allocated"), "as_of": tr.get("as_of"), "source": "day_trace",
            "taken": pick("filled"), "placed": pick("ordered"), "skipped": pick("skipped"),
            "expired": [{"ticker": e.get("ticker"), "edge": e.get("edge")} for e in tr.get("expired", [])]}


def health_rows(dmax: str) -> list:
    rows = []
    add = lambda check, status, detail: rows.append({"check": check, "status": status, "detail": detail})
    # nightly update
    # whole file: one run can log >5k lines (options-vendor warnings), a fixed tail missed the START line (10-27)
    lines = _tail(os.path.join(LOGS, "sachoki_update.log"), None)
    starts = [i for i, l in enumerate(lines) if "START full daily update" in l]
    if starts:
        block = lines[starts[-1]:]
        done = [l for l in block if "DONE — STATUS" in l]
        warns = [l.strip() for l in block if l.strip().startswith("⚠") or "  ⚠" in l or "FAILED" in l][:6]
        started = re.findall(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2})", block[0])
        if done:
            st = "OK" if "PASS" in done[-1] else "WARN"
            detail = done[-1].strip(" ═\n") + (" · " + " | ".join(warns) if warns else "")
            if st == "WARN":
                # same-day heal (dual writer re-run + skipped stages, 1H/4H gate PASS) repairs a DEGRADED night — the same
                # rule as heartbeat.py, so the two views agree (2026-11-05: health said DEGRADED after the 11:17 heal)
                dm = re.search(r"(\d{4}-\d{2}-\d{2}) \d{2}:\d{2}", done[-1])
                heal = "\n".join(_tail(os.path.join(LOGS, f"sachoki_heal_{dm.group(1).replace('-', '')}.log"), None) or []) if dm else ""
                end = re.search(r"=== heal end \w+ \w+\s+\d+ ([\d:]+)", heal)
                if end and "VERDICT: PASS" in heal and "gate FAILED again" not in heal:
                    st = "OK"; detail = f"healed {end.group(1)[:5]} (1H/4H gate PASS, skipped stages re-run) ← " + detail
            else:
                # 2026-12-23: PASS with failed non-critical stages (lake + 3 stores, SSD I/O error) is a warning, as in heartbeat.py
                from brain.heartbeat import lake_heal_end, nightly_failed_stages
                if nightly_failed_stages("\n".join(block)):
                    dm = re.search(r"(\d{4}-\d{2}-\d{2}) \d{2}:\d{2}", done[-1])
                    healed = lake_heal_end(dm.group(1)) if dm else None
                    if healed:
                        detail = f"failed stages healed {healed} (re-run clean) ← " + detail
                    else:
                        st = "WARN"
            add("Nightly update", st, detail)
        else:
            add("Nightly update", "WARN", f"started {started[0] if started else '?'} — no DONE line yet" + (" · " + " | ".join(warns) if warns else ""))
    else:
        add("Nightly update", "FAIL", "no START line found in sachoki_update.log")
    # paper loop
    pl = _tail(os.path.join(LOGS, "sachoki_paperloop.log"), 60)
    last_start = max((i for i, l in enumerate(pl) if "paper_loop start" in l), default=None)
    if last_start is None:
        add("Paper loop", "FAIL", "no run in sachoki_paperloop.log")
    else:
        blk = "".join(pl[last_start:])
        when = pl[last_start][1:20]
        if "down — skip" in blk or "probes — skip" in blk:   # 2026-12-17: paper_loop.sh now retries 10× ("not answering after N probes")
            add("Paper loop", "FAIL", f"{when}: backend was down or not answering — skipped")
        elif "not mounted after" in blk:
            add("Paper loop", "FAIL", f"{when}: data volume (QUANT_RESEARCH SSD) not mounted — skipped")
        elif '"error"' in blk:
            err = re.findall(r'\{"error":\s*"([^"]+)"', blk)
            add("Paper loop", "FAIL", f"{when}: {err[0] if err else 'error'}")
        elif _last_take(pl[last_start:]).get("blocked"):
            # 2026-12-08: preflight blocked the auto-take (stale 1D bars after a failed nightly) — the loop ran but placed
            # nothing; the check used to say "OK, last run" because the reply was valid JSON.
            add("Paper loop", "FAIL", f"{when}: auto-take BLOCKED — {_last_take(pl[last_start:])['blocked'][:160]}")
        elif "auto-take curl exit" in blk or not _last_take(pl):
            # 2026-11-02: curl gave up at 260 s while the backend finished — an empty reply is not "OK, no candidates".
            # 2026-11-03: judge the run by runs.jsonl (the backend's own START/END for that day), not by "today": the check
            # used to say "no day_trace from today either" all the next morning although the 18:35 run had finished.
            run = (_rl_last().get("paper_loop.auto_take") or {})
            same_day = str(run.get("started", ""))[:10] == when[:10]
            tr = _trace_today(when[:10])
            fin = (f"{str(run.get('ended', ''))[11:16]}: {run.get('detail') or ''}"
                   + (f" · day_trace allocated {tr['funnel'].get('allocated')}, ordered {tr['funnel'].get('ordered')}" if tr else ""))
            if same_day and run.get("state") == "ok":
                add("Paper loop", "OK", f"{when}: curl reply empty, but the backend finished the auto-take at {fin}")
            elif same_day and run.get("state") == "running":
                add("Paper loop", "WARN", f"{when}: auto-take still running in the backend (started {str(run.get('started'))[11:16]})")
            elif same_day and run.get("state") in ("error", "abandoned"):
                add("Paper loop", "FAIL", f"{when}: auto-take {run.get('state')} in the backend — {run.get('detail') or ''}")
            else:
                add("Paper loop", "WARN", f"{when}: auto-take reply empty/timed out — no backend END for that day in runs.jsonl")
        else:
            # 2026-11-26: a run that waited for the nightly (11-26: started 05:18, waited 387 min, worked 11:46) showed only
            # its start time — name when the work finished and how long it waited.
            done = [l for l in pl[last_start:] if "paper_loop done" in l]
            waited = re.search(r"waited (\d+) min for the nightly", blk)
            if waited and done:
                add("Paper loop", "OK", f"last run {done[-1][1:20]} (started {when}, waited {waited.group(1)} min for the nightly)")
            else:
                add("Paper loop", "OK", f"last run {when}")
    # brain learn
    bl = _tail(os.path.join(LOGS, "sachoki_brainlearn.log"), 80)
    ls = max((i for i, l in enumerate(bl) if "brain_learn start" in l), default=None)
    if ls is None:
        add("Brain learn", "WARN", "no run in sachoki_brainlearn.log")
    else:
        blk = "".join(bl[ls:]); when = bl[ls][1:20]
        if "down — skip" in blk:
            add("Brain learn", "FAIL", f"{when}: backend was down — skipped")
        elif "FAILED" in blk or '"error"' in blk:
            add("Brain learn", "FAIL", f"{when}: a step failed (see sachoki_brainlearn.log)")
        elif "revalidate curl failed" in blk or any(
                "revalidate:" in bl[i] and (i + 1 >= len(bl) or not bl[i + 1].strip())
                for i in range(ls, len(bl))):
            add("Brain learn", "WARN", f"{when}: revalidate returned nothing (curl timeout)")
        else:
            add("Brain learn", "OK", f"last run {when}")
    # data freshness
    stores = {"anatomy_signals": "anatomy_signals.parquet", "evidence": "evidence.parquet", "lbal (UDN★/L-VX/OVD)": "lbal_signals.parquet",
              "vol7": "vol7_signals.parquet", "tc": "tc_signals.parquet", "layer_score (LSG)": "layer_score.parquet", "mt5": "mt5_signals.parquet"}
    stale = []
    for name, f in stores.items():
        m = _store_max(os.path.join(DATA, f))
        if m is None or m < dmax:
            stale.append(f"{name} {m or 'missing'}")
    cap = _j(os.path.join(BACKEND, "onehour_capit.json"), {}).get("as_of")
    if not cap or cap < dmax:
        stale.append(f"onehour_capit {cap or 'missing'}")
    mb = _j(os.path.join(DATA, "mass_bottom.json"), {}).get("as_of")
    if not mb or mb < dmax:
        stale.append(f"mass_bottom {mb or 'missing'}")
    # 📅 earnings_dates.json (weekly EDGAR refresh) — past live.FEED_MAX_AGE_D the post-report gate abstains
    try:
        from brain.live import FEED_MAX_AGE_D
        ef = os.path.join(DATA, "earnings_dates.json")
        age = (dt.datetime.now() - dt.datetime.fromtimestamp(os.path.getmtime(ef))).total_seconds() / 86400   # fraction, as live.py: 10.6 d = abstains
        if age > FEED_MAX_AGE_D:
            stale.append(f"earnings_dates refreshed {age:.0f} d ago (📅 gate abstains)")
    except OSError:
        stale.append("earnings_dates missing")
    # 2026-12-08: the stores were compared only with the DB's own last date, so a DB stuck on 12-04 after a failed
    # nightly read "all live stores current". Compare the DB with the last complete US session too (live.preflight).
    try:
        from brain.live import preflight
        pf = preflight()
        if not pf.get("ok"):
            stale.insert(0, f"1D DB behind the last session {pf.get('expected')} (auto-take blocked)")
    except Exception as e:
        stale.insert(0, f"session check failed: {e}"[:120])
    add("Data freshness", "OK" if not stale else "WARN", f"DB last session {dmax}" + (" · behind: " + ", ".join(stale) if stale else " · all live stores current"))
    # 🫀 heartbeat (brain/heartbeat.py, launchd 11:30 / 20:30)
    hb = _j(os.path.join(OUT, "heartbeat.json"), {})
    try:
        # the stored result is a snapshot (11:30 / 20:30); show the nightly + data checks as they are NOW
        from brain.heartbeat import run as _hb
        live = _hb("morning", write=False)
        if hb.get("at", "")[:10] != dt.date.today().isoformat() or hb.get("mode") == "morning":
            hb = dict(live, at=live["at"], mode="live")
    except Exception:
        pass
    if hb:
        lvl = {"green": "OK", "yellow": "WARN", "red": "FAIL"}.get(hb.get("status"), "WARN")
        add("Heartbeat", lvl, f"{hb.get('at', '?')[:16]} {hb.get('mode', '')}: " +
            ("; ".join(p_["msg"] for p_ in hb.get("problems", [])) or "all checks green"))
    else:
        add("Heartbeat", "WARN", "no heartbeat yet")
    # 📗 a session the evening routine missed (2026-12-24: the app failed to start it) leaves no FULL decisions
    try:
        from brain.heartbeat import full_missed
        miss = full_missed(dt.date.today())
        add("FULL decisions", "WARN" if miss else "OK", f"no 📗 FULL decisions on {', '.join(miss)} (last 5 sessions) — the evening routine did not run or did not finish"
            if miss else "logged on each of the last 5 sessions")
    except Exception as e:
        add("FULL decisions", "WARN", f"check failed: {e}"[:120])
    # 📈 drift detector (brain/drift.py, BRAIN_DRIFT_V2 723b0b928df4c88d; 🔵 watch is shown, never a WARN)
    dr = _j(os.path.join(OUT, "drift.json"), [])
    if isinstance(dr, list) and dr:
        red = [r["setup"] for r in dr if r.get("status_code") == "broken"]
        yel = [r["setup"] for r in dr if r.get("status_code") == "weakening"]
        blu = [r["setup"] for r in dr if r.get("status_code") == "watch"]
        # a 🟡 setup whose size cut the user already approved (loopclose → overrides.json) is handled, not a pending warning
        ov = _j(os.path.join(HERE, "overrides.json"), {})
        done = [x for x in yel if float((ov.get(x) or {}).get("mult", 1)) < 1]
        open_y = [x for x in yel if x not in done]
        ytxt = ", ".join([f"{x} ×{ov[x]['mult']:g} ✅ (approved {ov[x].get('approved', '?')})" for x in done] + open_y)
        # a 🔴 setup the user already paused (approved mult 0 → gate_override vetoes it) is handled, not a standing FAIL
        red_done = [x for x in red if float((ov.get(x) or {}).get("mult", 1)) <= 0]
        open_r = [x for x in red if x not in red_done]
        rtxt = ", ".join([f"{x} ×0 ✅ (approved {ov[x].get('approved', '?')})" for x in red_done] + open_r)
        add("Setup drift", "FAIL" if open_r else ("WARN" if open_y else "OK"),
            f"🔴 {len(red)} broken [{rtxt}] · 🟡 {len(yel)} weakening [{ytxt}] · 🔵 {len(blu)} watch {blu[:7]} (V2, built {dr[0].get('built')})")
    return rows


@_rl_logged("daily_report")
def main() -> None:
    os.makedirs(OUT, exist_ok=True)
    today = dt.date.today().isoformat()
    book = _j(os.path.join(HERE, "book.json"), {"starting_capital": 10000.0, "positions": [], "closed": []})
    arch = []
    for f in sorted(glob.glob(os.path.join(HERE, "book_archive_*.json"))):
        arch += _j(f, {}).get("closed", [])
    pos = book.get("positions", [])
    dmax, closes = _db_max_and_closes([p["ticker"] for p in pos])
    start = float(book.get("starting_capital", 10000.0))
    realized = round(sum(float(t.get("pnl") or 0) for t in book.get("closed", [])), 2)
    prow, unreal = [], 0.0
    for p in pos:
        c, d = closes.get(p["ticker"], (None, None))
        u = (c - p["entry"]) * p["shares"] if c else 0.0
        unreal += u
        prow.append({"ticker": p["ticker"], "edge": p.get("edge_title") or p.get("edge"), "opened": p.get("opened"),
                     "entry": p["entry"], "stop": p.get("stop"), "shares": p["shares"], "last": c, "last_date": d,
                     "unrealized": round(u, 2), "unrealized_pct": round((c / p["entry"] - 1) * 100, 2) if c else None})
    # 📈 per-trade backtest win-rate + realized percentile come from execution_audit (built nightly); the journal only
    # stamps them on trades closed after 2026-10, so reading them off the book left expected_wins 0 / mean_pctile None
    aud = {(r.get("ticker"), r.get("opened"), r.get("closed")): r
           for r in (_j(os.path.join(OUT, "execution_audit.json"), {}) or {}).get("trades", [])
           if r.get("book") == "STRICT" and r.get("state") == "closed"}
    closed = []
    for t in arch + book.get("closed", []):
        a = aud.get((t.get("ticker"), t.get("opened"), t.get("closed")), {})
        closed.append({"ticker": t.get("ticker"), "edge": t.get("edge"), "opened": t.get("opened"), "closed": t.get("closed"),
                       "pnl": round(float(t.get("pnl") or 0), 2),
                       "reason": t.get("reason") or t.get("exit_reason") or t.get("verdict") or "",
                       "book": "archive" if t in arch else "current",
                       "hist_win": (t.get("expected") or {}).get("win", a.get("hist_win")),
                       "pctile": t.get("pctile", a.get("pctile"))})
    # latest auto-take
    pl = _tail(os.path.join(LOGS, "sachoki_paperloop.log"), 60)
    _st = [l for l in pl if "paper_loop start" in l]                # the trace of the LAST run's day, not of "today"
    take = _last_take(pl) or _take_from_trace(_trace_today(_st[-1][1:11] if _st else None))
    dec = []
    for k, label in (("taken", "taken"), ("placed", "pullback order"), ("skipped", "skipped"), ("expired", "expired")):
        for x in take.get(k, []) or []:
            dec.append({"ticker": x.get("ticker"), "action": label, "edge": x.get("edge"),
                        "level": x.get("below") or x.get("entry"), "shares": x.get("shares"),
                        "why": x.get("why") or x.get("reason") or ""})
    # 📗 Brain-FULL (2026-10-24): the second paper book — its account and today's decisions
    full_acct, full_today = {}, []
    try:
        from brain.fullbook import full_book, FULL_LOG
        from brain import journal as _jr
        with full_book():
            full_acct = _jr.account_state()
        full_today = [e for e in _j(FULL_LOG, []) if e.get("date") == today]
    except Exception as e:
        full_acct = {"error": str(e)[:120]}
    for e in full_today:
        dec.append({"ticker": e.get("ticker"), "action": f"FULL {e.get('action')} ×{e.get('size') or ''}".strip(),
                    "edge": e.get("edge"), "level": None, "shares": None,
                    "why": f"{e.get('result', '')} — {e.get('reason', '')}"[:300]})
    # 📘 STRICT vs 📗 FULL — one row per book, same accounting (realized + open positions at the latest DB close)
    def _book_row(name, doc, decisions_today):
        ps = doc.get("positions", []); cl = doc.get("closed", [])
        _, cc = _db_max_and_closes([q["ticker"] for q in ps])
        un = sum(((cc.get(q["ticker"], (None, None))[0] or q["entry"]) - q["entry"]) * q["shares"] for q in ps)
        rz = sum(float(t.get("pnl") or 0) for t in cl); st = float(doc.get("starting_capital", 10000.0))
        w = sum(1 for t in cl if float(t.get("pnl") or 0) > 0)
        return {"book": name, "equity": round(st + rz + un, 2), "return_pct": round((rz + un) / st * 100, 2),
                "realized": round(rz, 2), "unrealized": round(un, 2), "open_positions": len(ps), "closed_trades": len(cl),
                "wins": w, "win_rate": round(w / len(cl) * 100, 1) if cl else None, "decisions_today": decisions_today}
    compare = [_book_row("📘 STRICT", book, len(take.get("placed", []) or []) + len(take.get("skipped", []) or [])),
               _book_row("📗 FULL", _j(os.path.join(HERE, "book_full.json"), {"starting_capital": 10000.0, "positions": [], "closed": []}),
                         len(full_today))]
    # 📗 FULL open positions at the latest DB close (the Brain panel's overview shows both books — user 2026-11-01)
    fdoc = _j(os.path.join(HERE, "book_full.json"), {"positions": []}); fpos = fdoc.get("positions", [])
    _, fcl = _db_max_and_closes([q["ticker"] for q in fpos])
    prow_full = []
    for p in fpos:
        c, d = fcl.get(p["ticker"], (None, None))
        u = (c - p["entry"]) * p["shares"] if c else 0.0
        prow_full.append({"ticker": p["ticker"], "edge": p.get("edge_title") or p.get("edge"), "opened": p.get("opened"),
                          "entry": p["entry"], "stop": p.get("stop"), "shares": p["shares"], "last": c, "last_date": d,
                          "unrealized": round(u, 2), "unrealized_pct": round((c / p["entry"] - 1) * 100, 2) if c else None})
    health = health_rows(dmax)
    status = "FAIL" if any(h["status"] == "FAIL" for h in health) else ("WARN" if any(h["status"] == "WARN" for h in health) else "OK")
    equity = round(start + realized + unreal, 2)
    summary = [{"as_of": today, "db_session": dmax, "status": status, "equity": equity, "start_capital": start,
                "realized": realized, "unrealized": round(unreal, 2), "open_positions": len(pos), "closed_trades": len(closed),
                "wins": sum(1 for t in closed if t["pnl"] > 0), "candidates": take.get("n_allocated"),
                "eligible": _eligible_today(take.get("as_of")),   # rule-book candidates incl. slot-blocked (full_candidates.json)
                "taken_today": len(take.get("taken", []) or []), "orders_placed": len(take.get("placed", []) or []),
                # 2026-12-15: MTM like STRICT's equity / compare / history (account_state's "equity" is realized-only)
                "full_equity": full_acct.get("equity_mtm", full_acct.get("equity")),
                "full_equity_realized": full_acct.get("equity"), "full_open": full_acct.get("open_positions"),
                "full_closed": full_acct.get("n_closed"), "full_realized": full_acct.get("realized_pnl"),
                "full_decisions_today": len(full_today),
                "closed_current": sum(1 for t in closed if t["book"] == "current"),   # realized counts these only
                "expected_wins": round(sum(t.get("hist_win") or 0 for t in closed), 1),
                "mean_pctile": (round(sum(t["pctile"] for t in closed if t.get("pctile") is not None) /
                                      max(1, sum(1 for t in closed if t.get("pctile") is not None)), 1)
                                if any(t.get("pctile") is not None for t in closed) else None)}]
    hist = [h for h in _j(os.path.join(OUT, "history.json"), []) if h.get("date") != today]
    # both books measured from the same day: STRICT's equity on the last report before FULL started vs FULL's $10k
    try:
        from brain.fullbook import FULL_START
    except Exception:
        FULL_START = "2026-10-26"
    _pre = [h for h in hist if h.get("date", "") < FULL_START]
    _base = {"📘 STRICT": (_pre[-1]["equity"] if _pre else compare[0]["equity"]), "📗 FULL": 10000.0}
    spy = _spy_closes()
    spy0, spy1 = _spy_before(spy, FULL_START), (spy.get(dmax) or _spy_before(spy, today))
    spy_pct = round((spy1 / spy0 - 1) * 100, 2) if spy0 and spy1 and today >= FULL_START else None
    for r in compare:
        b0 = _base[r["book"]] if today >= FULL_START else r["equity"]       # before the start both read 0
        r["since_full_start"] = round(r["equity"] - b0, 2)
        r["since_full_start_pct"] = round((r["equity"] / b0 - 1) * 100, 2) if b0 else None
        r["full_start"] = FULL_START
        # 📏 the yardstick: SPY over the same days (close before FULL_START → the session the books are marked at)
        r["spy_since_start_pct"] = spy_pct
        r["vs_spy_pp"] = round(r["since_full_start_pct"] - spy_pct, 2) if spy_pct is not None and r["since_full_start_pct"] is not None else None
    hist.append({"date": today, "equity": equity, "realized": realized, "unrealized": round(unreal, 2), "open_positions": len(pos),
                 "equity_full": compare[1]["equity"]})
    hist.sort(key=lambda r: r["date"])
    for h in hist:                      # SPY as $10,000 on FULL_START (the FULL book's base) — filled for old rows too
        c_ = spy.get(dmax) if h["date"] == today else _spy_before(spy, h["date"])
        h["spy"] = c_
        h["equity_spy"] = round(10000.0 * c_ / spy0, 2) if c_ and spy0 else None
    # 📏 "is this normal?" band (brain/band.py, 2026-11-26): where both books sit inside 20 years of the same 10-slot account
    # (2004-21 replay) after the same number of sessions, started in the same SPY state (above / below its EMA200).
    band = [{"L": 0, "cut": "—", "n": 0}]
    try:
        from brain import band as _band
        import pandas as _pd
        ks = sorted(spy)
        d0 = max(k for k in ks if k < FULL_START)
        _s = _pd.Series({k: spy[k] for k in ks}); _e = _s.ewm(span=200, adjust=False).mean()
        cut_ = "down" if _s[d0] < _e[d0] else "up"
        band = _band.band_rows(cut_)
        sess = [k for k in ks if k > d0]
        pos_of = {k: i + 1 for i, k in enumerate(sess)}             # session k → L (sessions since the start close)
        by_L = {r["L"]: r for r in band}
        base_strict = _base["📘 STRICT"]
        for h in hist:
            mark = dmax if h["date"] == today else max([k for k in ks if k < h["date"]], default=None)
            L_ = pos_of.get(mark) if mark else None
            if not L_ or L_ not in by_L or not h.get("spy") or not spy0:
                continue
            sp = (h["spy"] / spy0 - 1) * 100
            row = by_L[L_]
            if h.get("equity") and base_strict:
                a = (h["equity"] / base_strict - 1) * 100
                row["live_strict_abs"], row["live_strict_ex"] = round(a, 2), round(a - sp, 2)
            if h.get("equity_full"):
                a = (h["equity_full"] / 10000.0 - 1) * 100
                row["live_full_abs"], row["live_full_ex"] = round(a, 2), round(a - sp, 2)
        L_now = pos_of.get(dmax)
        for r in compare:
            if L_now and r.get("since_full_start_pct") is not None and spy_pct is not None:
                lv = _band.live(100.0, 100.0 + r["since_full_start_pct"], 100.0, 100.0 + spy_pct, L_now, cut_)
                r.update({"band_L": lv["L"], "band_cut": cut_, "band_pct": lv["pct_abs"], "band_pct_vs_spy": lv["pct_ex"],
                          "band_p5": lv["abs_p5"], "band_p50": lv["abs_p50"], "band_p95": lv["abs_p95"],
                          "band_vs_spy_p5": lv["ex_p5"], "band_vs_spy_p50": lv["ex_p50"], "band_vs_spy_p95": lv["ex_p95"]})
        if L_now and summary:
            st_ = next((r for r in compare if r["book"] == "📘 STRICT"), {})
            summary[0].update({"band_L": L_now, "band_cut": cut_, "band_pct": st_.get("band_pct"),
                               "band_pct_vs_spy": st_.get("band_pct_vs_spy")})
        band = [r for r in band if r["L"] <= max(60, (L_now or 0) + 20)]
    except Exception as e:
        print(f"band failed: {e}"[:200])
    notes = [dict(n, source="routine") for n in _j(os.path.join(OUT, "notes_today.json"), [])]
    cut = (dt.date.today() - dt.timedelta(days=7)).isoformat()
    for e in _j(os.path.join(HERE, "learning.json"), []):
        if str(e.get("date", "")) >= cut:
            notes.append({"date": e.get("date"), "kind": e.get("kind"), "text": (e.get("observation") or "") + (" → " + e["action"] if e.get("action") else ""),
                          "source": "brain log"})
    # the dashboard's file datasets refuse an empty array ("no rows") — an empty table is one placeholder row
    if not dec:
        dec = [{"ticker": "—", "action": "none", "edge": "", "level": None, "shares": None,
                "why": take.get("error") or "no candidates in the last paper-loop run"}]
    if not prow:
        prow = [{"ticker": "—", "edge": "no open positions", "opened": None, "entry": None, "stop": None, "shares": None,
                 "last": None, "last_date": None, "unrealized": None, "unrealized_pct": None}]
    if not closed:
        closed = [{"ticker": "—", "edge": "no closed trades", "opened": None, "closed": None, "pnl": None, "reason": "", "book": ""}]
    if not notes:
        notes = [{"date": today, "kind": "observation", "text": "no notes", "source": "routine"}]
    for i, r in enumerate(notes):
        r["id"] = f"n{i + 1}"
    for i, r in enumerate(dec):
        r["id"] = f"d{i + 1}"
    for i, r in enumerate(closed):
        r["id"] = f"c{i + 1}"
    for name, rows in (("summary", summary), ("history", hist), ("health", health), ("positions", prow), ("decisions", dec),
                       ("closed", closed), ("notes", notes), ("compare", compare), ("positions_full", prow_full), ("band", band)):
        tmp = os.path.join(OUT, name + ".json.tmp")
        with open(tmp, "w") as f:
            json.dump(rows, f, ensure_ascii=False, default=str)
        os.replace(tmp, os.path.join(OUT, name + ".json"))
    # 📙 shadow book (brain/shadow.py, 2026-11-02): refresh its report from the files (no bars read here)
    try:
        from brain.shadow import write_report as _shadow_report
        _shadow_report()
    except Exception:
        pass
    # 🎯 answer quality (brain/answers.py, 2026-11-01): score the answer ledger + the FULL decision audit
    try:
        from brain.answers import score as _ans_score
        _ans_score()
    except Exception as e:
        print(f"answer score failed: {e}"[:200])
    # 🎭 settle the storyteller's predictions (brain/stories.py)
    try:
        from brain.stories import score as _st_score
        _st_score()
    except Exception as e:
        print(f"stories score failed: {e}"[:200])
    # 🔁 proposals from the monitors (brain/loopclose.py) — refreshed with every report, applied only after the user's yes
    try:
        from brain.loopclose import refresh as _lc
        _lc()
    except Exception as e:
        print(f"loopclose failed: {e}"[:200])
    # 📈 E1 paper book + the latest E1 events list (2026-11-29, user ✅) — reports/brain_daily/e1book.json, read by the routine
    try:
        from brain.e1book import overview as _e1ov
        with open(os.path.join(OUT, "e1book.json"), "w") as f:
            json.dump(_e1ov(), f, ensure_ascii=False, default=str)
    except Exception as e:
        print(f"e1book report failed: {e}"[:200])
    print(json.dumps({"status": status, "equity": equity, "health": health, "decisions": len(dec), "notes": len(notes)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
