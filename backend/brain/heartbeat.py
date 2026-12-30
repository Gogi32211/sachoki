"""brain/heartbeat.py — 🫀 is the Brain actually alive? (2026-10-24, user: priorities 2 → 1 → 3, "паралельно").

The Brain died silently twice (auto-take crashed on every candidate 08-11..10-22, revalidate timed out from 09-04) and
nobody saw it for months. This module checks the concrete traces each part leaves, with a hard rule per check, and
returns green / yellow / red. It never changes anything; it only reads logs, files and the DB.

Run by heartbeat.sh (launchd com.sachoki.heartbeat) through /api/brain/heartbeat — the backend has the disk access —
twice a day:
  morning  Tue-Sat 11:30 Tbilisi  nightly update, data freshness, nightly stores, brain_learn (11:00)
  evening  Mon-Fri 20:30 Tbilisi  paper loop (18:35), the daily routine (19:15), FULL book decisions
A red or yellow result raises a macOS notification (heartbeat.sh) and is written to reports/brain_daily/heartbeat.json
(+ heartbeat_history.json) for the Brain Daily dashboard.
"""
from __future__ import annotations
from .runlog import logged as _rl_logged

import datetime as dt
import json
import os
import re

_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(_DIR))
LOGS = os.path.expanduser("~/Library/Logs")
REPORTS = os.path.join(ROOT, "reports", "brain_daily")
OUT = os.path.join(REPORTS, "heartbeat.json")
HIST = os.path.join(REPORTS, "heartbeat_history.json")

# NYSE full-day holidays (observed dates). Extend each December.
NYSE_HOLIDAYS = {
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19", "2026-07-03", "2026-09-07",
    "2026-11-26", "2026-12-25",
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18", "2027-07-05", "2027-09-06",
    "2027-11-25", "2027-12-24",
}
FULL_START = "2026-10-26"
KNN_FWD_FROM = "2026-10-26"


def is_session(d: dt.date) -> bool:
    return d.weekday() < 5 and d.isoformat() not in NYSE_HOLIDAYS


def last_session_before(d: dt.date) -> dt.date:
    x = d - dt.timedelta(days=1)
    while not is_session(x):
        x -= dt.timedelta(days=1)
    return x


def sessions_back(d: dt.date, n: int) -> list:
    out, x = [], d
    while len(out) < n:
        if is_session(x):
            out.append(x)
        x -= dt.timedelta(days=1)
    return out


def _tail(path: str, nbytes: int = 400_000) -> str:
    try:
        with open(path, "rb") as f:
            f.seek(0, 2); size = f.tell(); f.seek(max(0, size - nbytes))
            return f.read().decode("utf-8", "replace")
    except Exception:
        return ""


def _mtime_date(path: str):
    try:
        return dt.datetime.fromtimestamp(os.path.getmtime(path))
    except Exception:
        return None


def _jload(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


class _Checks:
    def __init__(self):
        self.rows = []

    def add(self, name: str, level: str, msg: str):
        self.rows.append({"check": name, "level": level, "msg": msg})


def _update_running() -> bool:
    import subprocess
    try:
        return subprocess.run(["pgrep", "-f", "update_all.sh"], capture_output=True).returncode == 0
    except Exception:
        return False


# ── morning ───────────────────────────────────────────────────────────────────────────────────────────────────
def nightly_failed_stages(txt: str) -> list:
    """The '⚠ … failed' lines of the last finished nightly. update_all.sh ends "STATUS: PASS" when only non-critical stages
    failed (each keeps yesterday's store); on 2026-12-23 the lake + 3 stores failed on an SSD I/O error under a green check."""
    done = txt.rfind("DONE — STATUS")
    if done < 0:
        return []
    out = []
    for m in re.finditer(r"^\s*⚠\ufe0f?\s+(.*\bfailed\b.*)$", txt[max(0, txt.rfind("START full daily update", 0, done)):done], re.M):
        s = re.split(r"\s*[:(;]|\s+failed\b", m.group(1).strip())[0].strip()
        if s and s not in out:
            out.append(s)
    return out


def lake_heal_end(day: str) -> str | None:
    """End time of a same-day re-run of the failed lake / store stages (~/Library/Logs/sachoki_lakeheal_YYYYMMDD.log) whose
    LAST run finished clean ('=== end fail=0 …'); None = no heal, still running, or a stage failed again."""
    marks = re.findall(r"^=== (.*)$", _tail(os.path.join(LOGS, f"sachoki_lakeheal_{day.replace('-', '')}.log"), 6_000_000), re.M)
    m = re.match(r"end fail=0 .*?(\d{2}:\d{2}):\d{2}", marks[-1]) if marks else None
    return m.group(1) if m else None


def _nightly(C: _Checks, today: dt.date):
    txt = _tail(os.path.join(LOGS, "sachoki_update.log"), 6_000_000)   # a whole run: failed stages sit far above DONE
    m = list(re.finditer(r"(\d{4}-\d{2}-\d{2}) [\d:]+ \S+ DONE — STATUS: (\w+)", txt))
    if not m:
        C.add("nightly", "red", "no 'DONE — STATUS' line in sachoki_update.log"); return
    d, st = m[-1].group(1), m[-1].group(2)
    # d > today is fine: before 11:30 `today` is yesterday, and this morning's run may already be DONE (2026-11-05 red bug)
    if d < today.isoformat() and _update_running():
        # a long nightly (10-27: 03:00 → 13:20) is still working at 11:30 — late, not dead
        C.add("nightly", "yellow", f"nightly update still running (last DONE {d}, {st}); re-checked at 20:30")
    elif d < today.isoformat():
        C.add("nightly", "red", f"nightly update did not finish today (last DONE {d}, {st})")
    elif st == "PASS":
        bad = nightly_failed_stages(txt)
        healed = lake_heal_end(d) if bad else None
        if healed:
            C.add("nightly", "green", f"nightly PASS {d}; {len(bad)} failed stage(s) healed {healed}: " + ", ".join(bad[:6]))
        elif bad:
            C.add("nightly", "yellow", f"nightly PASS {d}, but {len(bad)} stage(s) failed and kept the previous store: " + ", ".join(bad[:6]))
        else:
            C.add("nightly", "green", f"nightly PASS {d}")
    else:
        # a same-day heal (~/Library/Logs/sachoki_heal_YYYYMMDD.log: dual writer re-run + the skipped stages) that ended with
        # the 1H/4H trust gate PASS repairs a DEGRADED night — say both, so the failure is not hidden (2026-11-05: Massive 502s)
        heal = _tail(os.path.join(LOGS, f"sachoki_heal_{d.replace('-', '')}.log"))
        end = re.search(r"=== heal end \w+ \w+\s+\d+ ([\d:]+)", heal or "")
        if end and "VERDICT: PASS" in heal and "gate FAILED again" not in heal:
            C.add("nightly", "green", f"nightly {d} {st} → healed {end.group(1)[:5]} (1H/4H gate PASS, skipped stages re-run)")
        else:
            C.add("nightly", "yellow", f"nightly finished {d} with STATUS {st}")


def _data_fresh(C: _Checks, today: dt.date) -> str | None:
    try:
        import duckdb
        from studio.paths import db_path
        a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
        mx = str(a.execute("SELECT max(date) FROM bars WHERE universe<>'index'").fetchone()[0])[:10]
        a.close()
    except Exception as e:
        C.add("data_fresh", "red", f"DB unreadable: {str(e)[:120]}"); return None
    want = last_session_before(today).isoformat()
    if mx >= want:
        C.add("data_fresh", "green", f"bars up to {mx}")
    else:
        C.add("data_fresh", "red", f"bars end {mx}, expected {want}")
    return mx


def _stores(C: _Checks, today: dt.date, db_max: str | None):
    for label, rel in (("evidence store", "data/evidence.parquet"), ("weekly context", "data/weekly_ctx.parquet"),
                       ("pump analogs", "data/pumps/latest.json")):
        t = _mtime_date(os.path.join(ROOT, rel))
        if t is None:
            C.add("stores", "red", f"{label}: file missing ({rel})")
        elif t.date() < today:
            C.add("stores", "yellow", f"{label}: not rebuilt today (last {t:%Y-%m-%d %H:%M})")
    if db_max and db_max >= KNN_FWD_FROM:
        p = os.path.join(ROOT, "data", "knn_fwd", f"preds_{db_max}.parquet")
        if not os.path.exists(p):
            C.add("stores", "yellow", f"kNN forward log missing for {db_max} (sealed experiment loses that day)")
    if not any(r["check"] == "stores" for r in C.rows):
        C.add("stores", "green", "nightly stores rebuilt today")


def _learn(C: _Checks, today: dt.date):
    # widen the tail until a run start is in it: the Saturday miner prints one ~50 KB JSON line, so a fixed 60 KB tail
    # lost the 'start' line on 2026-12-05 and showed a clean run as 'no brain_learn run' (false red)
    for n in (60_000, 600_000, 6_000_000):
        txt = _tail(os.path.join(LOGS, "sachoki_brainlearn.log"), n)
        starts = [m.start() for m in re.finditer(r"\[(\d{4}-\d{2}-\d{2})[^\]]*\] brain_learn start", txt)]
        if starts:
            break
    if not starts:
        C.add("learn", "red", "no brain_learn run in the log"); return
    last = txt[starts[-1]:]
    d = re.search(r"\[(\d{4}-\d{2}-\d{2})", last).group(1)
    if d < today.isoformat():
        C.add("learn", "red", f"brain_learn did not run today (last {d})"); return
    bad = re.findall(r"(\w+) curl failed rc=(\d+)", last)
    if bad:
        C.add("learn", "red", "brain_learn: " + ", ".join(f"{k} failed rc={rc}" + (" (timeout)" if rc == "28" else
                                                                                       " (empty reply — backend dropped)" if rc == "52" else "")
                                                         for k, rc in bad))
    elif '"error"' in last:
        C.add("learn", "red", "brain_learn: an endpoint returned an error")
    else:
        C.add("learn", "green", f"brain_learn ok {d}")


def _zero_alloc_reason(today: dt.date) -> str | None:
    """0 allocated is healthy when today's day_trace (live.auto_take, 18:35) shows candidates passed the gates but the book had
    no free order slot / portfolio room, or the regime switched trading off. Anything else stays a yellow warning."""
    try:
        t = json.load(open(os.path.join(REPORTS, "day_trace.json")))
    except Exception:
        return None
    if str(t.get("built", ""))[:10] != today.isoformat():
        return None
    f, st = t.get("funnel", {}) or {}, t.get("stages", {}) or {}
    if float((t.get("regime") or {}).get("risk_mult", 1) or 0) == 0:
        return "0 allocated — regime switched trading off today"
    room = int(st.get("not_allocated", 0)) + sum(1 for r in t.get("rows", []) if r.get("stage") == "sizing" and "room" in str(r.get("reason", "")))
    if int(f.get("passed_gates", 0)) > 0 and room > 0:
        thr = [r.get("reason") for r in t.get("rows", []) if "drawdown throttle" in str(r.get("reason", ""))]
        if thr:
            return f"0 allocated — {thr[0].split(':')[0]}: {f.get('passed_gates')} passed the gates, the throttled book is full"
        return f"0 allocated — book full: {f.get('passed_gates')} passed the gates, no free slot / portfolio room"
    return None


# ── evening ───────────────────────────────────────────────────────────────────────────────────────────────────
def _paper_loop(C: _Checks, today: dt.date, now: dt.datetime | None = None):
    txt = _tail(os.path.join(LOGS, "sachoki_paperloop.log"))
    # a loop that woke late can start after midnight Tbilisi (NYSE closes 00:00 / 01:00): 12-28's loop ran 12-29 00:56
    nxt_d = (today + dt.timedelta(days=1)).isoformat()
    starts = [m.start() for m in re.finditer(r"\[(?:" + today.isoformat() + r" (?!0[0-5])|" + nxt_d + r" 0[0-5])[^\]]*\] paper_loop start", txt)]
    if not starts:
        C.add("paper_loop", "red", "paper loop did not run today (18:35)"); return
    seg = txt[starts[-1]:]
    nxt = seg.find("paper_loop start", seg.find("\n") + 1)
    if nxt > 0:
        seg = seg[:seg.rfind("\n", 0, nxt) + 1]
    if "backend" in seg and "skip" in seg and ("down" in seg or "not answering after" in seg):   # 2026-12-17 retry wording
        C.add("paper_loop", "red", "paper loop skipped: backend was down at 18:35"); return
    if "not mounted after" in seg:
        C.add("paper_loop", "red", "paper loop skipped: data volume (QUANT_RESEARCH SSD) not mounted"); return
    if "paper_loop done" not in seg:
        t0 = dt.datetime.strptime(re.match(r"\[([\d-]+ [\d:]+)", seg).group(1), "%Y-%m-%d %H:%M:%S")
        if dt.timedelta(0) <= (now or dt.datetime.now()) - t0 < dt.timedelta(minutes=60):   # started together on a late wake
            C.add("paper_loop", "yellow", f"paper loop still running (started {t0:%H:%M})"); return
        C.add("paper_loop", "red", "paper loop started but never finished"); return
    errs = re.findall(r'\{"error":\s*"([^"]{0,120})', seg)
    if errs:
        C.add("paper_loop", "red", "auto-close/auto-take error: " + errs[0])
    m = re.search(r'"n_allocated":\s*(\d+)', seg)
    if m and int(m.group(1)) == 0:
        why = _zero_alloc_reason(today)
        if why:
            C.add("decisions", "green", why)
        else:
            C.add("decisions", "yellow", "0 candidates allocated today (bad regime / season, or a broken spine)")
    elif m:
        C.add("decisions", "green", f"{m.group(1)} candidates allocated")
    if not errs:
        C.add("paper_loop", "green", "paper loop ran clean")


def _fills(C: _Checks, today: dt.date):
    txt = _tail(os.path.join(LOGS, "sachoki_paperloop.log"), 2_000_000)
    win = sessions_back(today, 15)
    days = {d.isoformat() for d in win}
    old = {d.isoformat() for d in win[5:]}            # orders placed > 5 sessions ago have run their 5-bar life
    placed_days = set()
    for m in re.finditer(r"\[(\d{4}-\d{2}-\d{2})[^\]]*\] auto-take:\n(.*)", txt):
        if m.group(1) in old and re.search(r'"placed":\s*\[\s*\{', m.group(2)):
            placed_days.add(m.group(1))
    book = _jload(os.path.join(_DIR, "book.json"), {})
    opened = {p.get("opened") for p in (book.get("positions") or []) + (book.get("closed") or []) if isinstance(p, dict)}
    # 2026-12-25: with 10/10 slots an order that reaches its price is expired as "filled on … but all 10 slots are taken"
    # (pending.py) — the pullback rule works, there is just no room (12-24 evening: a false yellow after 15 full sessions)
    no_slot = sum(len(re.findall(r'"why":\s*"filled on [^"]*slots are taken', m.group(2)))
                  for m in re.finditer(r"\[(\d{4}-\d{2}-\d{2})[^\]]*\] auto-take:\n(.*)", txt) if m.group(1) in days)
    if placed_days and not (opened & days) and no_slot:
        C.add("fills", "green", f"no new position in 15 sessions because the slots are full: {no_slot} order(s) reached their price but had no slot")
    elif placed_days and not (opened & days):
        C.add("fills", "yellow", f"orders placed on {len(placed_days)} session(s) 6-15 sessions ago, none filled in 15 sessions — check the pullback rule / pending")
    else:
        C.add("fills", "green", "fills consistent with orders")


def full_missed(today: dt.date, n: int = 5) -> list:
    """the last n finished sessions (before today) with no 📗 FULL decision logged, oldest first. A day on which the
    evening routine never ran is visible only in that evening's heartbeat; the next run read "all green" (2026-12-25)."""
    log = _jload(os.path.join(_DIR, "full_log.json"), [])
    have = {e.get("date") for e in log if isinstance(e, dict)}
    return sorted(d.isoformat() for d in sessions_back(today - dt.timedelta(days=1), n)
                  if d.isoformat() >= FULL_START and d.isoformat() not in have)


def _routine(C: _Checks, today: dt.date, now: dt.datetime):
    # summary.json is rebuilt in step 1, before the routine's own work — a run that stalls after step 1 still
    # stamps it. notes_today.json is written only in step 4 by the routine itself, so it is the completion mark.
    t = _mtime_date(os.path.join(REPORTS, "summary.json"))
    tn = _mtime_date(os.path.join(REPORTS, "notes_today.json"))
    notes = _jload(os.path.join(REPORTS, "notes_today.json"), [])
    noted = any(isinstance(n, dict) and n.get("date") == today.isoformat() for n in (notes if isinstance(notes, list) else []))
    if t is None or t.date() < today or t.hour < 19:
        C.add("routine", "red", f"daily routine (19:15) did not publish today (summary.json {t:%Y-%m-%d %H:%M})" if t else
              "daily routine: summary.json missing")
    elif tn is None or tn.date() < today or tn.hour < 19 or not noted:
        # notes written before 19:00 come from the previous day's late run (11-04 run finished 11-05 06:43 with notes
        # dated 11-05, so the stalled 11-05 19:15 run read green)
        # 45 min, not the loop's 60: the 20:30 heartbeat must still catch a run that started late (19:29) and stalled
        if dt.timedelta(0) <= now - t < dt.timedelta(minutes=45):   # 2026-12-29 19:34: red 5 min after the start
            C.add("routine", "yellow", f"daily routine still running (started {t:%H:%M})")
        else:
            C.add("routine", "red", f"daily routine started {t:%H:%M} (summary.json) but wrote no notes after 19:00 today — stalled before step 4")
    else:
        C.add("routine", "green", f"routine finished {tn:%H:%M} (notes written)")
    if today.isoformat() >= FULL_START:
        log = _jload(os.path.join(_DIR, "full_log.json"), [])
        if not any(e.get("date") == today.isoformat() for e in log if isinstance(e, dict)):
            C.add("full_book", "yellow", "📗 FULL book: no decision logged today")
        else:
            C.add("full_book", "green", "📗 FULL decisions logged")


@_rl_logged("heartbeat")
def run(mode: str = "auto", now: dt.datetime | None = None, write: bool = True) -> dict:
    now = now or dt.datetime.now()
    today = now.date()
    if mode == "auto":
        # ny_jobs runs the evening check until the NYSE close = up to 01:00 Tbilisi. 2026-12-29 00:56 (Mac asleep all evening)
        # it fell into "morning" and read green, although the loop was 6 h late and the routine had not run
        late = now.hour < 2 and is_session(today - dt.timedelta(days=1))
        if late:
            today -= dt.timedelta(days=1)
        mode = "evening" if now.hour >= 15 or late else "morning"
    C = _Checks()
    if mode == "morning":
        if now.hour * 60 + now.minute < 11 * 60 + 30:
            # before the 11:30 slot today's nightly (03:00) and brain_learn (11:00) are not due yet — judge the last
            # slot that was (10-28 02:25 routine run showed red "did not run today" for jobs hours away)
            today = today - dt.timedelta(days=1)
        # a nightly (and brain_learn) follows each NYSE session, so they are due the morning after one — not on fixed
        # weekdays (2026-11-27: the day after Thanksgiving showed red "nightly did not finish today" for a skipped holiday)
        if is_session(today - dt.timedelta(days=1)):
            _nightly(C, today)
            mx = _data_fresh(C, today)
            _stores(C, today, mx)
            _learn(C, today)
        else:
            C.add("schedule", "green", "no nightly expected today (no NYSE session yesterday)")
    else:
        if is_session(today - dt.timedelta(days=1)) and today.weekday() < 5:   # re-check a late / failed 11:30 nightly
            _nightly(C, today)
        if is_session(today):
            _paper_loop(C, today, now)
            _fills(C, today)
            _routine(C, today, now)
        else:
            C.add("schedule", "green", "not a US session — no paper loop expected")
    lv = [r["level"] for r in C.rows]
    status = "red" if "red" in lv else "yellow" if "yellow" in lv else "green"
    res = {"at": now.isoformat(timespec="seconds"), "mode": mode, "status": status,
           "problems": [r for r in C.rows if r["level"] != "green"], "checks": C.rows}
    if write:
        os.makedirs(REPORTS, exist_ok=True)
        tmp = OUT + ".tmp"
        with open(tmp, "w") as f:
            json.dump(res, f, indent=1, ensure_ascii=False)
        os.replace(tmp, OUT)
        hist = _jload(HIST, [])
        hist.append({"at": res["at"], "mode": mode, "status": status, "problems": [p["msg"] for p in res["problems"]]})
        with open(HIST + ".tmp", "w") as f:
            json.dump(hist[-400:], f, indent=1, ensure_ascii=False)
        os.replace(HIST + ".tmp", HIST)
    return res


if __name__ == "__main__":
    import sys
    print(json.dumps(run(sys.argv[1] if len(sys.argv) > 1 else "auto", write="--dry" not in sys.argv), indent=1, ensure_ascii=False))
