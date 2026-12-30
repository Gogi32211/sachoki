"""Nightly gate — start update_all.sh 90 minutes after the NYSE close, on New York time (2026-11-13, user: "the nightly must count
from the New York close: 90 minutes after it, by NY time — I am travelling for a month and it must not start too late or too early").

launchd (com.sachoki.nightlygate) runs this every 5 minutes and at load/wake. Each run, in America/New_York time:
  session  = the latest NYSE session (exchange_calendars XNYS: holidays and 13:00 early closes included) whose close <= now
  target   = that session's close + 90 min            (normally 17:30 ET; 14:30 ET on early-close days)
  deadline = the next session's open − 60 min          (08:30 ET) — after it the run is skipped and logged as MISSED, so a
             late wake never runs the nightly into the next trading day
  start update_all.sh (detached) when target <= now < deadline, the session has not been started yet, and update_all.sh is not
  already running (its own lock also guards this), and the data disk and the app are there (else it waits, see ready())
The Mac's own time zone does not matter: everything is computed in America/New_York and stored as the NY session date.
One-off later start: "hold" in the state file, see held().
State: ~/Library/Logs/sachoki_nightly_gate.json · log: ~/Library/Logs/sachoki_nightly_gate.log
usage: backend/.venv/bin/python backend/nightly_gate.py [--dry]"""
import datetime as dt, json, os, subprocess, sys
from zoneinfo import ZoneInfo

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NY = ZoneInfo("America/New_York")
STATE = os.path.expanduser("~/Library/Logs/sachoki_nightly_gate.json")
LOG = os.path.expanduser("~/Library/Logs/sachoki_nightly_gate.log")
DELAY = dt.timedelta(minutes=90)
PRE_OPEN = dt.timedelta(minutes=60)
LOCK = "/tmp/sachoki_update.lock"


def log(msg):
    if os.environ.get("GATE_TEST"):
        print("LOG", msg); return
    with open(LOG, "a") as f:
        f.write(f"{dt.datetime.now(NY):%Y-%m-%d %H:%M:%S %Z}  {msg}\n")


def running() -> bool:
    try:
        pid = int(open(LOCK).read().strip()); os.kill(pid, 0); return True
    except Exception:
        return False


def held(st, key, target, deadline):
    """One-off later start for ONE session, asked for by the user: state "hold": {"session": "2026-12-30", "until":
    "2026-12-30T21:00:00-05:00"}. Any other session keeps the normal time by itself. A hold that is unreadable, earlier than the
    normal start or not before the cut-off is ignored, so a mistake here can never lose a night."""
    try:
        h = st["hold"]
        until = dt.datetime.fromisoformat(h["until"])
        return until.astimezone(NY) if h["session"] == key and target < until < deadline else target
    except Exception:
        return target


def ready() -> bool:
    """The data disk (data/ is a link to the external SSD) is there and the app answers. Without them update_all.sh gives up after
    5 minutes, while the session would already be noted as started and the night lost (2026-12-31, the user took the SSD out)."""
    import urllib.request
    if not os.path.isfile(os.path.join(ROOT, "data", "studio_analytics.duckdb")):
        return False
    try:
        with urllib.request.urlopen("http://127.0.0.1:8080/api/studio/incremental-update/status", timeout=20) as r:
            return r.status == 200
    except Exception:
        return False


def main(dry=False, now=None, state_path=None):
    import exchange_calendars as xc
    import pandas as pd
    cal = xc.get_calendar("XNYS")
    STATE_ = state_path or STATE
    now = now or dt.datetime.now(NY); now_utc = pd.Timestamp(now).tz_convert("UTC")
    sess = cal.sessions_in_range(pd.Timestamp(now.date()) - pd.Timedelta(days=10), pd.Timestamp(now.date()))
    done_sessions = [s for s in sess if cal.session_close(s) <= now_utc]
    if not done_sessions:
        return
    s = done_sessions[-1]; close = cal.session_close(s).tz_convert(NY)
    nxt = cal.next_session(s); deadline = cal.session_open(nxt).tz_convert(NY) - PRE_OPEN
    target = close + DELAY; key = str(s.date())
    st = {}
    try:
        st = json.load(open(STATE_))
    except Exception:
        pass
    target = held(st, key, target, deadline)
    if st.get("last_session") == key:
        return
    if now < target:
        return
    if now >= deadline:
        if st.get("missed") != key:
            log(f"MISSED session {key}: woke at {now:%H:%M} ET, after the {deadline:%H:%M} ET cut-off — nightly skipped")
            st["missed"] = key; json.dump(st, open(STATE_, "w"))
        return
    if running():
        log(f"session {key}: update_all.sh already running — not starting a second one"); st["last_session"] = key
        json.dump(st, open(STATE_, "w")); return
    if not ready():
        if st.get("waiting") != key:
            log(f"WAIT session {key}: the data disk or the app is not there — trying again every 5 minutes until {deadline:%H:%M} ET")
            st["waiting"] = key; json.dump(st, open(STATE_, "w"))
        return
    msg = f"START session {key} (close {close:%H:%M} ET → target {target:%H:%M} ET, now {now:%H:%M} ET)"
    if dry:
        print("DRY", msg)
        if state_path:                              # tests pass their own state file; a CLI --dry never marks a session done
            st.update(last_session=key); json.dump(st, open(STATE_, "w"))
        return
    subprocess.Popen(["/bin/bash", os.path.join(ROOT, "update_all.sh")], cwd=ROOT, stdin=subprocess.DEVNULL,
                     stdout=open(os.path.expanduser("~/Library/Logs/sachoki_update.launchd.log"), "a"), stderr=subprocess.STDOUT,
                     start_new_session=True)
    st.update(last_session=key, started=f"{now:%Y-%m-%d %H:%M %Z}"); json.dump(st, open(STATE_, "w"))
    log(msg)


if __name__ == "__main__":
    main(dry="--dry" in sys.argv)
