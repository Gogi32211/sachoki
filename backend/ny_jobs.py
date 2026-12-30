"""NY-time job dispatcher (2026-11-13, user "danarchenebic NY droze gadaiyvane"): the daily launchd jobs that used to fire at fixed
Tbilisi clock times now fire at fixed America/New_York times tied to NYSE sessions (exchange_calendars XNYS: holidays skipped,
early closes respected). The Mac's own time zone and NY daylight saving no longer move them. The nightly itself is backend/nightly_gate.py.

launchd com.sachoki.nyjobs runs this every 5 minutes. Each job runs once per NYSE session:
  kind 'session'  on the session day at HH:MM ET; catch-up until that session's close
  kind 'after'    on the calendar day after the session at HH:MM ET (the morning after the nightly); catch-up until the next
                  session's open − 60 min
Times were chosen = the old Tbilisi times converted at EST (Tbilisi − 9 h), so this month nothing moves:
  paperloop      session 09:35 ET  (was 18:35 Tbilisi Mon-Fri)     paper_loop.sh
  heartbeat_day  session 11:30 ET  (was 20:30 Tbilisi Mon-Fri)     heartbeat.sh
  brainlearn     after   02:00 ET  (was 11:00 Tbilisi Tue-Sat)     brain_learn.sh
  heartbeat_am   after   02:30 ET  (was 11:30 Tbilisi Tue-Sat)     heartbeat.sh
One-off wait: "wait_nightly": {"brainlearn": "<session>"} in the state file holds that job, for that session only, until the nightly
has ended (its normal cut-off stays).
State ~/Library/Logs/sachoki_ny_jobs.json · log ~/Library/Logs/sachoki_ny_jobs.log · each job keeps its old stdout log.
usage: backend/.venv/bin/python backend/ny_jobs.py [--dry]"""
import datetime as dt, json, os, subprocess, sys
from zoneinfo import ZoneInfo

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NY = ZoneInfo("America/New_York")
LOGS = os.path.expanduser("~/Library/Logs")
STATE = f"{LOGS}/sachoki_ny_jobs.json"; LOG = f"{LOGS}/sachoki_ny_jobs.log"
JOBS = [
    {"name": "paperloop", "kind": "session", "at": "09:35", "cmd": ["/bin/bash", f"{ROOT}/paper_loop.sh"], "cwd": ROOT, "out": f"{LOGS}/sachoki_paperloop.log"},
    {"name": "heartbeat_day", "kind": "session", "at": "11:30", "cmd": ["/bin/bash", f"{ROOT}/heartbeat.sh"], "cwd": ROOT, "out": f"{LOGS}/sachoki_heartbeat.launchd.log"},
    {"name": "brainlearn", "kind": "after", "at": "02:00", "cmd": ["/bin/bash", f"{ROOT}/brain_learn.sh"], "cwd": f"{ROOT}/backend", "out": f"{LOGS}/sachoki_brainlearn.log"},
    {"name": "heartbeat_am", "kind": "after", "at": "02:30", "cmd": ["/bin/bash", f"{ROOT}/heartbeat.sh"], "cwd": ROOT, "out": f"{LOGS}/sachoki_heartbeat.launchd.log"},
]


def log(msg):
    if os.environ.get("NYJOBS_TEST"):
        print("LOG", msg); return
    with open(LOG, "a") as f:
        f.write(f"{dt.datetime.now(NY):%Y-%m-%d %H:%M:%S %Z}  {msg}\n")


def due(cal, job, now):
    """(session key, target, deadline) of the job's current slot, or None."""
    import pandas as pd
    hh, mm = map(int, job["at"].split(":"))
    if job["kind"] == "session":
        d = pd.Timestamp(now.date())
        if not cal.is_session(d):
            return None
        target = dt.datetime(now.year, now.month, now.day, hh, mm, tzinfo=NY)
        return str(d.date()), target, cal.session_close(d).tz_convert(NY).to_pydatetime()
    now_utc = pd.Timestamp(now).tz_convert("UTC")
    sess = cal.sessions_in_range(pd.Timestamp(now.date()) - pd.Timedelta(days=10), pd.Timestamp(now.date()))
    done = [s for s in sess if cal.session_close(s) <= now_utc]
    if not done:
        return None
    s = done[-1]; nd = (s + pd.Timedelta(days=1)).date()
    target = dt.datetime(nd.year, nd.month, nd.day, hh, mm, tzinfo=NY)
    deadline = (cal.session_open(cal.next_session(s)).tz_convert(NY) - pd.Timedelta(minutes=60)).to_pydatetime()
    return str(s.date()), target, deadline


def nightly_done(key):
    """True once the nightly of session `key` was started by nightly_gate.py and update_all.sh is no longer running. The 10 minutes
    cover the seconds between the gate's note and update_all.sh taking its lock."""
    import time
    import nightly_gate as g
    try:
        return json.load(open(g.STATE)).get("last_session") == key and time.time() - os.path.getmtime(g.STATE) > 600 and not g.running()
    except Exception:
        return False


def main(dry=False, now=None, state_path=None):
    import exchange_calendars as xc
    cal = xc.get_calendar("XNYS"); sp = state_path or STATE
    now = now or dt.datetime.now(NY)
    try:
        st = json.load(open(sp))
    except Exception:
        st = {}
    changed = False
    for job in JOBS:
        slot = due(cal, job, now)
        if not slot:
            continue
        key, target, deadline = slot
        if st.get(job["name"]) == key or now < target:
            continue
        if now < deadline and st.get("wait_nightly", {}).get(job["name"]) == key and not nightly_done(key):
            continue
        if now >= deadline:
            mk = f"{job['name']}_missed"
            if st.get(mk) != key:
                log(f"MISSED {job['name']} for session {key}: now {now:%H:%M} ET is past the {deadline:%H:%M} ET cut-off")
                st[mk] = key; changed = True
            continue
        msg = f"START {job['name']} for session {key} (target {target:%m-%d %H:%M} ET, now {now:%m-%d %H:%M} ET)"
        if dry:
            print("DRY", msg)
            if state_path:
                st[job["name"]] = key; changed = True
            continue
        subprocess.Popen(job["cmd"], cwd=job["cwd"], stdin=subprocess.DEVNULL, stdout=open(job["out"], "a"), stderr=subprocess.STDOUT,
                         start_new_session=True)
        st[job["name"]] = key; changed = True; log(msg)
    if changed:
        json.dump(st, open(sp, "w"), indent=1)


if __name__ == "__main__":
    main(dry="--dry" in sys.argv)
