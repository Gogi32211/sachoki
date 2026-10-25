"""Night window for the 20-year DB compute (2026-10-25, user: "ghamit, 5 worker" after the daytime run overloaded the Mac).

Started by launchd com.sachoki.histdb at 23:00 every day. Runs `hist_db_build.py compute --workers 5` at nice 10 and
stops it at the deadline: 02:30 when the nightly DB update (com.sachoki.dbupdate, Tue-Sat 03:00) follows, else 07:00.
The compute phase is resumable (finished series are skipped), so each night continues where the last stopped.
When every series is done it writes stage/COMPUTE_DONE and later nights exit at once; load + enrich are run by hand.
"""
import os, signal, subprocess, sys, time
from datetime import datetime, timedelta

B = os.path.dirname(os.path.abspath(__file__))
HD = "/Volumes/QUANT_RESEARCH/source_data/hist_1d"
DONE = f"{HD}/stage/COMPUTE_DONE"


def deadline(now):
    nxt = now + timedelta(days=1) if now.hour >= 12 else now
    stop_0230 = nxt.weekday() in (1, 2, 3, 4, 5)        # Tue..Sat 03:00 dbupdate
    return nxt.replace(hour=2, minute=30, second=0, microsecond=0) if stop_0230 else nxt.replace(hour=7, minute=0, second=0, microsecond=0)


def main():
    now = datetime.now(); end = deadline(now)
    print(f"{now:%Y-%m-%d %H:%M} night window until {end:%Y-%m-%d %H:%M}", flush=True)
    if os.path.exists(DONE) or not os.path.isdir(HD):
        print("nothing to do (done or SSD missing)"); return
    if subprocess.run(["pgrep", "-f", "hist_db_build.py compute"], capture_output=True).stdout.strip():
        print("a compute run is already active — not starting a second one"); return
    p = subprocess.Popen(["nice", "-n", "10", f"{B}/.venv/bin/python", f"{B}/hist_db_build.py", "compute", "--workers", "5"],
                         cwd=B, stdout=sys.stdout, stderr=sys.stderr, start_new_session=True)
    while p.poll() is None and datetime.now() < end:
        time.sleep(30)
    if p.poll() is None:
        os.killpg(p.pid, signal.SIGTERM); time.sleep(10)
        if p.poll() is None: os.killpg(p.pid, signal.SIGKILL)
        print(f"{datetime.now():%H:%M} stopped at the deadline", flush=True)
    else:
        import glob, json
        st = [json.loads(l) for l in open(f"{HD}/build_log.jsonl")]
        n_ok = len({r["series"] for r in st if r["status"] == "ok"}); n_files = len(glob.glob(f"{HD}/stage/*.parquet"))
        print(f"{datetime.now():%H:%M} compute exited rc={p.returncode}; stage files {n_files}", flush=True)
        if p.returncode == 0:
            open(DONE, "w").write(datetime.now().isoformat())


if __name__ == "__main__":
    main()
