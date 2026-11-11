"""system_busy.py — what heavy work is running right now (user 2026-11-11: "roca xdeba ganaxlebebi statusi michandes saitze
yvela gverdze"). Stdlib only and file/ps reads only — no DuckDB, no Store — so it answers in milliseconds and also runs
outside the backend (the Claude prompt hook calls `python3 backend/system_busy.py`).

Sources: the nightly lock (/tmp/sachoki_update.lock + its pid), the stage line in ~/Library/Logs/sachoki_update.log, the 1D
delta worker's progress file, and a few known heavy command lines (sealed-study runs, intraday writer, 1m fetch, lake build).
"""
import json, os, re, subprocess, time

LOCK = "/tmp/sachoki_update.lock"
LOG = os.path.expanduser("~/Library/Logs/sachoki_update.log")
DELTA = "/tmp/studio_incremental_delta_progress.json"
HEAVY_PROCS = (                                                     # (pgrep -f pattern, label)
    (r"studio\._delta_worker", "1D delta worker"),
    (r"update_intraday_db\.py", "1H/4H intraday writer"),
    (r"hist_1m_fetch|m1_daily_update", "1m archive"),
    (r"analytics\.orchestrator", "analytics lake build"),
    (r"research_out/[^ ]+/(test|run|features|fetch)\.py", "research test"),
    (r"brain/daily_report\.py|brain\.fullbook|paper_loop\.sh", "Brain routine"),
)


def _alive(pid):
    try:
        os.kill(int(pid), 0); return True
    except Exception:
        return False


def _tail(path, n=65536):
    try:
        with open(path, "rb") as f:
            f.seek(0, 2); f.seek(max(0, f.tell() - n))
            return f.read().decode("utf-8", "replace")
    except Exception:
        return ""


try:                       # inside the backend: NO fork. fork() from a threaded process with OpenBLAS workers deadlocks
    import psutil             # (atfork → blas_thread_shutdown_ joins a worker that waits on the GIL; seen 2026-11-11 18:36)
except Exception:             # the Claude prompt hook runs /usr/bin/python3 without psutil → pgrep there (a 1-thread process)
    psutil = None


def _pgrep(pat):
    if psutil is not None:
        rx, me, out = re.compile(pat), os.getpid(), []
        for p in psutil.process_iter(["pid", "cmdline"]):
            try:
                cl = " ".join(p.info["cmdline"] or [])
            except Exception:
                continue
            if p.info["pid"] != me and rx.search(cl):
                out.append(p.info["pid"])
        return out
    try:
        out = subprocess.run(["pgrep", "-f", pat], capture_output=True, text=True, timeout=2).stdout.split()
        return [int(p) for p in out if int(p) != os.getpid()]
    except Exception:
        return []


def _swap_gb():
    if psutil is not None:
        try:
            return round(psutil.swap_memory().used / 2**30, 1)
        except Exception:
            return None
    try:
        s = subprocess.run(["sysctl", "-n", "vm.swapusage"], capture_output=True, text=True, timeout=2).stdout
        m = re.search(r"used = ([\d.]+)M", s)
        return round(float(m.group(1)) / 1024, 1) if m else None
    except Exception:
        return None


def status():
    out = {"busy": False, "nightly": None, "delta": None, "procs": [], "swap_gb": _swap_gb(), "ts": time.time()}
    pid = None
    try:
        pid = open(LOCK).read().strip()
    except Exception:
        pass
    if pid and _alive(pid):
        txt = _tail(LOG)
        start = txt.rfind("START full daily update")
        seg = txt[start:] if start >= 0 else txt
        # every stage header: "──── [1/2] 1D + ULTRA (update_db.sh) ────" and "──── 🔁 EDGE frames re-warm  (16:11:54) ────"
        stages = re.findall(r"^──── (.+?) ────\s*$", seg, re.M)
        out["nightly"] = {"pid": int(pid), "started": os.path.getmtime(LOCK),
                          "stage": stages[-1].strip() if stages else "start"}
    for pat, label in HEAVY_PROCS:
        if _pgrep(pat):
            out["procs"].append(label)
    if "1D delta worker" in out["procs"]:
        try:
            d = json.load(open(DELTA))
            out["delta"] = {k: d.get(k) for k in ("stage", "done", "total", "pct", "eta_seconds", "errors", "current_universe")}
        except Exception:
            pass
    out["busy"] = bool(out["nightly"] or out["procs"])
    return out


def line(s=None):
    """One human line (Georgian) — used by the Claude prompt hook."""
    s = s or status()
    if not s["busy"]:
        return ""
    parts = []
    if s["nightly"]:
        parts.append(f"ღამის განახლება მიდის ({time.strftime('%H:%M', time.localtime(s['nightly']['started']))}-დან, {s['nightly']['stage']})")
    d = s.get("delta")
    if d and d.get("total"):
        parts.append(f"1D {d.get('current_universe') or ''} {d['done']}/{d['total']} ({d['pct']} %)")
    other = [p for p in s["procs"] if p != "1D delta worker"]
    if other:
        parts.append("ასევე: " + ", ".join(other))
    if s.get("swap_gb"):
        parts.append(f"swap {s['swap_gb']} GB")
    return " · ".join(parts)


if __name__ == "__main__":
    import sys
    s = status()
    if "--json" in sys.argv:
        print(json.dumps(s))
    else:
        ln = line(s)
        if ln:
            print(ln)
