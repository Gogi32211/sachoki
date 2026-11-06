"""Background jobs for long Analytics requests (⛏ bar miner): the request returns a job id at once, the work runs in a thread,
the page polls progress + log and can cancel. Survives page switches (the job lives in the backend process, not in the tab);
does not survive a backend restart. Heavy work waits for heavy_jobs.HEAVY instead of failing."""
import threading, time, uuid

JOBS = {}; _L = threading.Lock(); KEEP = 12


def _trim():
    done = sorted((j for j in JOBS.values() if j["state"] != "running"), key=lambda j: j["started"])
    for j in done[:max(0, len(JOBS) - KEEP)]:
        JOBS.pop(j["id"], None)


def start(kind, params, fn, heavy=True):
    """fn(log, stop) → result dict. Returns the job id."""
    jid = uuid.uuid4().hex[:10]; stop = threading.Event()
    job = {"id": jid, "kind": kind, "params": params, "state": "running", "pct": 0, "log": [], "result": None,
           "started": time.time(), "ended": None, "_stop": stop}

    def log(pct, msg):
        job["pct"] = max(job["pct"], int(pct)); job["log"].append(msg); del job["log"][:-200]

    def run():
        got = False
        try:
            if heavy:
                from heavy_jobs import HEAVY
                while not (got := HEAVY.acquire(timeout=2)):
                    if stop.is_set():
                        raise _cancel()
                    if not job["log"] or "ელოდება" not in job["log"][-1]:
                        log(0, "ელოდება: სხვა მძიმე სკანი მიდის…")
            job["result"] = fn(log, stop)
            job["state"] = "error" if (job["result"] or {}).get("error") else "done"
            if job["state"] == "done":
                log(100, f"დასრულდა · {time.time() - job['started']:.0f} წმ")
            else:
                log(job["pct"], f"შეცდომა: {job['result']['error']}")
        except Exception as e:
            if type(e).__name__ == "Cancelled" or stop.is_set():
                job["state"] = "cancelled"; log(job["pct"], "⏹ შეჩერდა")
            else:
                job["state"] = "error"; job["result"] = {"error": str(e)[:300]}; log(job["pct"], f"შეცდომა: {str(e)[:300]}")
        finally:
            if got:
                HEAVY.release()
            job["ended"] = time.time()

    with _L:
        _trim(); JOBS[jid] = job
    threading.Thread(target=run, name=f"job-{kind}-{jid}", daemon=True).start()
    return jid


def _cancel():
    from .bar_miner import Cancelled
    return Cancelled()


def view(jid, with_result=True, tail=None):
    j = JOBS.get(jid)
    if not j:
        return None
    out = {k: v for k, v in j.items() if not k.startswith("_") and (with_result or k != "result")}
    if tail:
        out["log"] = j["log"][-tail:]
    out["elapsed"] = round((j["ended"] or time.time()) - j["started"], 1)
    return out


def cancel(jid):
    j = JOBS.get(jid)
    if j and j["state"] == "running":
        j["_stop"].set(); return True
    return False


def listing(kind=None):
    return [view(j["id"], with_result=False, tail=3) for j in sorted(JOBS.values(), key=lambda j: -j["started"])
            if kind is None or j["kind"] == kind]
