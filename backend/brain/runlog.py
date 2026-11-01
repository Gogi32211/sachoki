"""brain/runlog.py — the Brain's run journal (2026-11-01, Brain Map audit: "a status must come from a real run, not from a
file that happens to exist"). Every scheduled step appends a START and an END line to reports/brain_daily/runs.jsonl:

  {"id", "job", "event": "start"|"end", "at", "status": "ok"|"error"|"blocked"|"skipped", "detail", "data_session"}

The Brain Map shows RUNNING only for a start without an end (and younger than 2 h), DONE / FAILED / BLOCKED from the last end,
"never ran" when a job has no line. `track(job)` is a context manager; `last()` summarises the newest record per job.
"""
from __future__ import annotations

import json
import os
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta

_DIR = os.path.dirname(os.path.abspath(__file__))
PATH = os.path.join(os.path.dirname(os.path.dirname(_DIR)), "reports", "brain_daily", "runs.jsonl")


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%dT%H:%M:%S")


def write(rec: dict) -> None:
    try:
        os.makedirs(os.path.dirname(PATH), exist_ok=True)
        with open(PATH, "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
    except Exception:
        pass                                              # the journal must never break a run


class _Run:
    def __init__(self, job):
        self.id, self.job, self.status, self.detail, self.data_session = uuid.uuid4().hex[:10], job, "ok", "", None

    def set(self, status=None, detail=None, data_session=None):
        if status: self.status = status
        if detail is not None: self.detail = str(detail)[:300]
        if data_session: self.data_session = data_session


@contextmanager
def track(job: str, detail: str = ""):
    r = _Run(job)
    write({"id": r.id, "job": job, "event": "start", "at": _now(), "detail": detail})
    try:
        yield r
    except Exception as e:
        r.set("error", f"{type(e).__name__}: {e}")
        write({"id": r.id, "job": job, "event": "end", "at": _now(), "status": r.status, "detail": r.detail, "data_session": r.data_session})
        raise
    write({"id": r.id, "job": job, "event": "end", "at": _now(), "status": r.status, "detail": r.detail, "data_session": r.data_session})


def last(max_lines: int = 4000) -> dict:
    """{job: {"state": running|ok|error|blocked|skipped, "started", "ended", "detail", "data_session"}} — newest run per job."""
    try:
        with open(PATH) as f:
            lines = f.readlines()[-max_lines:]
    except Exception:
        return {}
    runs = {}
    for ln in lines:
        try:
            r = json.loads(ln)
        except Exception:
            continue
        x = runs.setdefault(r["id"], {"job": r["job"]})
        if r["event"] == "start":
            x["started"] = r["at"]
        else:
            x.update(ended=r["at"], status=r.get("status"), detail=r.get("detail"), data_session=r.get("data_session"))
    out, cutoff = {}, (datetime.now() - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%S")
    for x in runs.values():
        key = x.get("ended") or x.get("started") or ""
        if x["job"] not in out or key > (out[x["job"]].get("ended") or out[x["job"]].get("started") or ""):
            out[x["job"]] = x
    for j, x in out.items():
        if not x.get("ended"):
            x["state"] = "running" if (x.get("started") or "") >= cutoff else "abandoned"
        else:
            x["state"] = x.get("status") or "ok"
    return out


def logged(job: str):
    """decorator: record a START / END for every call of the function (status from an optional "status" key of a dict result)."""
    import functools

    def deco(fn):
        @functools.wraps(fn)
        def wrap(*a, **k):
            with track(job) as r:
                out = fn(*a, **k)
                if isinstance(out, dict):
                    if out.get("error"):
                        r.set("error", out["error"])
                    elif out.get("blocked"):
                        r.set("blocked", out["blocked"])
                return out
        return wrap
    return deco
