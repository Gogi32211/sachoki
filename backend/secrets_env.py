"""secrets_env.py — the ONE place vendor credentials are read, and the redaction that keeps them out of logs.

The Massive key lives in exactly one file: backend/.env (gitignored), line MASSIVE_API_KEY=…
(POLYGON_API_KEY accepted as an old alias). A real environment variable wins over the file, so launchd /
shell exports still work. Every module calls massive_key(); none parses .env itself.

Redaction (2026-10-24): requests/urllib3 exceptions stringify the full request URL, and Massive takes the key
as an `apiKey=` query parameter, so every logged connection error printed the key — 1,617 lines in the nightly
log, which runs its scripts as separate processes without main.py's old handler filter. install_redaction()
scrubs at LogRecord creation (covers handlers added later, e.g. uvicorn's) and in formatted tracebacks.
update_all.sh also passes its whole stdout/stderr through the same pattern (sed), which catches print() and
uncaught tracebacks in the nightly's separate python processes too.
"""
from __future__ import annotations

import logging
import os
import re

ENV_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
_NAMES = ("MASSIVE_API_KEY", "POLYGON_API_KEY")
_SECRET_RE = re.compile(r"(?i)(api[_-]?key|api[_-]?token|token)=[^&\s'\")]+")
_FILE_CACHE: list = [None, {}]          # [mtime, {name: value}]


def _env_file() -> dict:
    try:
        mt = os.path.getmtime(ENV_FILE)
    except OSError:
        return {}
    if _FILE_CACHE[0] != mt:
        vals = {}
        with open(ENV_FILE) as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip().removeprefix("export ").strip()
                vals[k] = v.strip().strip('"').strip("'")
        _FILE_CACHE[0], _FILE_CACHE[1] = mt, vals
    return _FILE_CACHE[1]


def massive_key(required: bool = False) -> str:
    """The Massive (ex-Polygon) API key: environment first, then backend/.env. Never log the return value."""
    for n in _NAMES:
        if os.environ.get(n):
            return os.environ[n]
    f = _env_file()
    for n in _NAMES:
        if f.get(n):
            return f[n]
    if required:
        raise EnvironmentError("MASSIVE_API_KEY not set (environment or backend/.env)")
    return ""


def scrub(text: object) -> str:
    """Replace any apiKey= / api_key= / token= value in text with <redacted>."""
    return _SECRET_RE.sub(r"\1=<redacted>", str(text))


_INSTALLED = [False]


def install_redaction() -> None:
    """Scrub secrets from every log record of this process (idempotent)."""
    if _INSTALLED[0]:
        return
    _INSTALLED[0] = True
    base = logging.getLogRecordFactory()

    def factory(*args, **kwargs):
        rec = base(*args, **kwargs)
        try:
            msg = rec.getMessage()
            if "=" in msg and _SECRET_RE.search(msg):
                rec.msg, rec.args = scrub(msg), ()
        except Exception:
            pass
        return rec

    logging.setLogRecordFactory(factory)
    fe, fs = logging.Formatter.formatException, logging.Formatter.formatStack
    logging.Formatter.formatException = lambda self, ei: scrub(fe(self, ei))
    logging.Formatter.formatStack = lambda self, si: scrub(fs(self, si))
