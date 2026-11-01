"""
claude_client.py — Backend-only Claude client for the AI analyst layer.

TRANSPORT (2026-11-01, user: "we don't want the Anthropic API — do it here, locally"):
  LLM_MODE=cli (default)  the Claude Code CLI on this Mac (`claude -p`, the user's Claude subscription, no API key).
                          CLI = env CLAUDE_CLI → `claude` on PATH → ~/.local/bin/claude → the newest copy bundled with
                          the Claude desktop app. Needs ONE login by the user (`claude auth login`); until then every
                          call returns None and callers use their deterministic fallback.
  LLM_MODE=api            the old Anthropic API client (ANTHROPIC_API_KEY).
  LLM_MODE=off            no LLM at all.

SECURITY RULES:
- credentials are never read, logged or returned here; the CLI keeps its own login
- falls back gracefully (None) when the CLI / key is missing or a call fails
- one CLI call at a time (file lock) — the Mac has 16 GB and the data jobs come first
"""
from __future__ import annotations

import json
import logging
import os
import glob
import shutil
import subprocess
import tempfile
import time
from typing import Any

log = logging.getLogger(__name__)

_MODEL = os.environ.get("CLAUDE_MODEL", "claude-haiku-4-5-20251001")


def _client():
    """Lazily construct Anthropic client; returns None if unavailable."""
    try:
        import anthropic
        key = os.environ.get("ANTHROPIC_API_KEY", "")
        if not key:
            return None
        return anthropic.Anthropic(api_key=key)
    except Exception:
        return None


def mode() -> str:
    return (os.environ.get("LLM_MODE") or "cli").strip().lower()


def cli_path() -> str | None:
    c = os.environ.get("CLAUDE_CLI") or shutil.which("claude")
    if c:
        return c
    home = os.path.expanduser("~/.local/bin/claude")
    if os.path.exists(home):
        return home
    found = glob.glob(os.path.expanduser(
        "~/Library/Application Support/Claude/claude-code/*/*/claude.app/Contents/MacOS/claude"))
    found.sort(key=lambda p: [int(x) if x.isdigit() else 0 for x in p.split("/claude-code/")[1].split("/")[0].split(".")])
    return found[-1] if found else None


_STATUS: dict = {}


def _clean_env() -> dict:
    env = {k: v for k, v in os.environ.items() if k not in ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN")}
    return env                                            # the CLI must use its own (subscription) login, not a stale key


def cli_status(max_age: float = 600) -> dict:
    """{"cli": path|None, "logged_in": bool} — cached 10 min (one `claude auth status`, no model call)."""
    if _STATUS and time.time() - _STATUS.get("_at", 0) < max_age:
        return _STATUS
    cli, ok = cli_path(), False
    if cli:
        try:
            r = subprocess.run([cli, "auth", "status"], capture_output=True, text=True, timeout=20, env=_clean_env())
            ok = bool(json.loads(r.stdout or "{}").get("loggedIn"))
        except Exception:
            ok = False
    _STATUS.clear(); _STATUS.update({"cli": cli, "logged_in": ok, "_at": time.time()})
    return _STATUS


def available() -> bool:
    m = mode()
    if m == "api":
        return _client() is not None
    if m == "cli":
        return bool(cli_status().get("logged_in"))
    return False


def _alias(model: str | None) -> str:
    m = (model or _MODEL).lower()
    return "opus" if "opus" in m else "haiku" if "haiku" in m else "sonnet"


def _ask_cli(prompt: str, system: str, model: str | None, timeout: int = 240) -> str | None:
    st = cli_status()
    if not st.get("logged_in"):
        return None
    import fcntl
    lock = open(os.path.join(tempfile.gettempdir(), "sachoki_claude_cli.lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        args = [st["cli"], "-p", prompt, "--output-format", "text", "--model", _alias(model),
                "--tools", "", "--no-session-persistence", "--strict-mcp-config"]
        if system:
            args += ["--system-prompt", system]
        with tempfile.TemporaryDirectory() as cwd:          # no project files, no CLAUDE.md, no tools
            r = subprocess.run(args, capture_output=True, text=True, timeout=timeout, cwd=cwd, env=_clean_env())
        txt = (r.stdout or "").strip()
        if r.returncode != 0 or not txt or "Not logged in" in txt:
            log.warning("Claude CLI call failed (rc %s): %s", r.returncode, (r.stderr or txt)[:200])
            if "Not logged in" in txt:
                _STATUS.clear()
            return None
        return txt
    except Exception as exc:
        log.warning("Claude CLI call failed: %s", exc)
        return None
    finally:
        try:
            fcntl.flock(lock, fcntl.LOCK_UN); lock.close()
        except Exception:
            pass


def ask(prompt: str, system: str = "", max_tokens: int = 1024,
        model: str | None = None) -> str | None:
    """
    Send a prompt to Claude. Returns the text response or None on failure.
    Never raises — callers must handle None as 'use fallback'.
    `model` overrides the default (e.g. 'claude-opus-5' for the brain's final decider).
    Transport per LLM_MODE (default: the local Claude Code CLI, no API key).
    """
    m = mode()
    if m == "cli":
        return _ask_cli(prompt, system, model)
    if m != "api":
        return None
    client = _client()
    if client is None:
        return None
    try:
        msgs = [{"role": "user", "content": prompt}]
        kwargs: dict[str, Any] = {"model": model or _MODEL, "max_tokens": max_tokens,
                                  "messages": msgs}
        if system:
            kwargs["system"] = system
        resp = client.messages.create(**kwargs)
        # Opus 5 may emit a ThinkingBlock before the text — take the first TEXT block,
        # not blindly content[0] ('ThinkingBlock' object has no attribute 'text').
        for block in (resp.content or []):
            t = getattr(block, "text", None)
            if t is not None:
                return t
        return None
    except Exception as exc:
        log.warning("Claude API call failed: %s", exc)
        return None


def ask_json(prompt: str, system: str = "", max_tokens: int = 1024,
             model: str | None = None) -> dict | list | None:
    """Like ask() but parses JSON. Returns None on failure."""
    raw = ask(prompt, system=system, max_tokens=max_tokens, model=model)
    if raw is None:
        return None
    text = raw.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        text = "\n".join(lines[1:-1] if lines[-1].strip() == "```" else lines[1:])
    try:
        return json.loads(text)
    except Exception:
        import re
        m = re.search(r"(\{[\s\S]*\}|\[[\s\S]*\])", text)
        if m:
            try:
                return json.loads(m.group(1))
            except Exception:
                pass
        log.warning("Could not parse JSON from Claude response")
        return None
