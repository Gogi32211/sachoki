"""duck_reuse.py — one DuckDB connection per database file for the length of ONE call (2026-12-10).

WHY (user "ki, 1 da 2 gaakete axla"): a Superchart ticker switch's /api/bar_signals opened 42 connections for 45 queries,
one per query, across studio_analytics / 4h / 1h / 15m. Each open costs ~8 ms, and — the bigger part — each new connection
starts with DuckDB's block cache empty, so the many queries that read the same ticker's row groups decompress them again.
Measured on 12 cold tickers (alternating modes): 5.80 s → 4.61 s mean with one connection per file.

How: `reuse_connections` wraps a function; while it runs, `duckdb.connect(<file>, read_only=True)` (no config) hands out one
pooled read-only connection per file (close() / `with` are no-ops on it) and the pool is closed when the call returns.
Everything else passes straight through: in-memory connections, any read-write or configured open (a pooled connection to
that file is closed first, so DuckDB never sees two configurations of one file), calls outside a scope, other threads
(contextvars are per thread / task). Nested scopes share the outer pool. Results are identical — the same SQL runs on the
same file; only the connection object is reused (parity-checked on full bar_signals JSON before switching it on).
"""
from __future__ import annotations

import contextvars
import functools
import os
import threading
from contextlib import contextmanager

import duckdb

_POOL: contextvars.ContextVar = contextvars.ContextVar("duck_reuse_pool", default=None)
_LOCK = threading.Lock()
_INNER = None                      # the duckdb.connect this module wraps (possibly data_gateway's guard)


class _Shared:
    """the pooled connection as a call site sees it: close() and `with` do nothing until the scope ends."""
    __slots__ = ("_con",)

    def __init__(self, con):
        self._con = con

    def close(self):
        return None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def __getattr__(self, name):
        return getattr(self._con, name)


def _file_key(database):
    if database is None:
        return None
    db = os.fspath(database)
    if not db or db.startswith(":memory:") or ":" in db.split("/")[0]:      # memory / md: / other schemes
        return None
    return os.path.realpath(db)


def _connect(database=":memory:", read_only=False, *args, **kwargs):
    pool = _POOL.get()
    if pool is None:
        return _INNER(database, read_only, *args, **kwargs)
    key = _file_key(database)
    if key is None or args or kwargs or not read_only:
        old = pool.pop(key, None) if key is not None else None
        if old is not None:
            old._con.close()
        return _INNER(database, read_only, *args, **kwargs)
    con = pool.get(key)
    if con is None:
        con = pool[key] = _Shared(_INNER(database, True))
    return con


def install() -> None:
    global _INNER
    with _LOCK:
        if _INNER is None:
            _INNER = duckdb.connect
            duckdb.connect = _connect


@contextmanager
def scope():
    if _POOL.get() is not None:                 # nested → the outer pool
        yield
        return
    token = _POOL.set({})
    try:
        yield
    finally:
        pool = _POOL.get()
        _POOL.reset(token)
        for con in pool.values():
            try:
                con._con.close()
            except Exception:                   # noqa: BLE001
                pass


def reuse_connections(fn):
    """decorator: run fn inside a scope — except in the nightly bars-only worker and for caller-supplied frames."""
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        if (os.environ.get("SACHOKI_BARS_ONLY") == "1" or os.environ.get("SACHOKI_DUCK_REUSE") == "0"
                or kwargs.get("_df") is not None or kwargs.get("_last_only")):
            return fn(*args, **kwargs)
        install()
        with scope():
            return fn(*args, **kwargs)
    return wrapper
