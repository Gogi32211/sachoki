"""heavy_jobs.py — ONE lock for the request handlers that pull the whole universe through DuckDB (2026-11-02).

Measured on a warm backend: /api/mtf-ema-scan peaks the process at ~6.5 GB, /api/studio/ultra-from-db at ~4.8 GB, ~22 s
each. A page load fires both, and two page loads during warm-up fired each twice at once: DuckDB reached 12.7 GiB and
aborted the whole server (uncaught OutOfMemoryException, 2026-11-02 18:3x). ultra-from-db was already single-flight on
its own (2026-10-14, 14 GB with three concurrent scans); this makes the heavy scans single-flight TOGETHER.
"""
import threading

HEAVY = threading.Lock()
