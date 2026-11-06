"""Fork guard for OpenBLAS (2026-11-06: backend hung 80 min). OpenBLAS's atfork handler joins its worker threads; if a fork
(any subprocess.run in the backend — memory_pressure, pgrep, daily_report …) lands while another thread's GEMM keeps those
workers busy, the forking thread blocks holding the GIL and the whole process deadlocks. The miner's long GEMMs run in a
background job thread, so every big BLAS call there (`with gemm():`) and every subprocess fork take the same lock; a waiting
fork goes first (a fork waits ≤ ~1 chunk, the miner never starves it)."""
import threading, subprocess, time, contextlib

BLAS = threading.Lock()
_want = [0]; _wl = threading.Lock()
_installed = False


@contextlib.contextmanager
def gemm():
    while _want[0]:
        time.sleep(0.005)
    with BLAS:
        yield


def install():
    global _installed
    if _installed:
        return
    orig = subprocess.Popen._execute_child

    def _execute_child(self, *a, **k):
        with _wl:
            _want[0] += 1
        try:
            with BLAS:
                return orig(self, *a, **k)
        finally:
            with _wl:
                _want[0] -= 1
    subprocess.Popen._execute_child = _execute_child; _installed = True
