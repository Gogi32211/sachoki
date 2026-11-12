"""HHZ_RETEST_V1 — power BEFORE the seal. Reads M only of RANDOM eligible bars drawn with the arms' per-day counts (no arm outcome).
MDE (80 % power, one-sided alpha 0.05/3) = (2.128 + 0.842) × SD of the placebo mean; for a difference of two arms sqrt(SD_A² + SD_B²).
Optimistic: independent draws ignore the ticker / multi-day clustering of real events."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
bk = Book21(first="2004-01-02", last="2026-10-28"); M = bk.market_excess()
E = pd.read_parquet(f"{H}/data/events.parquet"); r = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy()); E["row"] = r
EL = bk.ok & np.isfinite(M); E = E[(E.row >= 0) & EL[np.maximum(E.row, 0)]]
E = E[bk.in_window(E.row.to_numpy(), "2004-01-02", "2021-12-31")]
ix = np.flatnonzero(EL & bk.in_window(np.arange(bk.n), "2004-01-02", "2021-12-31")) if False else np.flatnonzero(EL & (bk.D <= "2021-12-31"))
ix = ix[np.argsort(bk.D[ix], kind="stable")]; dd = bk.D[ix]; ud, us, un = np.unique(dd, return_index=True, return_counts=True)
rng = np.random.default_rng(20261124)
ARMS = {"H1 retest_held k>=3": (E.kind == "retest_held") & (E.k >= 3), "retest_held k=1": (E.kind == "retest_held") & (E.k == 1),
        "retest_held all": E.kind == "retest_held", "break all": E.kind == "break"}
SD = {}
for name, m in ARMS.items():
    days = E.d[m].value_counts(); j = np.searchsorted(ud, days.index.to_numpy()); cnt = days.to_numpy()
    s0, n0 = us[j], un[j]; rep = np.repeat(np.arange(len(j)), cnt)
    P = [M[ix[s0[rep] + (rng.random(len(rep)) * n0[rep]).astype(np.int64)]].mean() for _ in range(200)]
    SD[name] = float(np.std(P)); print(name, "n", int(m.sum()), "days", len(days), "placebo SD", round(SD[name], 3), "MDE", round(2.97 * SD[name], 3), flush=True)
out = {"H1_MDE": round(2.97 * SD["H1 retest_held k>=3"], 3),
       "H2_MDE": round(2.97 * np.hypot(SD["H1 retest_held k>=3"], SD["retest_held k=1"]), 3),
       "H3_MDE": round(2.97 * np.hypot(SD["retest_held all"], SD["break all"]), 3), "n": {k: int(v.sum()) for k, v in ARMS.items()}}
print(json.dumps(out)); json.dump(out, open(f"{H}/data/power.json", "w"), indent=1)
