"""CF_TR_PAIR_V1 — features (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/cf_tr_pair_v1/features.py
Prod 🧊CF fires (data/brain_edge_fires.parquet, code '🧊CF', 2021-09 →) joined to the Book21 frame by (sym, d), fallback chain id.
TR events (research_out/tr_spring_v1/data/events.parquet — backend/tr_range.compute on the lake 1D frame, causal per bar):
  SPRING = the bar's TR event string contains 'SPRING';  CEIL = event contains 'CEIL' or touch_ceil (≥ 3 tops at the ceiling known).
Output data/events.parquet: (ticker, d, spring, ceil, ok) for every prod CF fire."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n


def rows(t, d):
    r = bk.rows_of("sym", t, d); m = r < 0
    if m.any():
        r[m] = bk.rows_of("ticker", t[m], d[m])
    return r


P = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); P["d"] = P.d.astype(str).str[:10]
P = P[P.codes.fillna("").str.split(" ").apply(lambda x: "🧊CF" in x)]
rc = rows(P.ticker.to_numpy(), P.d.to_numpy()); log("prod CF fires", len(P), "joined", round(float((rc >= 0).mean()), 4))
E = pd.read_parquet(f"{RO}/tr_spring_v1/data/events.parquet", columns=["ev", "touch_ceil", "ticker", "d"]); E["d"] = E.d.astype(str).str[:10]
E = E[E.d >= "2021-06-01"]
r = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy()); m = r < 0
if m.any():
    r[m] = bk.rows_of("sym", E.ticker.to_numpy()[m], E.d.to_numpy()[m])
log("TR events 2021-06+", len(E), "joined", round(float((r >= 0).mean()), 4))
ev = E.ev.fillna("").astype(str)
SP = np.zeros(n, bool); SP[r[(r >= 0) & ev.str.contains("SPRING").to_numpy()]] = True
CE = np.zeros(n, bool); CE[r[(r >= 0) & (ev.str.contains("CEIL") | E.touch_ceil.fillna(False)).to_numpy()]] = True
rc = np.unique(rc[rc >= 0])
O = pd.DataFrame({"ticker": bk.tk[rc], "d": bk.D[rc], "spring": SP[rc], "ceil": CE[rc], "ok": bk.ok[rc]})
O.to_parquet(f"{H}/data/events.parquet", index=False)
h = O[O.ok & (O.d >= "2022-01-03")]
log("eligible CF 2022+", len(h), "with SPRING", int(h.spring.sum()), "with CEIL", int(h.ceil.sum()), "days", h.d.nunique(),
    "SPRING days", h[h.spring].d.nunique(), "CEIL days", h[h.ceil].d.nunique())
log("done")
