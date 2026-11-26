"""LIQ_GRAB_BOS_V1 — features (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/liq_grab_bos_v1/features.py

Input: research_out/liq_grab_v1/data/events.parquet (sealed LIQ_GRAB_V1 definitions; key grab / key touch at bar g).
Confirmation (displacement / BOS), causal, per event bar g of the same chain:
  scan j = g+1 .. g+3; if low[j] < low[g] before a confirmation → FAILED (the grab low was taken out, no event);
  the first j with close[j] > high[g] → CONFIRMED; the event is stamped on bar j (entry = next open after j, Book21).
  No confirmation within 3 bars → UNCONFIRMED (no event).
Output data/events.parquet (ticker, d_grab, d, src ∈ grab / touch, lag 1..3, ok)."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); tk = bk.tk; n = bk.n
E = pd.read_parquet(f"{RO}/liq_grab_v1/data/events.parquet")
E = E[E.key & E.kind.isin(["grab", "touch"])].reset_index(drop=True)
g = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy()); assert (g >= 0).all()
h, l, c = bk.h, bk.l, bk.c
out_j = np.full(len(E), -1); state = np.full(len(E), "unconfirmed", dtype=object)
for k in (1, 2, 3):
    j = g + k; live = (state == "unconfirmed") & (j < n)
    live &= tk[np.minimum(j, n - 1)] == tk[g]
    jj = np.minimum(j, n - 1)
    fail = live & (l[jj] < l[g]); state[fail] = "failed"
    conf = live & ~fail & (c[jj] > h[g]); state[conf] = "confirmed"; out_j[conf] = jj[conf]
E["state"] = state; E["lag"] = np.where(out_j >= 0, out_j - g, 0)
log("states by src", E.groupby(["kind", "state"]).size().to_dict())
C = E[E.state == "confirmed"]; jr = out_j[E.state.to_numpy() == "confirmed"]
O = pd.DataFrame({"ticker": tk[jr], "d_grab": C.d.to_numpy(), "d": bk.D[jr], "src": C.kind.to_numpy(), "lag": C.lag.to_numpy(), "ok": bk.ok[jr]})
O = O.drop_duplicates(["ticker", "d", "src"])
O.to_parquet(f"{H}/data/events.parquet", index=False)
log("confirmed events", O.groupby(["src", "lag"]).size().to_dict(), "eligible", O.groupby("src").ok.sum().to_dict())
log("done")
