"""EXPLOSIVE_BREAK_V1 — features only, NO outcome is read (no R2 / A2 / M2 / forward column is touched).
usage (repo root):  nice -n 10 backend/.venv/bin/python research_out/explosive_break_v1/features.py

TRANSFER universe (never examined in BOX_RETEST_PATH_V1 / its runaway profile, which used liquid-500 days only):
Book21-eligible rows whose point-in-time liquidity rank (close × avg_vol_20d among eligible rows of the day) is 501 … 2000.
Zone = the app's ▭ box: ai_journal.structure.box_causal (= bases.track_causal, BOX_CFG) run causally on every chain that has such a
day (full chain history, frame atr_14, as STRUCT_MTF_V1). Event = a DRAWN up exit (the exits list after BOX_COOL) on a transfer day.
Columns (all known at the exit bar's close): row, ticker, sym, d, ceil, floor, tol, box_len (rep box length), box_h (%),
dist = (close − ceil) / atr_14, volx = volume / avg_vol_20d of the previous bar, explosive = dist ≥ 1.4 AND volx ≥ 1.5, band.
→ data/events.parquet"""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import multiprocessing as mp  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from ai_journal.structure import box_causal  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
FIRST, LAST = "2004-01-02", "2026-10-28"
NW = int(os.environ.get("WORKERS", 6))
DIST, VOLX = 1.4, 1.5
G = {}


def _one_chain(se):
    s, e = se
    h, l, c, a = G["h"][s:e], G["l"][s:e], G["c"][s:e], G["atr"][s:e]
    if e - s < 60:
        return []
    bases, exits = box_causal(h, l, c, a)
    drawn = {int(x["i"]) for x in exits if x["dir"] == "up"}
    out = []
    for b in bases:
        ex = b.get("exit")
        if not ex or ex[1] != "up" or int(ex[0]) not in drawn:
            continue
        t = int(ex[0]); r = b["rep"]
        out.append((s + t, float(r["ceil"]), float(r["floor"]), float(r["tol"]), int(r["t"] - r["s"] + 1)))
    return out


def main():
    from book2 import Book21
    bk = Book21(first=FIRST, last=LAST); B = bk.B
    av20 = B.avg_vol_20d.to_numpy(float); vol = B.volume.to_numpy(float); atr = B.atr_14.to_numpy(float)
    dv = bk.c * av20
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(bk.D).rank(ascending=False, method="first").to_numpy()
    TU = bk.ok & (rk > 500) & (rk <= 2000)
    log("frame", bk.n, "ok", int(bk.ok.sum()), "transfer rows (rank 501-2000)", int(TU.sum()), "days", len(np.unique(bk.D[TU])))
    G.update(h=bk.h, l=bk.l, c=bk.c, atr=atr)
    starts = bk.starts; ends = np.r_[starts[1:], bk.n]
    se = [(int(s), int(e)) for s, e in zip(starts, ends) if TU[s:e].any()]
    log("chains with a transfer day", len(se), "bars", sum(e - s for s, e in se))
    out = []
    with mp.get_context("fork").Pool(NW) as pool:
        for i, r in enumerate(pool.imap_unordered(_one_chain, se, chunksize=4)):
            out += r
            if i % 500 == 0:
                log("chains", i, "up exits", len(out))
    U = pd.DataFrame(out, columns=["row", "ceil", "floor", "tol", "box_len"])
    U = U[TU[U.row.to_numpy()]].sort_values("row").reset_index(drop=True)
    r = U.row.to_numpy()
    U["ticker"] = bk.tk[r]; U["sym"] = B.sym.to_numpy()[r]; U["d"] = bk.D[r]
    U["box_h"] = (U.ceil / U.floor - 1) * 100
    U["dist"] = (bk.c[r] - U.ceil.to_numpy()) / atr[r]
    U["volx"] = vol[r] / np.where(av20[r - 1] > 0, av20[r - 1], np.nan)
    U["explosive"] = (U.dist >= DIST) & (U.volx >= VOLX)
    U["band"] = bk.band[r]
    U.to_parquet(f"{H}/data/events.parquet", index=False)
    log("events", len(U), "tickers", U.ticker.nunique(), "explosive share", round(U.explosive.mean(), 3),
        "dist-only", round(((U.dist >= DIST) & ~(U.volx >= VOLX)).mean(), 3), "vol-only", round((~(U.dist >= DIST) & (U.volx >= VOLX)).mean(), 3))
    log("by year", U.d.str[:4].value_counts().sort_index().to_dict())
    log("explosive by year", U[U.explosive].d.str[:4].value_counts().sort_index().to_dict())


if __name__ == "__main__":
    main()
