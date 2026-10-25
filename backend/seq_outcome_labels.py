"""Defined targets for the Exact Sequence tab (2026-10-25, user: "ar vicit ras vzomavt, sadamde unda mivides fasi").

Writes data/seq_outcomes.parquet — one row per (ticker, date) of the canonical 1D bars that have 61 bars of future:
  book_adj   — the BOOK exit (entry open[t+1]+15bp, 15 % stop, trail clip(12×ATR%, 15, 60) %, 60 bars) minus the
               mean of a random-phase every-40th-bar control in the same date × price band × ATR-quintile cell (pp).
               Same engine as research_out/udn_confirm_v1/common.py (Book.ret / trail_many), so a lookup in the tab is
               measured exactly like every sealed study.
  bar_hit    — 100 if +3 ATR is touched before −3 ATR within 20 bars from open[t+1] (low checked first = stop-first), else 0.
  bar_adj    — bar_hit minus the mean of ALL labelled bars in the same date × band × ATR-quintile cell (pp of probability).
Liquidity as the studies: close >= 8 and close × avg_vol_20d >= 3e6; Russell recon days excluded.
SEQ_TARGET_MINE_V1 (d9104cd99e3866b9): mined sequences do NOT keep their edge out of sample — read single lookups with that in mind.
Nightly (update_all.sh). usage: backend/.venv/bin/python seq_outcome_labels.py
"""
from __future__ import annotations

import os, sys

R = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(R, "data", "seq_outcomes.parquet")
BASE_HIT_NOTE = "unconditional barrier hit-rate is ~32 %"


def build() -> dict:
    import numpy as np, pandas as pd
    from numba import njit
    sys.path.insert(0, os.path.join(R, "research_out", "udn_confirm_v1"))
    from common import Book  # noqa: E402  (shared research engine — one definition of the book exit)
    from qlib_lab.combo_lab.search_v2 import russell_recon_days

    Bk = Book(seed=20261023)
    n, D, tk = Bk.n, Bk.D, Bk.tk
    recon = np.isin(D, [str(x) for x in russell_recon_days()])
    ok = Bk.liq & (np.arange(n) + 61 < Bk.ends_of) & ~recon
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
    rng = np.random.default_rng(20261023)
    ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
    q = lambda ix: np.searchsorted(Bk.qs, Bk.atrp[ix])
    C = pd.DataFrame({"d": D[ctrl], "b": Bk.band[ctrl], "q": q(ctrl), "r": Bk.ret(ctrl)}).dropna()
    cm = C.groupby(["d", "b", "q"]).r.mean()
    el = np.flatnonzero(ok)
    book_adj = Bk.ret(el) - cm.reindex(pd.MultiIndex.from_arrays([D[el], Bk.band[el], q(el)])).to_numpy()

    @njit(cache=False)
    def barrier(o, h, l, atrp, idx, ends_of):
        out = np.full(len(idx), np.nan)
        for k in range(len(idx)):
            b = idx[k]
            if b + 21 > ends_of[b]:
                continue
            e = o[b + 1]; w = 3.0 * atrp[b]
            if not (e > 0) or not (w == w):
                continue
            up = e * (1 + w); dn = e * (1 - w); r = 0.0
            for j in range(b + 1, b + 21):
                if l[j] <= dn:
                    r = 0.0; break
                if h[j] >= up:
                    r = 100.0; break
            out[k] = r
        return out

    hit = barrier(Bk.o, Bk.h, Bk.l, Bk.atrp, el.astype(np.int64), Bk.ends_of)
    df = pd.DataFrame({"ticker": tk[el], "date": pd.to_datetime(D[el]).date, "book_adj": book_adj.astype("float32"),
                       "bar_hit": hit.astype("float32"), "d": D[el], "b": Bk.band[el], "q": q(el)})
    df["bar_adj"] = (df.bar_hit - df.groupby(["d", "b", "q"]).bar_hit.transform("mean")).astype("float32")
    df = df.drop(columns=["d", "b", "q"])
    tmp = OUT + ".tmp"
    df.to_parquet(tmp, index=False); os.replace(tmp, OUT)
    return {"rows": int(len(df)), "first": str(df.date.min()), "last": str(df.date.max()),
            "book_adj_mean": round(float(np.nanmean(df.book_adj)), 3), "bar_hit_mean": round(float(np.nanmean(df.bar_hit)), 2)}


if __name__ == "__main__":
    print(build())
