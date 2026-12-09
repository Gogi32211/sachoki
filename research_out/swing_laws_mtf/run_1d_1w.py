"""SWING_LAWS_MTF phase 1 — 1D (Book21 2004-01 … 2026-10) and 1W (weeks built from the same daily bars, Friday-ending).
Liquid = the bar is ok in Book21 and among that day's top-500 by dollar volume (1W: on the week's last day).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/swing_laws_mtf/run_1d_1w.py"""
import json
import os
import sys
import time

import numpy as np
import pandas as pd

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_)
sys.path.insert(0, H_); sys.path.insert(0, f"{RO}/ll_count_turn_v1")
import run as LLC  # noqa: E402  (Book21)
import analyze as AN  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def bounds(tk):
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(tk)]
    return starts.astype(np.int64), ends.astype(np.int64)


def main():
    bk = LLC.Book21(first="2004-01-02", last="2026-10-28")
    tk = bk.tk; D = bk.D
    vol = bk.B.volume.to_numpy(float)
    dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy()
    liq = bk.ok & (rk <= 500)
    year = pd.Series(D).str[:4].astype(np.int16).to_numpy()
    starts, ends = bounds(tk)
    A = {"o": bk.o.astype(float), "h": bk.h.astype(float), "l": bk.l.astype(float), "c": bk.c.astype(float), "v": vol, "year": year,
         "liquid": liq, "starts": starts, "ends": ends, "series_ticker": tk[starts]}
    log("1D arrays", len(tk), "bars,", len(starts), "series, liquid bars", int(liq.sum()))
    R1 = AN.analyze("1D", A)
    json.dump(R1, open(f"{H_}/laws_1D.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("1D done")
    # ── weekly
    df = pd.DataFrame({"tk": tk, "d": pd.to_datetime(D), "o": A["o"], "h": A["h"], "l": A["l"], "c": A["c"], "v": vol, "liq": liq})
    df["w"] = df.d.dt.to_period("W-FRI").astype("int64")
    W = df.groupby(["tk", "w"], sort=True).agg(o=("o", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), v=("v", "sum"),
                                               liq=("liq", "last"), d=("d", "last")).reset_index()
    del df
    tkw = W.tk.to_numpy(); sw, ew = bounds(tkw)
    AW = {"o": W.o.to_numpy(float), "h": W.h.to_numpy(float), "l": W.l.to_numpy(float), "c": W.c.to_numpy(float), "v": W.v.to_numpy(float),
          "year": W.d.dt.year.to_numpy(np.int16), "liquid": W.liq.to_numpy(bool), "starts": sw, "ends": ew, "series_ticker": tkw[sw]}
    log("1W arrays", len(W), "bars,", len(sw), "series")
    R2 = AN.analyze("1W", AW)
    json.dump(R2, open(f"{H_}/laws_1W.json", "w"), indent=1, ensure_ascii=False, default=str)
    log("1W done")


if __name__ == "__main__":
    main()
