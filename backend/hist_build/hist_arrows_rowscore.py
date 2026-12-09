"""hist_build/hist_arrows_rowscore.py — history of the Superchart rows that were stored only from a recent date
(user 2026-12-10 "gaakete mere da db bazashi sheinaxe rom arsebobdes"):
  arrows1d  1D T/Z arrows (tz_arrows.compute, the app's own rules) for 2004-01-01 … 2020-12-31 → data/hist/tz_arrows_hist.parquet
            (the live store data/tz_arrows.parquet keeps 2021+ and is rebuilt nightly — same columns)
  rowscore  🎚 row scores A / B / C (+ same-day deciles; ★ = a 1D ↑ arrow with A ≥ 20, ☆ 15-19) for 2004-01-02 … 2017-12-29 →
            data/hist/row_score_hist.parquet, via analytics.n61_rowscore.scores() UNCHANGED (frozen points, liquid mask as build())
  intra     4H / 1H T/Z arrows (tz_arrows_intra.compute) for 2022-01-01 … the live store's first day → data/hist/tz_arrows_intra_hist.parquet
Every part checks parity against the live store on an overlap window before writing. Research caveat: the arrow families were selected
on 2004-12 and the row-score points on 2004-21 — history inside those windows is in-sample for any study.
usage (from backend/): nice -n 10 .venv/bin/python hist_build/hist_arrows_rowscore.py arrows1d rowscore [intra]"""
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__)); BK = os.path.dirname(HERE)
sys.path.insert(0, BK)
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from analytics import paths  # noqa: E402
from analytics.engine import Store  # noqa: E402

ROOT = os.path.dirname(BK)
OUT = os.path.join(ROOT, "data", "hist")
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def write(df, name):
    os.makedirs(OUT, exist_ok=True); p = os.path.join(OUT, name); tmp = p + ".tmp"
    df.to_parquet(tmp, index=False); os.replace(tmp, p); log("wrote", p, len(df), "rows")


def arrows1d():
    import tz_arrows
    A = tz_arrows.compute(Store.get(), paths, since="2004-01-01")
    out = A[["sym", "d", "code", "arrow", "score", "n_up", "n_dn"]].rename(columns={"sym": "ticker", "d": "date"})
    live = pd.read_parquet(tz_arrows.STORE)
    ov = out[(out.date >= "2021-01-01") & (out.date <= "2021-06-30")].merge(
        live[(live.date >= "2021-01-01") & (live.date <= "2021-06-30")], on=["ticker", "date", "code"], how="outer", suffixes=("", "_live"), indicator=True)
    both = ov[ov._merge == "both"]
    agree = float((both.arrow.fillna("") == both.arrow_live.fillna("")).mean()) if len(both) else 0.0
    log(f"1D arrows parity 2021-H1: rows both {len(both)}, only-new {int((ov._merge == 'left_only').sum())}, only-live {int((ov._merge == 'right_only').sum())}, arrow agreement {agree:.4f}")
    if len(both) < 1000 or agree < 0.999:
        raise SystemExit("1D arrows parity FAILED — not writing")
    h = out[out.date < "2021-01-01"].reset_index(drop=True)
    log("1D arrows history", len(h), "coded bars", h.date.min(), "→", h.date.max(), "| ↑", int((h.arrow == "up").sum()), "↓", int((h.arrow == "dn").sum()))
    write(h, "tz_arrows_hist.parquet")


def rowscore():
    from analytics import n61_rowscore as N
    st = Store.get()
    B = pd.read_parquet(paths.BARS, columns=["sym", "d", "close", "avg_vol_20d", "atr_14"]); assert len(B) == st.N
    c = B.close.to_numpy(float); liq = (c >= 8) & (c * B.avg_vol_20d.to_numpy(float) >= 3e6) & np.isfinite(B.atr_14.to_numpy(float))
    el, sc = N.scores(st, log, mask=liq)
    df = pd.DataFrame({"sym": B.sym.to_numpy()[el], "d": B.d.astype(str).to_numpy()[el],
                       "A": sc["A"].astype(np.int16), "B": sc["B"].astype(np.int16), "C": sc["C"].astype(np.int16)})
    for k in ("A", "B", "C"):
        df[f"{k}_dec"] = np.minimum((df.groupby("d")[k].rank(pct=True, method="average") * 10).apply(np.ceil), 10).astype(np.int8)
    live = pd.read_parquet(N.APP_OUT)
    ov = df[(df.d >= "2018-01-02") & (df.d <= "2018-06-29")].merge(live[(live.d >= "2018-01-02") & (live.d <= "2018-06-29")], on=["sym", "d"], suffixes=("", "_live"))
    agree = float(((ov.A == ov.A_live) & (ov.B == ov.B_live) & (ov.C == ov.C_live)).mean()) if len(ov) else 0.0
    log(f"row score parity 2018-H1: {len(ov)} rows, A/B/C identical {agree:.4f}")
    if len(ov) < 10000 or agree < 0.999:
        raise SystemExit("row score parity FAILED — not writing")
    h = df[df.d < "2018-01-02"].reset_index(drop=True)
    log("row score history", len(h), "rows", h.d.min(), "→", h.d.max(), "| A ≥ 20 share", round(float((h.A >= 20).mean()) * 100, 2), "%")
    write(h, "row_score_hist.parquet")


def intra():
    import tz_arrows_intra as TI
    live = pd.read_parquet(TI.STORE)
    first = str(live.date.min())[:10]
    st = Store.get()
    A = pd.concat([TI.compute(st, paths, tf, "2022-01-01") for tf in ("4h", "1h")], ignore_index=True)
    out = A.rename(columns={"sym": "ticker", "d": "date"}) if "sym" in A.columns else A
    cols = [c for c in ("ticker", "date", "tf", "bin", "code", "arrow", "score", "n_up", "n_dn") if c in out.columns]
    out = out[cols]
    lo = live[(live.date >= first) & (live.date <= (pd.Timestamp(first) + pd.Timedelta(days=60)).strftime("%Y-%m-%d"))]
    key = [c for c in ("ticker", "date", "tf", "bin", "code") if c in out.columns and c in lo.columns]
    ov = out[(out.date >= lo.date.min()) & (out.date <= lo.date.max())].merge(lo, on=key, suffixes=("", "_live"))
    agree = float((ov.arrow.fillna("") == ov.arrow_live.fillna("")).mean()) if len(ov) else 0.0
    log(f"4H/1H arrows parity {lo.date.min()}…{lo.date.max()}: {len(ov)} rows, arrow agreement {agree:.4f} (live arrow bars {len(lo)})")
    if len(ov) < 200 or agree < 0.99:
        raise SystemExit("4H/1H arrows parity FAILED — not writing")
    h = out[out.date < first].reset_index(drop=True)
    log("4H/1H arrows history", len(h), "rows", h.date.min(), "→", h.date.max())
    write(h, "tz_arrows_intra_hist.parquet")


if __name__ == "__main__":
    for part in sys.argv[1:]:
        {"arrows1d": arrows1d, "rowscore": rowscore, "intra": intra}[part]()
    log("done")
