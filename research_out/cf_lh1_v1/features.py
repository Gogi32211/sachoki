"""CF_LH1_V1 — features (NO outcomes). User 2026-12-10 ("ki, daბeჭde da gaushvi"), plan in the chat.
Every 1D LH1 confirmation (🛤 top path: HH → LH1, backend/swing_path.py, numba port research_out/mtf_pivot_v1/events.py, app parity
0 mismatches) on the whole Book21 frame 2004-01-02 … 2026-10-28, with what is known at the confirmation bar:
  geometry  quality (s1), num, size (leg ATR), retr, dist (conf close below the LH1 pivot, ATR), refd (conf close below the HH, ATR), r1
  cf_in    a 🧊Coil-Floor fire on a bar in (LH1 pivot, conf]  — hist research_out/edge_hist_v1/fires.parquet ≤ 2021-09-30 (series ids),
            data/brain_edge_fires.parquet codes containing 🧊CF ≥ 2021-10-01 (raw symbols); the COILFLOOR_AGE_V1 sources
  oedge_in any OTHER Edge fire in (pivot, conf] (same two sources, setup ≠ Coil-Floor / codes without 🧊CF)
  universe  ok (Book21 eligible), L500 (top-500 by close × avg_vol_20d among ok rows that day), inSP (symbol on today's S&P 500 list)
The HOLD label of events.py is a forward outcome and is DROPPED here.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/cf_lh1_v1/features.py"""
import os, sys, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/mtf_pivot_v1"); sys.path.insert(0, f"{ROOT}/backend")
import logging; logging.disable(logging.WARNING)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def main():
    from book2 import Book21
    import events as EV
    import studio.paths as P
    bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; B = bk.B
    sym = B["sym"].to_numpy()
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
    h, l, c = (np.asarray(z, float) for z in (bk.h, bk.l, bk.c))
    dv = c * B.avg_vol_20d.to_numpy(float)
    rk = pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy()
    L500 = bk.ok & (rk <= 500)
    SP = set(duckdb.connect(P.ANALYTICS_DB, read_only=True).execute(
        "select distinct ticker from bars where universe='sp500' and date >= '2026-11-01'").fetchdf().ticker)
    inSP = pd.Series(sym).isin(SP).to_numpy()
    log("Book21", n, "rows,", len(starts), "series | liquid-500 rows", int(L500.sum()), "| S&P symbols today", len(SP))
    # ── Edge fires (rows) ──
    CF = np.zeros(n, bool); OE = np.zeros(n, bool)
    F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); F = F[F.d.astype(str) <= "2021-09-30"]
    for m_, arr, lab in ((F.setup == "🧊Coil-Floor", CF, "hist CF"), (F.setup != "🧊Coil-Floor", OE, "hist other")):
        G = F[m_]; r = bk.rows_of("series", G.ticker.to_numpy(), G.d.astype(str).to_numpy()); arr[r[r >= 0]] = True
        log(lab, len(G), "match", round(float((r >= 0).mean()), 4))
    Pf = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); Pf = Pf[Pf.d.astype(str) >= "2021-10-01"]
    assert not Pf.duplicated(["ticker", "d"]).any()
    codes = Pf.codes.astype(str)
    for m_, arr, lab in ((codes.str.contains("🧊CF"), CF, "prod CF"),
                         (codes.str.split().map(lambda s: any(x != "🧊CF" for x in s)), OE, "prod other")):
        G = Pf[m_]; r = bk.rows_of("sym", G.ticker.to_numpy(), G.d.astype(str).to_numpy()); arr[r[r >= 0]] = True
        log(lab, len(G), "match", round(float((r >= 0).mean()), 4))
    # ── LH1 events (all rows) ──
    X = EV.events(h, l, c, starts, ends)
    X = X[(X.side == "high") & (X.ev == "LH1")].drop(columns=["hold"]).reset_index(drop=True)
    piv = X.piv.to_numpy(np.int64); conf = X.conf.to_numpy(np.int64)
    ccf = np.r_[0, np.cumsum(CF)]; coe = np.r_[0, np.cumsum(OE)]
    X["cf_n"] = ccf[conf + 1] - ccf[piv + 1]                    # fires on bars piv+1 … conf (same series: rows are contiguous)
    X["oe_n"] = coe[conf + 1] - coe[piv + 1]
    X["cf_in"] = X.cf_n > 0; X["oedge_in"] = (X.oe_n > 0) & ~X.cf_in
    X["row"] = conf; X["d_conf"] = D[conf]; X["d_piv"] = D[piv]; X["tk"] = tk[conf]; X["sym"] = sym[conf]
    X["ok"] = bk.ok[conf]; X["L500"] = L500[conf]; X["inSP"] = inSP[conf]; X["close"] = c[conf]
    X["TEST"] = X.ok & ~X.L500 & ~X.inSP
    X = X.drop(columns=["si", "typ", "side"])
    X.to_parquet(f"{H}/data/lh1_events.parquet", index=False)
    log("LH1 events", len(X), "| TEST", int(X.TEST.sum()), "| liquid-500", int(X.L500.sum()),
        "| cf_in in TEST", int((X.TEST & X.cf_in).sum()), "tickers", X[X.TEST & X.cf_in].tk.nunique(),
        "| other-edge-only in TEST", int((X.TEST & X.oedge_in).sum()))
    log("cf_in TEST by year", X[X.TEST & X.cf_in].d_conf.str[:4].value_counts().sort_index().to_dict())
    np.save(f"{H}/data/cf_rows.npy", np.flatnonzero(CF))            # CF fire rows (for the descriptive 'CF at its own fire' arm)
    log("done")


if __name__ == "__main__":
    main()
