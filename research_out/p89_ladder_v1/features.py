"""P89_LADDER_V1 — features (NO outcomes). User 2026-12-10 ("ki, daiwye"), plan in the chat: the AMD case
2026-03-31 P2 → 04-01 P89+P50 → 04-02 P89+P3 (+40 % in 13 sessions) with the signals the Superchart showed on those bars.
Every 1D P89 (lake atom sig_p89 = body crosses EMA89 upward: open < EMA89 < close) on the Book21 frame 2004-01-02 … 2026-10-28,
with what is known at the P89 bar's close (bar t):
  ladder     a P2 / P3 / P50 on t−3 … t−1 (same series) — the "P-ladder" the AMD case showed; p89_prev = a P89 on t−3 … t−1
  p3_same    a P3 on t itself (the bar opened below EMA9/20/50/89 and closed above all four — AMD 04-02)
  co-signals the AMD bars' rare marks, each as "fired on any bar t−2 … t" (w3) and t−4 … t (w5, the plateau neighbour);
             count3 / count5 = how many of the 13 fired in w3 / w5
  breadth    share of that day's 500 most liquid stocks (close ≥ 8, $vol ≥ 3 M, causal) printing a P89 (lake-covered rows only)
  cell vars  band (<21 / 21-89 / ≥89), atrp (ATR14 / close), pos60 (close in the 60-bar high-low range), d89 ((close − EMA89) / ATR),
             body ((close − open) / ATR)
Lake marks come from the Analytics lake (analytics/engine.Store), joined to Book21 on (sym, d).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/p89_ladder_v1/features.py"""
import os, sys, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import logging; logging.disable(logging.WARNING)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)

P_CODES = {"P89": "sig_p89", "P2": "sig_p2", "P3": "sig_p3", "P50": "sig_p50"}
CO = {"L34": ["l_sig:L34"], "FRI34": ["sig_fri34"], "HILO": ["v4:hilo_buy"], "T9": ["sig_t9"], "BEST": ["sig_best"],
      "HL_STRONG": ["T|▽△|HL💪🏆 <10%", "T|▽△|HL💪🏆 +10%+"], "U3": ["U/DN:U3"], "PU": ["P/D:PU", "P/D:PUP"],
      "VBO": ["v4:vbo_up"], "G1L": ["GOG:G1L"], "FLY": ["sig_fly_abcd"], "T2G": ["sig_t2g"], "G6": ["sig_g6"]}


def lake_to_book(bk):
    """Book21 row of every lake row (−1 = not in the frame), via (sym, d)."""
    import pyarrow.parquet as pq
    from analytics import paths
    T = pq.read_table(paths.BARS, columns=["sym", "d"])
    ls = T.column("sym").to_pandas().astype("category"); ld = T.column("d").to_pandas()
    days = np.unique(np.r_[np.unique(ld.to_numpy()), np.unique(bk.D)])
    cats = pd.Index(ls.cat.categories)
    kl = ls.cat.codes.to_numpy().astype(np.int64) * 100000 + np.searchsorted(days, ld.to_numpy())
    bc = cats.get_indexer(bk.B["sym"].to_numpy())
    kb = np.where(bc >= 0, bc.astype(np.int64) * 100000 + np.searchsorted(days, bk.D), -1)
    o = np.argsort(kl, kind="stable"); ks = kl[o]
    dup = int((ks[1:] == ks[:-1]).sum())
    p = np.searchsorted(ks, kb); p = np.minimum(p, len(ks) - 1)
    hit = (kb >= 0) & (ks[p] == kb)
    l2b = np.full(len(kl), -1, np.int64); l2b[o[p[hit]]] = np.flatnonzero(hit)
    return l2b, hit, dup


def main():
    from book2 import Book21
    from analytics.engine import Store
    bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; B = bk.B
    o, h, l, c = (np.asarray(z, float) for z in (bk.o, bk.h, bk.l, bk.c))
    atr = B.atr_14.to_numpy(float); sym = B["sym"].to_numpy()
    l2b, cov, dup = lake_to_book(bk)
    log("Book21", n, "rows | lake rows", len(l2b), "| lake (sym,d) duplicates", dup, "| Book21 rows found in the lake", round(float(cov.mean()), 4),
        "| ok rows found", round(float(cov[bk.ok].mean()), 4))
    yr = D.astype("U4")
    log("ok-row lake coverage by year", pd.Series(cov[bk.ok]).groupby(yr[bk.ok]).mean().round(4).to_dict())
    st = Store.get()
    def flag(names):
        f = np.zeros(n, bool)
        for a in names:
            r = l2b[st.atom_rows(a)]; f[r[r >= 0]] = True
        return f
    F = {k: flag([v]) for k, v in P_CODES.items()}
    F.update({k: flag(v) for k, v in CO.items()})
    for k, v in F.items():
        log(f"{k:9s} rows {int(v.sum()):>9} | in ok rows {int((v & bk.ok).sum()):>8}")
    # same-series window helper: any(flag on rows j−b … j−a) for a ≤ b, rows contiguous per series
    pos_in = np.arange(n) - np.repeat(bk.starts, np.diff(np.r_[bk.starts, n]))      # bar number inside the series
    def win_any(f, a, b):
        cs = np.r_[0, np.cumsum(f)]; j = np.arange(n)
        lo = np.maximum(j - b, j - pos_in); hi = j - a + 1                         # rows [lo, hi)
        return (cs[np.maximum(hi, lo)] - cs[lo]) > 0
    # liquid top-500 (CF_LH1 convention: rank among ok rows) and causal breadth universe (rank among liq rows)
    dv = c * B.avg_vol_20d.to_numpy(float)
    L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
    LQ = bk.liq & (pd.Series(np.where(bk.liq, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500) & cov
    bq = pd.DataFrame({"d": D[LQ], "p": F["P89"][LQ]}).groupby("d").p.agg(["mean", "size"])
    bq_all = pd.DataFrame({"d": D[bk.liq & cov], "p": F["P89"][bk.liq & cov]}).groupby("d").p.mean()
    log("breadth (P89 share of the liquid-500) median", round(float(bq["mean"].median()), 4), "p90", round(float(bq["mean"].quantile(.9)), 4),
        "| days", len(bq), "| median names", int(bq["size"].median()))
    # EMA89 per series, pos60, body
    s = pd.Series(c); g = pd.Series(tk)
    ema89 = s.groupby(g.to_numpy()).transform(lambda x: x.ewm(span=89, adjust=False).mean()).to_numpy()
    ema89[pos_in < 89] = np.nan
    hh = pd.Series(h).groupby(g.to_numpy()).transform(lambda x: x.rolling(60, min_periods=60).max()).to_numpy()
    ll = pd.Series(l).groupby(g.to_numpy()).transform(lambda x: x.rolling(60, min_periods=60).min()).to_numpy()
    # ── P89 events ──
    ev = np.flatnonzero(F["P89"] & bk.ok & cov)
    X = pd.DataFrame({"row": ev, "d": D[ev], "tk": tk[ev], "sym": sym[ev], "close": c[ev], "ok": bk.ok[ev], "L500": L500[ev]})
    lad = {k: win_any(F[k], 1, 3)[ev] for k in ("P2", "P3", "P50", "P89")}
    X["ladder"] = lad["P2"] | lad["P3"] | lad["P50"]
    X["ladder_p2"] = lad["P2"]; X["ladder_p3"] = lad["P3"]; X["ladder_p50"] = lad["P50"]; X["p89_prev"] = lad["P89"]
    X["p3_same"] = F["P3"][ev]
    for k in CO:
        X[f"{k}_w3"] = win_any(F[k], 0, 2)[ev]; X[f"{k}_w5"] = win_any(F[k], 0, 4)[ev]
    X["count3"] = X[[f"{k}_w3" for k in CO]].sum(axis=1).astype(np.int16)
    X["count5"] = X[[f"{k}_w5" for k in CO]].sum(axis=1).astype(np.int16)
    X["breadth"] = bq["mean"].reindex(X.d).to_numpy(); X["breadth_n"] = bq["size"].reindex(X.d).to_numpy()
    X["breadth_all"] = bq_all.reindex(X.d).to_numpy()
    X["band"] = bk.band[ev]; X["atrp"] = bk.atrp[ev]
    X["pos60"] = (c[ev] - ll[ev]) / np.maximum(hh[ev] - ll[ev], 1e-12)
    X["d89"] = (c[ev] - ema89[ev]) / np.maximum(atr[ev], 1e-12); X["body"] = (c[ev] - o[ev]) / np.maximum(atr[ev], 1e-12)
    os.makedirs(f"{H}/data", exist_ok=True)
    X.to_parquet(f"{H}/data/p89_events.parquet", index=False)
    np.savez_compressed(f"{H}/data/flags.npz", cov=cov, L500=L500, **{k: np.flatnonzero(v) for k, v in F.items()})
    # summary (no outcomes)
    Lq = X[X.L500]
    log("P89 events", len(X), "| liquid-500", len(Lq), "| ladder share (L500)", round(float(Lq.ladder.mean()), 3),
        "| p3_same", round(float(Lq.p3_same.mean()), 3), "| p89_prev", round(float(Lq.p89_prev.mean()), 3))
    log("L500 events by year", Lq.d.str[:4].value_counts().sort_index().to_dict())
    log("L500 co-signal share w3", {k: round(float(Lq[f"{k}_w3"].mean()), 3) for k in CO})
    log("L500 co-signal share w5", {k: round(float(Lq[f"{k}_w5"].mean()), 3) for k in CO})
    log("L500 count3 dist", Lq.count3.value_counts().sort_index().to_dict(), "| count5", Lq.count5.value_counts().sort_index().to_dict())
    log("NaN cell vars (L500)", {k: int(Lq[k].isna().sum()) for k in ("atrp", "pos60", "d89", "body", "breadth")})
    log("d89 / body quantiles (L500)", np.nanpercentile(Lq.d89, [1, 33, 67, 99]).round(3).tolist(), np.nanpercentile(Lq.body, [1, 33, 67, 99]).round(3).tolist())
    a = X[(X.sym == "AMD") & (X.d >= "2026-03-25") & (X.d <= "2026-04-10")]
    log("AMD case rows\n" + a.drop(columns=[c_ for c_ in a.columns if c_.endswith("_w5")]).T.to_string())
    log("done")


if __name__ == "__main__":
    main()
