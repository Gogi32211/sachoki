"""SEQUENCE — SPRING(1m) → good P89 → good zone breakout (descriptive, user 2026-11-22, plan approved "ki, daiwye").

Zone v2 (spring_zone.zones_v2, causal). For every zone that breaks UP (close > box hi + 0.5 ATR) at row bk:
  GOOD BREAKOUT  vol_bk ≥ 1.5 × avg_vol_20d(bk-1) · close in top 1/3 of the bar · close ≤ hi + 2 ATR (not extended)
  SPRING1M       a reclaim day r inside the active zone (zid[r] = k, r < bk) whose undercut day had first hour < 0 and close > VWAP
  GOOD P89       row p inside the zone (zid[p] = k, p < bk): open < EMA89 < close (span 89, adjust=False, warm-up 178 bars),
                 vol ≥ 1.3 × avg_vol_20d(p-1), close in top 1/3 of the bar
  CHAIN          some r < p with p - r ≤ 15 and bk - p ≤ 20
Entry = Book21 next open after bk (the chain is only complete at bk's close). Arms at good-breakout rows:
  (a) all good breakouts · (b) spring before bk · (c) good P89 within 20 before bk · (d) full chain · (n) neither spring nor P89
Contrast X vs Y = M_X − mean M of Y in the same cell (year × $vol q × ATR q), day-clustered bootstrap CI.
FIRST TEST: (d) − (a) < +0.5 pp or n(d) < 80 → STOP. Outcomes READ 2004-01..2012-12 only, liquid-500.
usage: nice -n 15 backend/.venv/bin/python research_out/zone_1m_anatomy/sequence.py"""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, H)
import numpy as np, pandas as pd, duckdb  # noqa: E401
from multiprocessing import Pool  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from spring_zone import zones_v2, m1_sig  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
UNI = sys.argv[1] if len(sys.argv) > 1 else "liquid500"; SFX = "" if UNI == "liquid500" else f"_{UNI}"
LO_D, HI_D = "2004-01-02", "2012-12-31"; rng = np.random.default_rng(20261122)


def main():
    bk = Book21(first=LO_D, last="2026-10-28"); n = bk.n; c = bk.c; h = bk.h; l = bk.l; o = bk.o; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); sym = bk.B["sym"].to_numpy(); av = bk.B["avg_vol_20d"].to_numpy(float); vol = bk.B["volume"].to_numpy(float)
    atr = bk.atrp
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos_in = idx - starts[sid]
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends)
    Z0, ZB, ZL, ZHI = (np.asarray(x) for x in (Z0, ZB, ZL, ZHI)); log("zones", len(Z0), "UP", int((ZL == 1).sum()))
    # prior-20 low undercut → reclaim
    p20 = pd.Series(l).groupby(sid).transform(lambda x: x.shift(1).rolling(20, min_periods=20).min()).to_numpy()
    und = (l < p20) & (pos_in >= 21); rec_day = np.full(n, -1)
    for u in np.flatnonzero(und):
        for r in range(u, min(u + 4, ends[sid[u]])):
            if c[r] > p20[u]:
                if rec_day[r] < 0:
                    rec_day[r] = u
                break
    REC = rec_day >= 0
    e89 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=89, adjust=False).mean()).to_numpy()
    avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan
    cpos = (c - l) / np.where(h > l, h - l, np.nan)
    P89 = (o < e89) & (c > e89) & (pos_in >= 178)
    GP89 = P89 & (vol >= 1.3 * avp) & (cpos >= 2 / 3)
    # liquid-500 + window
    R = duckdb.connect().execute(f"""select sym, d, rank() over (partition by d order by close*avg_vol_20d desc) rk
        from read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet')
        where close >= 8 and close*avg_vol_20d >= 3e6 and d <= '{HI_D}'""").df()
    R["d"] = R.d.astype(str); R = R[R.rk <= 500]; L5 = np.zeros(n, bool); r5 = bk.rows_of("sym", R.sym.to_numpy(), R.d.to_numpy()); L5[r5[r5 >= 0]] = True
    if UNI == "all":
        L5[:] = True                                                                          # full Book21 universe (EL keeps the liquidity floor)
    W = bk.in_window(idx, LO_D, HI_D)
    # breakout rows (UP) studied: liquid-500, eligible, in window
    up = np.flatnonzero(ZL == 1); bkr = ZB[up]; keep = EL[bkr] & L5[bkr] & W[bkr]; up = up[keep]; bkr = bkr[keep]
    mg = atr[bkr] * c[bkr]
    good = (vol[bkr] >= 1.5 * avp[bkr]) & (cpos[bkr] >= 2 / 3) & (c[bkr] <= ZHI[up] + 2 * mg)
    log("UP breaks studied", len(up), "good", int(good.sum()))
    # 1m for reclaim days inside these zones
    zset = set(up.tolist())
    recs = np.flatnonzero(REC & (zid >= 0)); recs = recs[np.isin(zid[recs], up)]
    tasks = {}
    for u in np.unique(rec_day[recs]):
        tasks.setdefault(sym[u], []).append(D[u])
    log("1m tasks", len(tasks), "symbols", sum(len(v) for v in tasks.values()), "undercut days")
    sig = {}
    with Pool(6) as pool:
        for res in pool.imap_unordered(m1_sig, list(tasks.items()), chunksize=4):
            for s_, d_, fh, vp in res:
                sig[(s_, d_)] = (fh, vp)
    rec1 = np.array([bool(q and q[0] < 0 and q[1] > 0) for q in (sig.get((sym[rec_day[r]], D[rec_day[r]])) for r in recs)], bool)
    spr_by_zone, any_rec_by_zone = {}, {}
    for r, ok_ in zip(recs, rec1):
        any_rec_by_zone.setdefault(zid[r], []).append(r)
        if ok_:
            spr_by_zone.setdefault(zid[r], []).append(r)
    gp = np.flatnonzero(GP89 & (zid >= 0)); gp = gp[np.isin(zid[gp], up)]; p_by_zone = {}
    for p in gp:
        p_by_zone.setdefault(zid[p], []).append(p)
    ap = np.flatnonzero(P89 & (zid >= 0)); ap = ap[np.isin(zid[ap], up)]; ap_by_zone = {}
    for p in ap:
        ap_by_zone.setdefault(zid[p], []).append(p)
    rows = []
    for k, b, g in zip(up, bkr, good):
        S = spr_by_zone.get(k, []); P = [p for p in p_by_zone.get(k, []) if b - p <= 20]; Pa = [p for p in ap_by_zone.get(k, []) if b - p <= 20]
        pairs = [(r, p) for p in P for r in S if 0 < p - r <= 15]; chain = len(pairs) > 0
        rc, pc = (max(pairs, key=lambda x: (x[1], x[0])) if pairs else (max(S) if S else -1, max(P) if P else -1))   # latest pair (closest to the breakout)
        chain_anyP = any(0 < p - r <= 15 for p in Pa for r in S)
        chain_anyS = any(0 < p - r <= 15 for p in P for r in any_rec_by_zone.get(k, []))
        rows.append((k, b, g, len(S) > 0, len(P) > 0, chain, len(Pa) > 0, chain_anyP, chain_anyS, len(any_rec_by_zone.get(k, [])) > 0, rc, pc))
    E = pd.DataFrame(rows, columns=["zone", "j", "good", "spring", "p89", "chain", "p89_any", "chain_anyP", "chain_anyS", "spring_no1m_any", "r_row", "p_row"])
    RSI = bk.B["rsi_14"].to_numpy(float)
    def at(rows_):
        rows_ = np.asarray(rows_); return np.where(rows_ >= 0, RSI[np.maximum(rows_, 0)], np.nan)
    E["rsi_und"] = np.where(E.r_row >= 0, at(np.where(E.r_row >= 0, rec_day[np.maximum(E.r_row, 0)], -1)), np.nan)
    E["rsi_rec"] = at(E.r_row); E["rsi_p89"] = at(E.p_row); E["rsi_bo"] = at(E.j)
    E["e89_dist_bo_atr"] = (c[E.j] - e89[E.j]) / (atr[E.j] * c[E.j])
    j = E.j.to_numpy(); yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[EL & W]):
        g_ = np.flatnonzero(EL & W & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    E = E.assign(sym=sym[j], d=D[j], yr=yrs[j], M=M[j], raw60=bk.R2[j], aq=np.asarray(bk.aq(j)), band=bk.band[j], dvq=dvq[j],
                 zone_age=j - Z0[E.zone.to_numpy()], ext_atr=(c[j] - ZHI[E.zone.to_numpy()]) / (atr[j] * c[j]))
    E["cell"] = E.yr + "_" + E.dvq.astype(str) + "_" + E.aq.astype(str)
    E.to_parquet(f"{H}/data/sequence_events{SFX}.parquet")

    def stat(X, name, Y=None):
        r = {"arm": name, "n": int(len(X)), "days": int(X.d.nunique()), "tickers": int(X.sym.nunique()),
             "M_mean": round(X.M.mean(), 2), "M_med": round(X.M.median(), 2), "raw60_mean": round(X.raw60.mean(), 2), "raw60_med": round(X.raw60.median(), 2),
             "P_raw60_ge30": round((X.raw60 >= 30).mean() * 100, 1), "P_raw60_le_m20": round((X.raw60 <= -20).mean() * 100, 1)}
        if Y is not None and len(X) >= 10:
            cm = Y.groupby("cell").M.mean(); ref = X.cell.map(cm); k_ = ref.notna(); x = (X.M[k_] - ref[k_]).to_numpy(); dd = X.d[k_].to_numpy()
            ud, di = np.unique(dd, return_inverse=True); s_ = np.bincount(di, x); w_ = np.bincount(di).astype(float)
            bs = [(lambda I: s_[I].sum() / w_[I].sum())(rng.integers(0, len(ud), len(ud))) for _ in range(1000)]
            yr = pd.Series(x).groupby(X.yr[k_].to_numpy()).mean()
            r.update({"vs": Y.attrs.get("name"), "delta": round(x.mean(), 2), "ci95": f"[{np.percentile(bs, 2.5):.2f}, {np.percentile(bs, 97.5):.2f}]",
                      "yrs_pos": f"{int((yr > 0).sum())}/{len(yr)}", "n_matched": int(k_.sum())})
        return r
    G = E[E.good].copy(); G.attrs["name"] = "(a) all good breakouts"
    ALL = E.copy(); ALL.attrs["name"] = "all UP breakouts"
    b_ = G[G.spring]; b_.attrs["name"] = "(b) spring→breakout"; c_ = G[G.p89]; c_.attrs["name"] = "(c) P89→breakout"
    d_ = G[G.chain]; n_ = G[~G.spring & ~G.p89]; n_.attrs["name"] = "(n) neither"
    T = [stat(ALL, "all UP breakouts"), stat(G, "(a) all good breakouts", ALL), stat(n_, "(n) good, neither", G), stat(b_, "(b) spring→good BO", G),
         stat(c_, "(c) good P89→good BO", G), stat(d_, "(d) CHAIN vs (a)", G), stat(d_, "(d) CHAIN vs (b)", b_), stat(d_, "(d) CHAIN vs (c)", c_),
         stat(G[G.spring & G.p89 & ~G.chain], "(b∧c, wrong order/too far) vs (a)", G),
         stat(E[~E.good & E.chain], "chain + NOT-good BO vs all", ALL),
         stat(G[G.chain_anyP], "chain with ANY P89 vs (a)", G), stat(G[G.chain_anyS], "chain with spring w/o 1m vs (a)", G)]
    for bb, bn in enumerate(("<21", "21-89", ">=89")):
        T.append(stat(d_[d_.band == bb], f"(d) CHAIN band {bn} vs (a)", G))
    T = pd.DataFrame(T); pd.set_option("display.width", 260); pd.set_option("display.max_columns", 20)
    print(T.to_string(index=False), flush=True)
    RS = {}
    for nm, X in (("good BO all", G), ("spring->BO", b_), ("P89->BO", c_), ("CHAIN", d_)):
        RS[nm] = {k_: {"q25": round(float(X[k_].quantile(.25)), 1), "median": round(float(X[k_].median()), 1), "q75": round(float(X[k_].quantile(.75)), 1), "n": int(X[k_].notna().sum())}
                  for k_ in ("rsi_und", "rsi_rec", "rsi_p89", "rsi_bo") if X[k_].notna().sum() >= 5}
    print("RSI by step", json.dumps(RS, indent=0), flush=True)
    RB = {}
    for nm, X in (("good BO all", G), ("spring->BO", b_), ("CHAIN", d_)):
        bins = pd.cut(X.rsi_bo, [0, 60, 65, 70, 75, 80, 101]); cmG2 = G.groupby("cell").M.mean(); dl = X.M - X.cell.map(cmG2)
        RB[nm] = pd.DataFrame({"n": X.groupby(bins, observed=False).size(), "M_mean": X.groupby(bins, observed=False).M.mean().round(2),
                               "M_med": X.groupby(bins, observed=False).M.median().round(2), "delta_vs_goodBO": dl.groupby(bins, observed=False).mean().round(2),
                               "P_ge30": X.groupby(bins, observed=False).raw60.apply(lambda v: round((v >= 30).mean() * 100, 1))}).reset_index().astype(str).to_dict("records")
        print("RSI@BO", nm, pd.DataFrame(RB[nm]).to_string(index=False), flush=True)
    dd_ = T.loc[T.arm == "(d) CHAIN vs (a)"].iloc[0]
    stop = bool(dd_["n"] < 80 or not np.isfinite(dd_.get("delta", np.nan)) or dd_["delta"] < 0.5)
    srt = d_.sort_values("M", ascending=False); cmG = G.groupby("cell").M.mean()
    def dlt(X):
        ref = X.cell.map(cmG); return round(float((X.M - ref).dropna().mean()), 2)
    robust = {"delta_all": dlt(srt), "delta_drop_top3": dlt(srt.iloc[3:]), "delta_drop_top5": dlt(srt.iloc[5:]), "median_M": round(float(srt.M.median()), 2),
              "share_pos": round(float((srt.M > 0).mean()), 2)}
    log("ROBUST", robust, "· pre-registered pass = delta >= 0.5 & median > 0 & drop-top3 > 0")
    log("FIRST TEST (d)-(a)", dd_.get("delta"), "n", dd_["n"], "STOP" if stop else "PASS")
    ch = d_.sort_values("M", ascending=False)[["sym", "d", "M", "raw60", "zone_age", "ext_atr", "rsi_und", "rsi_rec", "rsi_p89", "rsi_bo"]].round(2)
    ch.to_csv(f"{H}/SEQUENCE_chain_events{SFX}.csv", index=False)
    print(ch.head(20).to_string(index=False))
    json.dump({"note": "descriptive; liquid-500; zone v2 UP breaks; outcomes 2004-01..2012-12 ONLY", "first_test": {"delta_d_vs_a": dd_.get("delta"), "n": int(dd_["n"]),
               "STOP": stop}, "robust": robust, "rsi_by_step": RS, "M_by_rsi_at_breakout": RB, "universe": UNI, "table": T.to_dict("records"), "chain_by_year": d_.yr.value_counts().sort_index().to_dict()},
              open(f"{H}/SEQUENCE{SFX}.json", "w"), indent=1, default=str, ensure_ascii=False)
    log("done")


if __name__ == "__main__":
    main()
