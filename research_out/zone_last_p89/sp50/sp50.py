"""ZONE_LAST_P89 · SP50 list (user 2026-11-23: 50 S&P 500 stocks, list the signals that co-occur on the good P89 bar before a zone exit).
50 tickers = seeded random draw (20261124) from the current S&P 500 snapshot (backend/SP500_CURRENT_MASSIVE_TICKER_MAP_V1.json) among those in the
zone store. 2004-01-02 → 2026-11-20. GOOD = the zone's LAST in-zone P89, exit UP <= 10 bars later, Book60 raw (next open, 15 % stop, ATR×12 trail,
60 bars) >= +10 %. Each good bar lists: TZ code, L code, previous bar TZ, volume ×, CLV, distance to box top (ATR), P34, 🏛 TR phase/type/events,
and every Superchart flag = 1 on that bar (studio hist ≤ 2021 / app ≤ data end; pivot/swing columns dropped = lookahead).
Frequency table: share of GOOD bars carrying the signal vs share of all OTHER in-zone P89 bars of the same 50 tickers (ratio)."""
import json, os, sys, time
import multiprocessing as mp
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(os.path.dirname(H)); ROOT = os.path.dirname(RO)
sys.path[:0] = [f"{ROOT}/backend", f"{RO}/protocol_v2"]
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"; LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
LO, HI = "2004-01-02", "2026-11-20"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SP = [r["massive_ticker"] for r in json.load(open(f"{ROOT}/backend/SP500_CURRENT_MASSIVE_TICKER_MAP_V1.json"))["rows"]]
bk = Book21(first=LO, last=HI, hist=LAKE); n = bk.n; D = bk.D; SYM = bk.B["sym"].to_numpy()
starts = bk.starts; ends = np.r_[starts[1:], n]; chain = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))


def trwork(chs):
    from tr_range import compute
    out = {}
    for ch in chs:
        s, e = starts[ch], ends[ch]; r = compute(bk.h[s:e], bk.l[s:e], bk.c[s:e])
        ev = [sorted(set(v.split("→")[0] for v in ((x or {}).get("tr_ev") or []))) for x in r]
        for j in WANT[ch]:
            x = r[j - s] or {}
            out[j] = (x.get("tr_phase") or "-", x.get("tr_type") or "-", x.get("tr_pos") or "-", " ".join(ev[j - s]),
                      " ".join(sorted(set(sum(ev[max(0, j - s - 3):j - s], [])))))
    return out


if __name__ == "__main__":
    S = pd.read_parquet(f"{ST}/daily.parquet", filters=[("sym", "in", SP)])
    have = sorted(set(S.sym)); pick = sorted(np.random.default_rng(20261124).choice(have, 50, replace=False))
    log("S&P names in store", len(have), "picked", pick)
    S = S[S.sym.isin(pick) & (S.zone >= 0)].merge(pd.read_parquet(f"{ST}/zones.parquet", columns=["zone", "zb_d", "zl"]), on="zone")
    S = S[S.zb_d.notna() & (S.zl != 0) & (S.d < S.zb_d)]
    P = S[S.p89].copy(); P["j"] = bk.rows_of("sym", P.sym.to_numpy(), P.d.to_numpy()); P = P[P.j >= 0]
    P["jb"] = bk.rows_of("sym", P.sym.to_numpy(), P.zb_d.to_numpy()); P = P[P.jb > P.j].reset_index(drop=True)
    P["is_last"] = P.d == P.groupby("zone").d.transform("max"); P["bte"] = P.jb - P.j
    j = P.j.to_numpy(); P["R60"] = bk.R2[j]
    P["good"] = P.is_last & (P.zl == 1) & (P.bte <= 10) & (P.R60 >= 10)
    vol = bk.B["volume"].to_numpy(float); av = bk.B["avg_vol_20d"].to_numpy(float); atr = bk.atrp * bk.c
    P["vx"] = (vol[j] / av[j]).round(2); P["clv"] = ((bk.c[j] - bk.l[j]) / np.maximum(bk.h[j] - bk.l[j], 1e-9)).round(2)
    P["top_atr"] = ((P.zhi.to_numpy() - bk.c[j]) / atr[j]).round(2); P["rsi"] = np.round(bk.rsi[j], 0)
    global WANT
    WANT = pd.Series(j).groupby(chain[j]).apply(list).to_dict(); chs = sorted(WANT)
    with mp.get_context("fork").Pool(6) as pool:
        res = pool.map(trwork, [chs[i::12] for i in range(12)])
    TR = {k: v for r in res for k, v in r.items()}
    P[["tr_phase", "tr_type", "tr_pos", "tr_ev", "tr_ev3"]] = pd.DataFrame([TR[x] for x in j])
    con = duckdb.connect(); con.execute("SET memory_limit='4GB'")
    con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
    con.execute(f"ATTACH '{ROOT}/data/studio_analytics.duckdb' AS p (READ_ONLY)")
    flags = [c for c, in con.execute("select column_name from information_schema.columns where table_catalog='h' and table_name='bars' and data_type='SMALLINT'").fetchall()
             if not any(k in c for k in ("pivot", "swing"))]
    cats = ["combo_sig", "vol_sig", "ult_sig", "b_sig", "g_sig", "fly_sig", "u_sig", "dn_sig"]
    K = pd.DataFrame({"sym": P.sym, "d": P.d, "ev": np.arange(len(P))}); con.register("K", K)
    sel = ", ".join(f'b."{f}"' for f in flags + cats)
    q = lambda db, cond: f"""SELECT K.ev, {sel} FROM K JOIN {db}.bars b ON b.ticker = K.sym AND b.date = CAST(K.d AS DATE)
                              WHERE {cond} QUALIFY row_number() OVER (PARTITION BY K.ev ORDER BY b.universe) = 1"""
    X = pd.concat([con.execute(q("h", "b.universe='hist' AND b.date <= '2021-12-31'")).df(),
                   con.execute(q("p", "b.universe <> 'index' AND b.date >= '2022-01-01'")).df()]).drop_duplicates("ev").set_index("ev")
    con.close(); log("studio coverage", len(X), "of", len(P))
    F = X[flags].reindex(range(len(P))).fillna(0).astype(int)
    P["has_studio"] = P.index.isin(X.index)
    P["flags"] = [" ".join(c for c in flags if row[c] > 0) for _, row in F.iterrows()]
    for c in cats:
        P[c] = X[c].reindex(range(len(P)))
    G = P[P.good].copy(); O = P[~P.good & P.has_studio]
    log("in-zone P89 events", len(P), "GOOD", len(G), "tickers with a GOOD", G.sym.nunique())
    cols = ["sym", "d", "k89", "bte", "R60", "tz", "lsig", "tz_prev", "vx", "clv", "top_atr", "rsi", "p34", "tr_phase", "tr_type", "tr_pos", "tr_ev", "tr_ev3"] + cats + ["flags"]
    G.sort_values(["sym", "d"])[cols].to_csv(f"{H}/SP50_GOOD_P89_LIST.csv", index=False)
    # frequency table: GOOD vs other in-zone P89 (same 50 tickers)
    Gs = G[G.has_studio]; rows = []
    def add(name, g, o, fam):
        if g.sum() >= 3: rows.append((fam, name, int(g.sum()), round(g.mean() * 100, 1), round(o.mean() * 100, 1), round(g.mean() / max(o.mean(), 1e-9), 2)))
    for f in flags:
        add(f, F.loc[Gs.index, f] > 0, F.loc[O.index, f] > 0, "Superchart")
    for col, fam in (("tz", "TZ"), ("lsig", "L"), ("tz_prev", "prev TZ")):
        for v in G[col].dropna().unique(): add(f"{col}={v}", Gs[col] == v, O[col] == v, fam)
    for c in cats:
        for v in G[c].dropna().unique():
            if str(v): add(f"{c}={v}", Gs[c] == v, O[c] == v, "combo")
    for v in ("SPRING", "LPS", "ST(B)", "UT(B)", "SOS", "BC", "LPSY", "UT", "AR", "SC"):
        add(f"🏛 {v} (bar or 3 before)", (Gs.tr_ev + " " + Gs.tr_ev3).str.split().apply(lambda s: v in s), (O.tr_ev + " " + O.tr_ev3).str.split().apply(lambda s: v in s), "🏛 TR")
    for v in ("A", "B", "C", "D", "E"): add(f"🏛 phase {v}", Gs.tr_phase == v, O.tr_phase == v, "🏛 TR")
    add("P34 same bar", Gs.p34, O.p34, "EMA"); add("vol 1.5-2.5×", Gs.vx.between(1.5, 2.5), O.vx.between(1.5, 2.5), "bar")
    add("vol < 1×", Gs.vx < 1, O.vx < 1, "bar"); add("vol ≥ 2.5×", Gs.vx >= 2.5, O.vx >= 2.5, "bar")
    add("close above box top", Gs.top_atr < 0, O.top_atr < 0, "bar"); add("CLV ≥ 0.67", Gs.clv >= .67, O.clv >= .67, "bar")
    T = pd.DataFrame(rows, columns=["family", "signal", "n_good", "good_%", "other_%", "ratio"]).sort_values("good_%", ascending=False)
    T.to_csv(f"{H}/SP50_SIGNAL_FREQUENCY.csv", index=False)
    pd.set_option("display.width", 220); pd.set_option("display.max_rows", 300)
    print("\nGOOD n", len(G), "with studio", len(Gs), "| OTHER in-zone P89", len(O))
    print(T[T["good_%"] >= 8].to_string(index=False))
    print("\nby ticker", G.groupby("sym").size().to_dict())
    print(G.sort_values("R60", ascending=False)[["sym", "d", "k89", "bte", "R60", "tz", "lsig", "tz_prev", "vx", "tr_phase", "tr_ev3", "combo_sig"]].head(25).to_string(index=False))
    json.dump({"tickers": pick, "good": int(len(G)), "other": int(len(O))}, open(f"{H}/SP50_META.json", "w"))
