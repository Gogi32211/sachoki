"""ZONE_LAST_P89 · SP50 · NEXT 3 BARS (user 2026-11-23: what happens in the 3 bars after the good P89, and how it differs).
Same 50 tickers / GOOD definition as sp50.py. For each in-zone P89 (bar t) and bars t+1..t+3: path vs the P89 bar (close, high, low),
gaps, volume ×, CLV, EMA89 hold, TZ / L codes, Superchart flags, 🏛 TR events, a new in-zone P89.
Groups: GOOD · OTHER (all other in-zone P89 of the 50 names) · BAD_LAST (last P89 before a DOWN exit ≤ 10 bars).
Mechanical caution: GOOD exits UP ≤ 10 bars by construction, and has no further in-zone P89 → 'GOOD exit > 3 bars' subgroup = the
3 bars contain NO zone breakout; that subgroup is the honest comparison."""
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
pick = json.load(open(f"{H}/SP50_META.json"))["tickers"]
bk = Book21(first=LO, last=HI, hist=LAKE); n = bk.n; D = bk.D; SYM = bk.B["sym"].to_numpy()
starts = bk.starts; ends = np.r_[starts[1:], n]; chain = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
o, h, l, c = bk.o, bk.h, bk.l, bk.c
vol = bk.B["volume"].to_numpy(float); av = bk.B["avg_vol_20d"].to_numpy(float); atr = bk.atrp * c


def trwork(chs):
    from tr_range import compute
    out = {}
    for ch in chs:
        s, e = starts[ch], ends[ch]; r = compute(h[s:e], l[s:e], c[s:e])
        for j in WANT[ch]:
            evs = set()
            for k in (1, 2, 3):
                if j + k < e:
                    evs |= set(v.split("→")[0] for v in ((r[j + k - s] or {}).get("tr_ev") or []))
            out[j] = " ".join(sorted(evs))
    return out


if __name__ == "__main__":
    S = pd.read_parquet(f"{ST}/daily.parquet", filters=[("sym", "in", pick)])
    S["sym"] = S.sym.astype(str)
    S["j"] = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy())
    Z = pd.read_parquet(f"{ST}/zones.parquet", columns=["zone", "zb_d", "zl"])
    A = S[S.zone >= 0].merge(Z, on="zone"); A = A[A.zb_d.notna() & (A.zl != 0) & (A.d < A.zb_d)]
    P = A[A.p89 & (A.j >= 0)].copy()
    P["jb"] = bk.rows_of("sym", P.sym.to_numpy(), P.zb_d.to_numpy()); P = P[P.jb > P.j].reset_index(drop=True)
    P["is_last"] = P.d == P.groupby("zone").d.transform("max"); P["bte"] = P.jb - P.j; j = P.j.to_numpy()
    P["R60"] = bk.R2[j]
    P["grp"] = np.where(P.is_last & (P.zl == 1) & (P.bte <= 10) & (P.R60 >= 10), "GOOD",
               np.where(P.is_last & (P.zl == -1) & (P.bte <= 10), "BAD_LAST", "OTHER"))
    P = P[(j + 3 < bk.ends_of[j])].reset_index(drop=True); j = P.j.to_numpy()
    P.loc[(P.grp == "GOOD") & (P.bte > 3), "sub"] = "GOOD exit>3"; P.loc[(P.grp == "GOOD") & (P.bte <= 3), "sub"] = "GOOD exit≤3"
    # per-bar measures
    e89 = S.set_index("j").ema89.reindex(np.arange(n)).to_numpy() if False else None
    ema = np.full(n, np.nan); tmp = S[S.j >= 0]; ema[tmp.j.to_numpy()] = tmp.ema89.to_numpy()
    tzs = np.full(n, None, object); ls = np.full(n, None, object); tzs[tmp.j.to_numpy()] = tmp.tz.to_numpy(); ls[tmp.j.to_numpy()] = tmp.lsig.to_numpy()
    p89 = np.zeros(n, bool); p89[tmp.j.to_numpy()] = tmp.p89.to_numpy()
    zhi = P.zhi.to_numpy(); zlo = P.zlo.to_numpy()
    for k in (1, 2, 3):
        q = j + k
        P[f"r{k}"] = (c[q] / c[j] - 1) * 100                                     # close vs P89 close, %
        P[f"ra{k}"] = (c[q] - c[j]) / atr[j]                                      # in ATR
        P[f"gap{k}"] = (o[q] / c[q - 1] - 1) * 100
        P[f"green{k}"] = c[q] > o[q]
        P[f"vx{k}"] = vol[q] / av[q]
        P[f"clv{k}"] = (c[q] - l[q]) / np.maximum(h[q] - l[q], 1e-9)
        P[f"hold89_{k}"] = c[q] > ema[q]
        P[f"under_low{k}"] = l[q] < l[j]                                            # undercut of the P89 bar low
        P[f"above_high{k}"] = c[q] > h[j]                                           # close above the P89 bar high
        P[f"tz{k}"] = tzs[q]; P[f"l{k}"] = ls[q]; P[f"p89_{k}"] = p89[q]
        P[f"pos{k}"] = (c[q] - zlo) / (zhi - zlo)
    P["min3"] = (np.minimum.reduce([l[j + k] for k in (1, 2, 3)]) / c[j] - 1) * 100
    P["max3"] = (np.maximum.reduce([h[j + k] for k in (1, 2, 3)]) / c[j] - 1) * 100
    P["vx0"] = vol[j] / av[j]
    global WANT
    WANT = pd.Series(j).groupby(chain[j]).apply(list).to_dict(); chs = sorted(WANT)
    with mp.get_context("fork").Pool(6) as pool:
        res = pool.map(trwork, [chs[i::12] for i in range(12)])
    TR = {k_: v for r in res for k_, v in r.items()}; P["tr_next3"] = [TR.get(x, "") for x in j]
    # studio flags on t+1..t+3 (any)
    con = duckdb.connect(); con.execute("SET memory_limit='4GB'")
    con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
    con.execute(f"ATTACH '{ROOT}/data/studio_analytics.duckdb' AS p (READ_ONLY)")
    flags = [x for x, in con.execute("select column_name from information_schema.columns where table_catalog='h' and table_name='bars' and data_type='SMALLINT'").fetchall()
             if not any(k_ in x for k_ in ("pivot", "swing"))]
    K = pd.concat([pd.DataFrame({"sym": P.sym, "d": D[j + k], "ev": np.arange(len(P)), "k": k}) for k in (1, 2, 3)]); con.register("K", K)
    sel = ", ".join(f'b."{f}"' for f in flags)
    q = lambda db, cond: f"""SELECT K.ev, K.k, {sel} FROM K JOIN {db}.bars b ON b.ticker = K.sym AND b.date = CAST(K.d AS DATE)
                              WHERE {cond} QUALIFY row_number() OVER (PARTITION BY K.ev, K.k ORDER BY b.universe) = 1"""
    X = pd.concat([con.execute(q("h", "b.universe='hist' AND b.date <= '2021-12-31'")).df(), con.execute(q("p", "b.universe <> 'index' AND b.date >= '2022-01-01'")).df()])
    con.close()
    X = X.drop_duplicates(["ev", "k"]); cov = X.groupby("ev").size() == 3
    FX = X.groupby("ev")[flags].max().reindex(range(len(P))).fillna(0)
    P["has3"] = cov.reindex(range(len(P))).fillna(False).to_numpy()
    log("events", P.grp.value_counts().to_dict(), "GOOD exit>3", int((P["sub"] == "GOOD exit>3").sum()))
    groups = {"GOOD all": P.grp == "GOOD", "GOOD exit>3": P["sub"] == "GOOD exit>3", "GOOD exit≤3": P["sub"] == "GOOD exit≤3",
              "OTHER": P.grp == "OTHER", "BAD_LAST": P.grp == "BAD_LAST"}
    pd.set_option("display.width", 230); pd.set_option("display.max_rows", 300)
    # 1. path table
    rows = []
    for g, m in groups.items():
        x = P[m]; r = {"group": g, "n": int(m.sum())}
        for k in (1, 2, 3):
            r[f"close{k} %med"] = round(x[f"r{k}"].median(), 2)
        r.update({"green1-3 (of 3)": round(sum(x[f"green{k}"].mean() for k in (1, 2, 3)), 2),
                  "low<P89low %": round((x.under_low1 | x.under_low2 | x.under_low3).mean() * 100, 1),
                  "close>P89high by t+3 %": round((x.above_high1 | x.above_high2 | x.above_high3).mean() * 100, 1),
                  "all 3 above EMA89 %": round((x.hold89_1 & x.hold89_2 & x.hold89_3).mean() * 100, 1),
                  "lost EMA89 any %": round((~x.hold89_1 | ~x.hold89_2 | ~x.hold89_3).mean() * 100, 1),
                  "min3 %med": round(x.min3.median(), 2), "max3 %med": round(x.max3.median(), 2),
                  "vol P89×": round(x.vx0.median(), 2), "vol t+1×": round(x.vx1.median(), 2), "vol t+2×": round(x.vx2.median(), 2), "vol t+3×": round(x.vx3.median(), 2),
                  "gap-up t+1 >0.5% %": round((x.gap1 > 0.5).mean() * 100, 1), "gap-dn t+1 <-0.5% %": round((x.gap1 < -0.5).mean() * 100, 1),
                  "box pos t+3 med": round(x.pos3.median(), 2), "pos P89 med": round(x.zpos.median(), 2),
                  "new P89 in 3 %": round((x.p89_1 | x.p89_2 | x.p89_3).mean() * 100, 1)})
        rows.append(r)
    T1 = pd.DataFrame(rows).set_index("group").T; print("\n== PATH after the P89 bar (medians / shares)"); print(T1.to_string())
    # 2. day-by-day close-change distribution (ATR units)
    print("\n== close change vs P89 close in ATR (median [25%, 75%])")
    for g, m in groups.items():
        x = P[m]; print(f"{g:12s}", "  ".join(f"t+{k}: {x[f'ra{k}'].median():+.2f} [{x[f'ra{k}'].quantile(.25):+.2f}, {x[f'ra{k}'].quantile(.75):+.2f}]" for k in (1, 2, 3)))
    # 3. TZ / L codes on t+1..t+3
    def codes(col_prefix, g1, g2):
        a = pd.concat([P.loc[g1, f"{col_prefix}{k}"] for k in (1, 2, 3)]).value_counts(normalize=True) * 100
        b = pd.concat([P.loc[g2, f"{col_prefix}{k}"] for k in (1, 2, 3)]).value_counts(normalize=True) * 100
        t = pd.DataFrame({"GOOD exit>3 %": a, "OTHER %": b}).fillna(0).round(1); t["ratio"] = (t.iloc[:, 0] / t.iloc[:, 1].clip(0.1)).round(2)
        return t[(t.iloc[:, 0] >= 2) | (t.iloc[:, 1] >= 3)].sort_values("ratio", ascending=False)
    print("\n== TZ codes on t+1..t+3 (share of bars)"); print(codes("tz", groups["GOOD exit>3"], groups["OTHER"]).to_string())
    print("\n== L codes on t+1..t+3"); print(codes("l", groups["GOOD exit>3"], groups["OTHER"]).to_string())
    # 4. Superchart flags and TR events, any in t+1..t+3
    rows = []
    gA = groups["GOOD exit>3"].to_numpy() & P.has3.to_numpy(); gB = groups["OTHER"].to_numpy() & P.has3.to_numpy(); gC = groups["BAD_LAST"].to_numpy() & P.has3.to_numpy()
    for f in flags:
        a = (FX[f].to_numpy()[gA] > 0).mean() * 100; b = (FX[f].to_numpy()[gB] > 0).mean() * 100; cc = (FX[f].to_numpy()[gC] > 0).mean() * 100
        if a >= 8 or b >= 8:
            rows.append(("Superchart", f, round(a, 1), round(b, 1), round(cc, 1), round(a / max(b, 0.1), 2)))
    for ev in ("SOS", "BC", "SPRING", "LPS", "LPSY", "ST(B)", "UT(B)", "UT", "AR", "SC", "SOW"):
        hit = P.tr_next3.str.split().apply(lambda s: ev in s).to_numpy()
        rows.append(("🏛 TR", ev, round(hit[groups["GOOD exit>3"].to_numpy()].mean() * 100, 1), round(hit[groups["OTHER"].to_numpy()].mean() * 100, 1),
                     round(hit[groups["BAD_LAST"].to_numpy()].mean() * 100, 1), round(hit[groups["GOOD exit>3"].to_numpy()].mean() / max(hit[groups["OTHER"].to_numpy()].mean(), 1e-3), 2)))
    T4 = pd.DataFrame(rows, columns=["family", "signal t+1..t+3", "GOOD exit>3 %", "OTHER %", "BAD_LAST %", "ratio G/O"]).drop_duplicates(["GOOD exit>3 %", "OTHER %", "BAD_LAST %"])
    print("\n== signals in t+1..t+3: most over-represented in GOOD (exit>3)"); print(T4[T4["GOOD exit>3 %"] >= 8].sort_values("ratio G/O", ascending=False).head(30).to_string(index=False))
    print("\n== most UNDER-represented in GOOD"); print(T4[T4["OTHER %"] >= 8].sort_values("ratio G/O").head(20).to_string(index=False))
    print("\n== 🏛 TR in t+1..t+3"); print(T4[T4.family == "🏛 TR"].to_string(index=False))
    T1.to_csv(f"{H}/NEXT3_PATH.csv"); T4.to_csv(f"{H}/NEXT3_SIGNALS.csv", index=False)
    keep = ["sym", "d", "grp", "sub", "k89", "bte", "R60"] + [f"{a}{k}" for k in (1, 2, 3) for a in ("r", "gap", "vx", "tz", "l")] + ["min3", "max3", "tr_next3"]
    P[keep].to_csv(f"{H}/NEXT3_EVENTS.csv", index=False)
    log("done")
