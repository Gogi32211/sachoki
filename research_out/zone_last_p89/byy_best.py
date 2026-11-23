"""BYY best variants (user 2026-11-23 "bby-s yvelaze kargi variantebi … romeli signalebi unda emtxveodes am barze?"). DESCRIPTIVE.
Eligible BYY bars 2004-26 (data/nyy_byy_universe.parquet, Book21.ok). Features ON the BYY bar (known at its close):
  studio flags (studio_analytics_hist ≤ 2021 / app DB ≥ 2022; pivot/swing columns dropped = lookahead), TZ / L / prev-TZ codes,
  bar shape (vol ×, CLV, gap, body/ATR, close vs box top), bars since the P89, P89 count in the zone, zone type, close vs EMA200,
  ret60, 🏛 TR phase / events, NYY before.
Outcome M = Book60 market-excess (date-demeaned); residualised by year × price band among BYY; Δ = mean res(F) − mean res(not F).
Reported per window MINE 2004-12 / VERIFY 2013-21 / HOLDOUT 2022-26. 'consistent' = Δ > 0 in MINE AND VERIFY, n ≥ 200 in each."""
import os, sys, time
import multiprocessing as mp
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path[:0] = [f"{ROOT}/backend", f"{RO}/protocol_v2"]
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-11-20", hist="/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"); M = bk.market_excess()
n = bk.n; starts = bk.starts; ends = np.r_[starts[1:], n]; chain = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
E = pd.read_parquet(f"{H}/data/nyy_byy_universe.parquet")
B = E[(E.chip == "BYY") & E.ok & np.isfinite(E.M)].reset_index(drop=True); r = B.row.to_numpy()
log("eligible BYY", len(B))


def trwork(chs):
    from tr_range import compute
    out = {}
    for ch in chs:
        s, e = starts[ch], ends[ch]; res = compute(bk.h[s:e], bk.l[s:e], bk.c[s:e])
        for j in WANT[ch]:
            x = res[j - s] or {}
            out[j] = (x.get("tr_phase") or "-", x.get("tr_dir") or "-", x.get("tr_pos") or "-",
                      " ".join(sorted(set(v.split("→")[0] for v in (x.get("tr_ev") or [])))))
    return out


if __name__ == "__main__":
    global WANT
    WANT = pd.Series(r).groupby(chain[r]).apply(list).to_dict(); chs = sorted(WANT)
    with mp.get_context("fork").Pool(6) as p:
        res = p.map(trwork, [chs[i::24] for i in range(24)])
    TR = {k: v for x in res for k, v in x.items()}
    B[["tr_phase", "tr_dir", "tr_pos", "tr_ev"]] = pd.DataFrame([TR.get(x, ("-",) * 4) for x in r])
    log("TR done")
    # bar features
    o, h, l, c = bk.o, bk.h, bk.l, bk.c; vol = bk.B["volume"].to_numpy(float); av = bk.B["avg_vol_20d"].to_numpy(float); atr = bk.atrp * c
    pc = c[r - 1]
    B["vx"] = vol[r] / av[r]; B["clv"] = (c[r] - l[r]) / np.maximum(h[r] - l[r], 1e-9); B["gap"] = o[r] / pc - 1
    B["body_atr"] = (c[r] - o[r]) / atr[r]; B["k"] = r - B.p89.to_numpy()
    e200 = pd.Series(c).groupby(chain).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    B["above200"] = c[r] > e200[r]
    r60 = np.maximum(r - 60, 0); B["ret60"] = np.where(chain[r60] == chain[r], c[r] / c[r60] - 1, np.nan)
    B["nyy_before"] = B.after_nyy.fillna(False).astype(bool)
    # store fields (tz, lsig, tz_prev, zhi, k89, ztype)
    S = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz", "lsig", "tz_prev", "zhi", "k89", "ztype", "zage"],
                        filters=[("p89", "==", False)] if False else None)
    S["sym"] = S.sym.astype(str); B["sym"] = B.sym.astype(str)
    B = B.merge(S, on=["sym", "d"], how="left"); del S
    # BYY bar: zone of the BYY bar may already be broken — use the P89 bar's zone top from the store
    log("store joined; tz coverage", round(B.tz.notna().mean(), 3))
    B["above_top"] = c[r] > B.zhi.to_numpy()
    # studio flags on the BYY bar
    con = duckdb.connect(); con.execute("SET memory_limit='4GB'")
    con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
    con.execute(f"ATTACH '{ROOT}/data/studio_analytics.duckdb' AS p (READ_ONLY)")
    flags = [x for x, in con.execute("select column_name from information_schema.columns where table_catalog='h' and table_name='bars' and data_type='SMALLINT'").fetchall()
             if not any(k in x for k in ("pivot", "swing"))]
    K = pd.DataFrame({"sym": B.sym, "d": B.d, "ev": np.arange(len(B))}); con.register("K", K)
    sel = ", ".join(f'b."{f}"' for f in flags)
    q = lambda db, cond: f"""SELECT K.ev, {sel} FROM K JOIN {db}.bars b ON b.ticker = K.sym AND b.date = CAST(K.d AS DATE)
                              WHERE {cond} QUALIFY row_number() OVER (PARTITION BY K.ev ORDER BY b.universe) = 1"""
    X = pd.concat([con.execute(q("h", "b.universe='hist' AND b.date <= '2021-12-31'")).df(), con.execute(q("p", "b.universe <> 'index' AND b.date >= '2022-01-01'")).df()]).drop_duplicates("ev").set_index("ev")
    con.close(); cov = np.zeros(len(B), bool); cov[X.index.to_numpy()] = True
    log("studio coverage", round(cov.mean(), 3))
    # residual M within year × band among BYY
    B["yr"] = B.d.str[:4]; B["res"] = B.M - B.groupby(["yr", "band"]).M.transform("mean")
    W = {"MINE": (B.d <= "2012-12-31").to_numpy(), "VERIFY": ((B.d >= "2013-01-01") & (B.d <= "2021-12-31")).to_numpy(), "HOLDOUT": (B.d >= "2022-01-01").to_numpy()}
    F = {}
    def add(name, m, fam, base=None):
        m = np.asarray(m, bool); base = np.ones(len(B), bool) if base is None else base
        if m.sum() >= 300: F[name] = (m, fam, base)
    for lab, lo_, hi_ in (("vol <1×", 0, 1), ("vol 1-1.5×", 1, 1.5), ("vol 1.5-2.5×", 1.5, 2.5), ("vol ≥2.5×", 2.5, 1e9)): add(lab, B.vx.between(lo_, hi_, inclusive="left"), "bar")
    for lab, lo_, hi_ in (("CLV <0.5", 0, .5), ("CLV 0.5-0.8", .5, .8), ("CLV ≥0.8", .8, 1.01)): add(lab, B.clv.between(lo_, hi_, inclusive="left"), "bar")
    add("gap-up ≥1%", B.gap >= .01, "bar"); add("gap-down", B.gap <= -.005, "bar")
    for lab, lo_, hi_ in (("body <0.5 ATR", -9, .5), ("body 0.5-1 ATR", .5, 1), ("body ≥1 ATR", 1, 99)): add(lab, B.body_atr.between(lo_, hi_, inclusive="left"), "bar")
    for k_ in (1, 2, 3): add(f"BYY {k_} bar(s) after P89", B.k == k_, "timing")
    add("close above the box top", B.above_top, "bar")
    add("NYY before (≤5 bars)", B.nyy_before, "seq")
    for k_, lab in ((1, "1st P89 in zone"), (2, "2nd"), (3, "3rd"), (4, "4th+")):
        add(f"P89 #{lab}", (B.k89.clip(upper=4) == k_), "zone")
    for t_ in ("ACC", "REACC", "OTHER"): add(f"zone {t_}", B.ztype == t_, "zone")
    add("close > EMA200", B.above200, "trend"); add("close < EMA200", ~B.above200, "trend")
    for lab, lo_, hi_ in (("ret60 < -20%", -9, -.2), ("ret60 -20..0%", -.2, 0), ("ret60 0..+20%", 0, .2), ("ret60 ≥ +20%", .2, 99)): add(lab, B.ret60.between(lo_, hi_, inclusive="left"), "trend")
    for col, fam in (("tz", "TZ"), ("lsig", "L"), ("tz_prev", "prevTZ")):
        for v_, cnt in B[col].value_counts().items():
            if cnt >= 300: add(f"{col}={v_}", B[col] == v_, fam, B[col].notna().to_numpy())
    for v_ in ("A", "B", "C", "D", "E"): add(f"🏛 phase {v_}", B.tr_phase == v_, "TR")
    for v_ in ("UP", "DOWN", "FLAT"): add(f"🏛 box {v_}", B.tr_dir == v_, "TR")
    for v_ in ("SOS", "BC", "LPS", "SPRING", "UT(B)", "ST(B)", "LPSY", "UT", "AR"): add(f"🏛 {v_} on the bar", B.tr_ev.str.split().apply(lambda s: v_ in s), "TR")
    for f in flags:
        if f in ("sig_p89", "sig_any_p"): continue
        v = np.zeros(len(B), bool); v[X.index.to_numpy()] = X[f].fillna(0).to_numpy() > 0
        add(f, v, "studio", cov)
    log("features", len(F))
    res_ = B.res.to_numpy(); Mx = B.M.to_numpy(); R60 = B.R60.to_numpy(); up = (B.exit_side == 1).to_numpy()
    rows = []
    for name, (m, fam, base) in F.items():
        rec = {"feature": name, "fam": fam, "n": int(m.sum())}
        ok = True
        for w, wm in W.items():
            a = m & wm; b = ~m & wm & base
            rec[f"n {w}"] = int(a.sum())
            rec[f"Δ {w}"] = round(res_[a].mean() - res_[b].mean(), 2) if a.sum() >= 50 else np.nan
        a = m & (W["MINE"] | W["VERIFY"])
        rec["M"] = round(Mx[a].mean(), 2); rec["M median"] = round(np.median(Mx[a]), 2); rec["raw R60"] = round(R60[a].mean(), 2)
        rec["exit UP %"] = round(up[a].mean() * 100, 1)
        rec["consistent"] = bool(rec["n MINE"] >= 200 and rec["n VERIFY"] >= 200 and rec["Δ MINE"] > 0 and rec["Δ VERIFY"] > 0)
        rows.append(rec)
    T = pd.DataFrame(rows)
    T["Δ min(M,V)"] = T[["Δ MINE", "Δ VERIFY"]].min(axis=1)
    base_all = {w: (round(Mx[wm].mean(), 2), round(np.median(Mx[wm]), 2), int(wm.sum())) for w, wm in W.items()}
    print("BYY all (M mean, median, n):", base_all, "| exit UP %", round(up.mean() * 100, 1))
    pd.set_option("display.width", 260); pd.set_option("display.max_rows", 200)
    cols = ["feature", "fam", "n", "Δ MINE", "Δ VERIFY", "Δ HOLDOUT", "M", "M median", "raw R60", "exit UP %", "n MINE", "n VERIFY", "n HOLDOUT"]
    C = T[T.consistent].sort_values("Δ min(M,V)", ascending=False)
    print(f"\n== CONSISTENT boosters (Δ>0 in MINE and VERIFY, n≥200 each): {len(C)} of {len(T)} features")
    print(C[cols].head(45).to_string(index=False))
    V = T[(T["n MINE"] >= 200) & (T["n VERIFY"] >= 200) & (T["Δ MINE"] < 0) & (T["Δ VERIFY"] < 0)].sort_values("Δ min(M,V)")
    V["Δ max"] = V[["Δ MINE", "Δ VERIFY"]].max(axis=1); V = V.sort_values("Δ max")
    print(f"\n== CONSISTENT hurters (Δ<0 in both): {len(V)}"); print(V[cols].head(30).to_string(index=False))
    print("\n== bar / timing / zone / trend / TR (all)"); print(T[T.fam.isin(["bar", "timing", "zone", "trend", "TR", "seq"])][cols].to_string(index=False))
    T.to_csv(f"{H}/BYY_BEST_FEATURES.csv", index=False); B.drop(columns=["res"]).to_parquet(f"{H}/data/byy_events.parquet", index=False)
    log("done")
