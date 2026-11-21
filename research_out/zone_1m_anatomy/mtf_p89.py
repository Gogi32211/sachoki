"""ZONE_MTF_P89 — DESCRIPTIVE (not sealed): 1H and 4H P89 inside daily zones, 2004-01..2012-09 labels only.
User 2026-11-21 after AMD Feb-Apr 2026: 1D P89 ×4 (02-09, 02-24 failed; 04-01, 04-02), 1H P89 ×6 only in the second half
(03-09 spring day, 03-18..03-20 ×4, 03-31), 4H P89 ×1 on 04-02 = same day as 1D #4 → UP 04-08.
P89 (any TF) = open < EMA89(close) < close (backend/combo_engine.py cx89); 1H/4H recomputed from hist_1h / hist_4h.duckdb
(READ_ONLY; parity vs the app's sig_p89 on 2021-26 prod bars 98-100 % of events). Daily P89 on the Book21 close.
Zones = zones.py (data/zones.parquet). Cells = year × $-vol quintile × ATR quintile × position decile. lift = P(UP) − cell P(UP), pp.
No returns read. usage: backend/.venv/bin/python research_out/zone_1m_anatomy/mtf_p89.py"""
import os, sys, json
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
from book2 import Book21  # noqa: E402
rng = np.random.default_rng(20261124)
CODES = ["T1G", "T2G"] + [f"T{i}" for i in range(1, 13)] + ["Z1G", "Z2G"] + [f"Z{i}" for i in range(1, 13)]
LS = ["L12", "L46", "L25", "L3", "L5", "L34", "L2", "L4"]
CL = "[" + ",".join(f"'{x}'" for x in CODES) + "]"; LL = "[" + ",".join(f"'{x}'" for x in LS) + "]"


@njit(cache=False)
def p89(tid, o, c):
    n = len(c); out = np.zeros(n, np.bool_); a = 2.0 / 90.0; e = c[0]
    for i in range(n):
        if i == 0 or tid[i] != tid[i - 1]:
            e = c[i]
        else:
            e = a * c[i] + (1 - a) * e
        out[i] = (o[i] < e) and (c[i] > e) and not (i == 0 or tid[i] != tid[i - 1])
    return out


def load(tf):
    f = f"/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_{tf}.duckdb"; c = duckdb.connect(); c.execute(f"ATTACH '{f}' AS s (READ_ONLY)")
    X = c.execute(f"""select dense_rank() over (order by ticker) tid, ticker, cast(cast(date as date) as varchar) d, open o, close cl,
        coalesce(list_position({CL}, coalesce(nullif(t_sig,''), nullif(z_sig,''))), 0)::TINYINT ci, coalesce(list_position({LL}, l_sig), 0)::TINYINT li
        from s.bars where universe <> 'index' and date < '2013-01-01'
        qualify row_number() over (partition by ticker, date order by universe) = 1 order by ticker, date""").fetchdf()
    X["p"] = p89(X.tid.to_numpy(), X.o.to_numpy(float), X.cl.to_numpy(float))
    print(tf, "bars", len(X), "P89", int(X.p.sum()), flush=True)
    G = X.groupby(["ticker", "d"], sort=False).agg(n=("p", "sum"), bars=("p", "size")).reset_index()
    return X[X.p][["ticker", "d", "ci", "li"]], G


bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; c = bk.c; o = bk.o; D = bk.D; EL = bk.ok; idx = np.arange(n)
sid = np.repeat(np.arange(len(bk.starts)), np.diff(np.r_[bk.starts, n]))
E89 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=89, adjust=False).mean()).to_numpy(); D89 = (o < E89) & (c > E89)
cumD = np.r_[0, np.cumsum(D89)]
TF = {}
for tf in ("1h", "4h"):
    Pb, G = load(tf); rr = bk.rows_of("sym", G.ticker.to_numpy(), G.d.to_numpy()); k_ = rr >= 0
    N = np.zeros(n, np.int16); HAS = np.zeros(n, bool); N[rr[k_]] = G.n.to_numpy()[k_]; HAS[rr[k_]] = True
    TF[tf] = {"N": N, "HAS": HAS, "cum": np.r_[0, np.cumsum(N)], "covcum": np.r_[0, np.cumsum(HAS)], "Pb": Pb}
    print(tf, "Book21 rows with bars", int(HAS.sum()), flush=True)
R = duckdb.connect().execute("""select sym, d, rank() over (partition by d order by close*avg_vol_20d desc) rk
    from read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet')
    where close >= 8 and close*avg_vol_20d >= 3e6 and d < '2013-01-01'""").df()
R["d"] = R.d.astype(str); R = R[R.rk <= 500]; L5 = np.zeros(n, bool); r5 = bk.rows_of("sym", R.sym.to_numpy(), R.d.to_numpy()); L5[r5[r5 >= 0]] = True
yrs = pd.Series(D).str[:4].to_numpy(); dv = c * bk.B["avg_vol_20d"].to_numpy(float); dvq = np.full(n, -1)
for y in np.unique(yrs[EL]):
    g = np.flatnonzero(EL & (yrs == y)); qs = np.quantile(dv[g], [.2, .4, .6, .8]); dvq[g] = np.searchsorted(qs, dv[g], side="right")
aq = np.full(n, -1); aq[EL] = np.asarray(bk.aq(idx[EL]))
Z = pd.read_parquet(f"{H}/data/zones.parquet", columns=["zid", "t0", "tm", "lo", "hi", "lab", "bk", "d_tm"])
Z = Z[(Z.d_tm >= "2004-01-02") & (Z.d_tm <= "2012-09-28") & (Z.lab != 0)].reset_index(drop=True)
Z["end"] = np.where(Z.bk > 0, Z.bk, Z.tm + 60); Z["up"] = (Z.lab == 1) * 100.0
t0 = Z.t0.to_numpy(); tm = Z.tm.to_numpy(); end = Z.end.to_numpy()
# coverage: >= 80 % of zone-lifetime sessions (t0-19..tm) have 1H bars
for tf in TF:
    T_ = TF[tf]
    Z[f"cov_{tf}"] = (T_["covcum"][tm + 1] - T_["covcum"][t0 - 19]) / (tm - t0 + 20)
    Z[f"{tf}_box"] = T_["cum"][t0 + 1] - T_["cum"][t0 - 19]; Z[f"{tf}_W"] = T_["cum"][tm + 1] - T_["cum"][t0 + 1]
    Z[f"{tf}_to_tm"] = Z[f"{tf}_box"] + Z[f"{tf}_W"]; Z[f"{tf}_post"] = T_["cum"][end] - T_["cum"][tm + 1]
Z["d_to_tm"] = cumD[tm + 1] - cumD[t0 - 19]
Z["pd"] = np.clip(np.floor((c[tm] - Z.lo) / (Z.hi - Z.lo) * 10), 0, 9).astype(int)
Z["cell"] = [f"{a}_{b}_{q}_{p}" for a, b, q, p in zip(yrs[tm], dvq[tm], aq[tm], Z.pd)]
Z["l5"] = L5[tm]; Z = Z[(Z.cov_1h >= 0.8) & (Z.cov_4h >= 0.8) & EL[tm]].copy()
out = {"note": "descriptive; zones measured 2004-01..2012-09; labels only", "n_zones": len(Z)}
pd.set_option("display.width", 250)


def lift(df, key, base):
    """P(UP) by key, minus the cell mean P(UP) of `base` (same frame type), with day-cluster CI."""
    cm = base.groupby("cell").up.mean(); rows = []
    for kv, x in df.groupby(key):
        ref = x.cell.map(cm); m = ref.notna(); x = x[m]; r = (x.up - ref[m]).to_numpy()
        if len(x) < 30:
            rows.append({key: kv, "n": len(x)}); continue
        ud, di = np.unique(x.dday, return_inverse=True); s_ = np.bincount(di, r); w_ = np.bincount(di).astype(float)
        bs = [(lambda I: s_[I].sum() / w_[I].sum())(rng.integers(0, len(ud), len(ud))) for _ in range(400)]
        yr = pd.Series(r).groupby(x.dday.str[:4].to_numpy()).mean()
        rows.append({key: kv, "n": len(x), "pUP": round(x.up.mean(), 1), "lift_pp": round(r.mean(), 2),
                     "ci95": f"[{np.percentile(bs, 2.5):.1f}, {np.percentile(bs, 97.5):.1f}]", "years_pos": f"{int((yr > 0).sum())}/{len(yr)}"})
    return pd.DataFrame(rows)


Z["dday"] = D[Z.tm.to_numpy()]
for uni, U in (("liquid500", Z[Z.l5]), ("all", Z)):
    res = {"n": len(U), "mean_counts": U[["1h_box", "1h_W", "1h_post", "4h_box", "4h_W", "4h_post", "d_to_tm"]].mean().round(2).to_dict()}
    U = U.copy()
    U["h1_bin"] = pd.cut(U["1h_to_tm"], [-1, 0, 1, 2, 5, 1e9], labels=["0", "1", "2", "3-5", "6+"]).astype(str)
    U["h4_bin"] = pd.cut(U["4h_to_tm"], [-1, 0, 1, 2, 1e9], labels=["0", "1", "2", "3+"]).astype(str)
    U["d_bin"] = pd.cut(U["d_to_tm"], [-1, 0, 1, 2, 1e9], labels=["0", "1", "2", "3+"]).astype(str)
    U["h1_late"] = np.where(U["1h_to_tm"] == 0, "none", np.where(U["1h_W"] > U["1h_box"], "W>box (late)", "box>=W (early)"))
    for key in ("h1_bin", "h4_bin", "d_bin", "h1_late"):
        T = lift(U, key, U); res[f"zone_at_tm_{key}"] = T.to_dict("records"); print(f"\n=== {uni} zone-level at tm · {key}"); print(T.to_string(index=False))
    # event level: daily P89 days in [tm, end)
    ln = U.end.to_numpy() - U.tm.to_numpy(); zi = np.repeat(np.arange(len(U)), ln)
    j = np.repeat(U.tm.to_numpy(), ln) + (np.arange(ln.sum()) - np.repeat(np.cumsum(ln) - ln, ln))
    ok = (j < n) & EL[np.minimum(j, n - 1)]; j, zi = j[ok], zi[ok]
    Ur = U.iloc[zi]; lo_, hi_ = Ur.lo.to_numpy(), Ur.hi.to_numpy()
    zd = pd.DataFrame({"j": j, "up": Ur.up.to_numpy(), "dday": D[j]})
    zd["pd"] = np.clip(np.floor((c[j] - lo_) / (hi_ - lo_) * 10), 0, 9).astype(int)
    zd["cell"] = [f"{a}_{b}_{q}_{p}" for a, b, q, p in zip(yrs[j], dvq[j], aq[j], zd.pd)]
    zd["k"] = cumD[j + 1] - cumD[Ur.t0.to_numpy() - 19]; zd["d89"] = D89[j]
    zd["h4_same"] = TF["4h"]["N"][j] > 0; zd["h1_same"] = TF["1h"]["N"][j] > 0
    zd["h1_prev10"] = TF["1h"]["cum"][j + 1] - TF["1h"]["cum"][np.maximum(j - 9, 0)]
    ev = zd[zd.d89].copy(); ev["kk"] = np.where(ev.k >= 3, "3+", ev.k.astype(str))
    ev["combo"] = ev.kk + np.where(ev.h4_same, " +4H", " no4H")
    ev["combo1h"] = ev.kk + np.where(ev.h1_same, " +1H", " no1H")
    for key in ("combo", "combo1h"):
        T = lift(ev, key, zd); res[f"event_{key}"] = T.to_dict("records"); print(f"\n=== {uni} 1D-P89 events · {key}"); print(T.to_string(index=False))
    # non-daily 4H-P89 days inside zone (4H crosses without a daily cross)
    zd["only4h"] = np.where(zd.d89, "1D P89", np.where(zd.h4_same, "4H only", "no P89"))
    T = lift(zd, "only4h", zd); res["day_type"] = T.to_dict("records"); print(f"\n=== {uni} zone days by type"); print(T.to_string(index=False))
    out[uni] = res
# composition of 1H/4H P89 candles inside zones vs all 1H/4H P89 (no outcomes)
for tf in TF:
    Pb = TF[tf]["Pb"].copy(); rr = bk.rows_of("sym", Pb.ticker.to_numpy(), Pb.d.to_numpy()); Pb["j"] = rr; Pb = Pb[Pb.j >= 0]
    inz = np.zeros(n, bool)
    for a, b in zip(Z.t0.to_numpy() - 19, Z.end.to_numpy()):
        inz[a:b] = True
    Pb["inz"] = inz[Pb.j]; comp = {}
    for col, names in (("ci", ["—"] + CODES), ("li", ["—"] + LS)):
        b_ = Pb[col].map(lambda x: names[x]).value_counts(normalize=True); z_ = Pb[Pb.inz][col].map(lambda x: names[x]).value_counts(normalize=True)
        T = pd.DataFrame({"all%": (b_ * 100).round(1), "zone%": (z_ * 100).round(1), "lift": (z_ / b_).round(2)}).query("`all%` >= 1").sort_values("all%", ascending=False)
        comp[col] = T.reset_index().to_dict("records"); print(f"\n=== {tf} P89 candle {col}: zone vs all"); print(T.to_string())
    out[f"composition_{tf}"] = comp
json.dump(out, open(f"{H}/MTF_P89.json", "w"), indent=1, default=str)
