"""SPRING_ZONE — DESCRIPTIVE (not sealed). User 2026-11-21 after AMD / CAR / MXL 2026: inside a range zone, does a SPRING
(undercut of support and reclaim, 1m: weak first hour, close above VWAP) / a QUIET TOP / the SPY regime tell what comes next?
Zone v2 (causal, no 10-day hold → also fast-breaking zones like CAR): per series, when no zone is active and the 20-bar box
[min low, max high](t-19..t) has height <= 3.5 × ATR%_t × c_t, a zone starts at t0 = t with that fixed box; it stays ACTIVE until
the first close beyond the box ± 0.5 × ATR_t (break, UP/DOWN) or 120 sessions (lab 0). Next zone can start after the break.
Day features at t (all known at t's close):
  SPRING   = in t-9..t a reclaim day r: some day u in r-3..r undercut its prior-20 low L (low_u < min low(u-20..u-1)) and close_r > L
  SPRING1M = that undercut day u had first-hour return < 0 AND close > session VWAP (1m stores A/B)
  QUIETTOP = the last 3 closes all in the box's top 25 % with volume / avg_vol_20d < 0.8 each
  SPY      = 'below' SPY close < EMA89 · 'reclaim' SPY crossed above EMA89 within the last 5 sessions · 'above'
Outcomes READ for 2004-01..2012-12 (in_window) only: Mc = Book60 market-excess minus its cell mean, cell = year × $-vol q ×
ATR q × position decile in the box; UP = zone breaks UP (lab 1) — P(UP) lift vs cell. Universe liquid-500 point-in-time.
Parity (no outcomes): AMD / CAR / MXL 2026. usage: backend/.venv/bin/python research_out/zone_1m_anatomy/spring_zone.py"""
import os, sys, json
import numpy as np, pandas as pd, duckdb
from numba import njit
from multiprocessing import Pool
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
ROOT = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"
rng = np.random.default_rng(20261124)


@njit(cache=False)
def zones_v2(h, l, c, atrp, starts, ends):
    n = len(c); zid = np.full(n, -1); lo_a = np.full(n, np.nan); hi_a = np.full(n, np.nan)
    Z0 = []; ZB = []; ZL = []; ZLO = []; ZHI = []
    k = 0
    for si in range(len(starts)):
        s, e = starts[si], ends[si]; t = s + 19
        while t < e:
            if not (atrp[t] == atrp[t]):
                t += 1; continue
            lo = l[t - 19:t + 1].min(); hi = h[t - 19:t + 1].max()
            if (hi - lo) / c[t] > 3.5 * atrp[t]:
                t += 1; continue
            lab = 0; bk = -1; j = t
            while j < e and j < t + 120:
                zid[j] = k; lo_a[j] = lo; hi_a[j] = hi
                mg = 0.5 * atrp[j] * c[j]
                if j > t and c[j] > hi + mg:
                    lab = 1; bk = j; zid[j] = -1; break
                if j > t and c[j] < lo - mg:
                    lab = -1; bk = j; zid[j] = -1; break
                j += 1
            Z0.append(t); ZB.append(bk); ZL.append(lab); ZLO.append(lo); ZHI.append(hi); k += 1
            t = bk + 1 if bk > 0 else j
    return zid, lo_a, hi_a, Z0, ZB, ZL, ZLO, ZHI


def m1_sig(args):
    sym, days = args; out = []
    try:
        yrs = sorted({int(d[:4]) for d in days}); parts = []
        for y in yrs:
            f = f"{ROOT}/{'A' if y <= 2021 else 'B'}/{sym}/{y}.parquet"
            if os.path.exists(f):
                parts.append(pd.read_parquet(f, columns=["t", "o", "c", "v", "vw"]))
        if not parts:
            return out
        df = pd.concat(parts); ts = pd.to_datetime(df.t, unit="ms", utc=True).dt.tz_convert("America/New_York")
        s = (ts.dt.hour * 60 + ts.dt.minute).to_numpy() - 570; k = (s >= 0) & (s < 390)
        df = df[k]; s = s[k]; df["s"] = s; df["d"] = ts[k].dt.strftime("%Y-%m-%d").to_numpy()
        for d in days:
            g = df[df.d == d].sort_values("s")
            if len(g) < 100:
                continue
            vw = (g.vw.fillna(g.c) * g.v).sum() / g.v.sum(); fh = g[g.s < 60]
            out.append((sym, d, float(fh.c.iloc[-1] / g.o.iloc[0] - 1) * 100 if len(fh) else np.nan, float(g.c.iloc[-1] / vw - 1) * 100))
    except Exception as e:  # noqa: BLE001
        print("ERR", sym, repr(e)[:120], flush=True)
    return out


def main():
    from book2 import Book21
    bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; c = bk.c; o = bk.o; h = bk.h; l = bk.l; D = bk.D; idx = np.arange(n)
    M = bk.market_excess(); EL = bk.ok & np.isfinite(M); sym = bk.B["sym"].to_numpy(); vol = bk.B["volume"].to_numpy(float); av = bk.B["avg_vol_20d"].to_numpy(float)
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); first = np.zeros(n, bool); first[starts] = True
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, bk.atrp, starts, ends)
    ZL = np.array(ZL); print("zones v2", len(Z0), "UP", int((ZL == 1).sum()), "DOWN", int((ZL == -1).sum()), "none", int((ZL == 0).sum()), flush=True)
    sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); pos_in_series = idx - starts[sid]
    # prior-20 low, undercut, reclaim
    p20 = pd.Series(l).groupby(sid).transform(lambda x: x.shift(1).rolling(20, min_periods=20).min()).to_numpy()
    und = (l < p20) & (pos_in_series >= 21)
    rec_day = np.full(n, -1); ref = np.full(n, np.nan)
    for u in np.flatnonzero(und):
        for r in range(u, min(u + 4, ends[sid[u]])):
            if c[r] > p20[u]:
                if rec_day[r] < 0:
                    rec_day[r] = u; ref[r] = p20[u]
                break
    REC = rec_day >= 0
    # SPY regime
    con = duckdb.connect(); con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
    con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
    S = con.execute("""select d, close from (select cast(date as varchar)[:10] d, close from h.bars where ticker='SPY' and date <= '2021-12-31'
        qualify row_number() over (partition by date order by universe)=1 union all select cast(date as varchar)[:10] d, close from p.bars where ticker='SPY'
        and date >= '2022-01-01' qualify row_number() over (partition by date order by universe)=1) order by d""").fetchdf()
    S["e"] = S.close.ewm(span=89, adjust=False).mean(); S["below"] = S.close < S.e
    S["cross"] = (~S.below) & S.below.shift(1).fillna(False); S["rec5"] = S.cross.rolling(5, min_periods=1).max().astype(bool)
    S["state"] = np.where(S.below, "below", np.where(S.rec5, "reclaim", "above")); spy = dict(zip(S.d, S.state))
    SPY = np.array([spy.get(d, "na") for d in D])
    # liquid-500
    R = duckdb.connect().execute("""select sym, d, rank() over (partition by d order by close*avg_vol_20d desc) rk
        from read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet') where close >= 8 and close*avg_vol_20d >= 3e6""").df()
    R["d"] = R.d.astype(str); R = R[R.rk <= 500]; L5 = np.zeros(n, bool); r5 = bk.rows_of("sym", R.sym.to_numpy(), R.d.to_numpy()); L5[r5[r5 >= 0]] = True
    W = bk.in_window(idx, "2004-01-02", "2012-12-31")
    PAR = np.isin(sym, ["AMD", "CAR", "MXL"]) & (D >= "2025-11-01") & (D <= "2026-04-30")
    # 1m signature for undercut days that lead to a reclaim inside an active zone (study rows + parity)
    need = np.flatnonzero(REC & (zid >= 0) & ((L5 & W) | PAR)); u_days = rec_day[need]
    tasks = {}
    for u in np.unique(u_days):
        tasks.setdefault(sym[u], []).append(D[u])
    print("1m tasks", len(tasks), "symbols,", len(np.unique(u_days)), "undercut days", flush=True)
    sig = {}
    with Pool(6) as pool:
        for res in pool.imap_unordered(m1_sig, list(tasks.items()), chunksize=4):
            for s_, d_, fh, vp in res:
                sig[(s_, d_)] = (fh, vp)
    FH = np.full(n, np.nan); VP = np.full(n, np.nan)
    for u in np.unique(u_days):
        x = sig.get((sym[u], D[u]))
        if x:
            FH[u], VP[u] = x
    REC1M = REC & np.isfinite(VP[np.maximum(rec_day, 0)]) & (FH[np.maximum(rec_day, 0)] < 0) & (VP[np.maximum(rec_day, 0)] > 0)
    # rolling "spring within last 10 sessions" (same series)
    def recent(mask, k=10):
        cs = np.r_[0, np.cumsum(mask)]; lo_i = np.maximum(idx - (k - 1), starts[sid]); return (cs[idx + 1] - cs[lo_i]) > 0
    SPR = recent(REC); SPR1 = recent(REC1M)
    pos = (c - LO) / (HI - LO); rv = vol / av
    qt = (pos >= 0.75) & (rv < 0.8); cq = np.r_[0, np.cumsum(qt)]; QT = (idx - starts[sid] >= 2) & ((cq[idx + 1] - cq[np.maximum(idx - 2, 0)]) == 3)
    # parity
    par = pd.DataFrame({"sym": sym[PAR], "d": D[PAR], "zone": zid[PAR], "lo": LO[PAR].round(2), "hi": HI[PAR].round(2), "undercut": und[PAR], "reclaim": REC[PAR],
                        "rec1m": REC1M[PAR], "spring10": SPR[PAR], "spring1m10": SPR1[PAR], "quiet_top": QT[PAR], "spy": SPY[PAR]})
    par = par[(par.zone >= 0) & (par.undercut | par.reclaim | par.quiet_top | (par.d.str[5:] >= "03-15"))]
    print("\nPARITY (2026, no outcomes)"); print(par[par.reclaim | par.quiet_top | par.undercut].to_string(index=False), flush=True)
    for s_ in ("AMD", "CAR", "MXL"):
        zz = [(D[Z0[i]], D[ZB[i]] if ZB[i] > 0 else None, ZL[i], round(ZLO[i], 2), round(ZHI[i], 2)) for i in range(len(Z0)) if sym[Z0[i]] == s_ and "2025-11" <= D[Z0[i]] <= "2026-04-30"]
        print(s_, "zones v2:", zz)
    # analysis rows
    U = EL & L5 & W & (zid >= 0) & (SPY != "na"); j = np.flatnonzero(U)
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for y in np.unique(yrs[EL]):
        g = np.flatnonzero(EL & (yrs == y)); qs = np.quantile(dv[g], [.2, .4, .6, .8]); dvq[g] = np.searchsorted(qs, dv[g], side="right")
    labz = ZL[zid[j]]
    df = pd.DataFrame({"j": j, "d": D[j], "yr": yrs[j], "M": M[j], "raw60": bk.R2[j], "up": np.where(labz == 0, np.nan, (labz == 1) * 100.0),
                       "pd": np.clip(np.floor(pos[j] * 10), 0, 9).astype(int), "SPRING": SPR[j], "SPRING1M": SPR1[j], "QUIETTOP": QT[j], "SPY": SPY[j]})
    df["cell"] = df.yr + "_" + pd.Series(dvq[j]).astype(str).to_numpy() + "_" + pd.Series(np.asarray(bk.aq(j))).astype(str).to_numpy() + "_" + df.pd.astype(str)
    df["Mc"] = df.M - df.groupby("cell").M.transform("mean"); df["upc"] = df.up - df.groupby("cell").up.transform("mean")
    print("\nanalysis rows (zone days, liquid-500, 2004-12):", len(df), "· SPY", df.SPY.value_counts().to_dict(), flush=True)

    def stat(x, name):
        r = {"group": name, "n": len(x), "days": x.d.nunique(), "tickers": int(len(np.unique(bk.tk[x.j])))}
        for k_ in ("Mc", "upc"):
            v = x[k_].dropna()
            if len(v) < 30:
                continue
            ud, di = np.unique(x.loc[v.index, "d"], return_inverse=True); s_ = np.bincount(di, v.to_numpy()); w_ = np.bincount(di).astype(float)
            bs = [(lambda I: s_[I].sum() / w_[I].sum())(rng.integers(0, len(ud), len(ud))) for _ in range(400)]
            yr = v.groupby(x.loc[v.index, "yr"]).mean()
            r[k_] = round(v.mean(), 3); r[k_ + "_ci"] = f"[{np.percentile(bs, 2.5):.2f}, {np.percentile(bs, 97.5):.2f}]"; r[k_ + "_yrs+"] = f"{int((yr > 0).sum())}/{len(yr)}"
        r["raw60_mean"] = round(x.raw60.mean(), 2); r["raw60_med"] = round(x.raw60.median(), 2)
        return r

    rows = [stat(df, "all zone days")]
    for f in ("SPRING", "SPRING1M", "QUIETTOP"):
        rows += [stat(df[df[f]], f), stat(df[~df[f]], f"no {f}")]
    for st in ("below", "reclaim", "above"):
        x = df[df.SPY == st]; rows += [stat(x, f"SPY {st}")]
        for f in ("SPRING", "SPRING1M", "QUIETTOP"):
            rows += [stat(x[x[f]], f"SPY {st} · {f}")]
    rows += [stat(df[df.SPRING1M & df.QUIETTOP], "SPRING1M & QUIETTOP"), stat(df[df.SPRING & df.QUIETTOP], "SPRING & QUIETTOP")]
    T = pd.DataFrame(rows); pd.set_option("display.width", 260); pd.set_option("display.max_columns", 30)
    print(T.to_string(index=False))
    # event-level: reclaim days themselves (one per spring)
    ev = df[REC[df.j]]; ev1 = df[REC1M[df.j]]
    E = pd.DataFrame([stat(ev, "reclaim day (spring event)"), stat(ev1, "reclaim day with 1m signature"), stat(ev[~REC1M[ev.j]], "reclaim day without 1m signature")])
    print("\nEVENTS"); print(E.to_string(index=False))
    json.dump({"note": "descriptive; liquid-500; zone v2; outcomes 2004-01..2012-12", "table": T.to_dict("records"), "events": E.to_dict("records"),
               "parity": par.to_dict("records")}, open(f"{H}/SPRING_ZONE.json", "w"), indent=1, default=str)


if __name__ == "__main__":
    main()
