"""ZONE_PCROSS_STORE — persistent daily feature store (NO outcomes), user 2026-11-22 "ki aage da bazashi sheinaxe sul gamogvadgeba".
Frame = Analytics-lake daily bars (stitched 2003-26 + app sessions; row order (ticker chain, d)). Writes, on the research SSD:
  daily.parquet   one row per lake bar (2004-01-02 → newest), all columns CAUSAL (known at the close of d):
    tk sym d · ema34 ema89 (span N, adjust False, per chain) · p34 = open < EMA34 < close · p89 = open < EMA89 < close (= app _cross34 / _cross89)
    tz (t_sig, else z_sig) · lsig · tz_prev · gap (tz code contains 'G')   ← studio_analytics_hist.duckdb ≤ 2021 / data/studio_analytics.duckdb ≥ 2022
    p50 = app sig_p50 (preup50: open < EMA50 < close AND NOT the same cross of EMA9 / EMA20) · cx50 = open < EMA50 < close (raw) · ema50 · p50_age k50 (added 2026-11-23)
    p34_age p89_age (bars since the last cross, 0 = today, cap 250, −1 never)
    zone (zones_v2 index active at d, −1 none; zid is set from Z0 on = causal) · z0_d · zlo zhi · zpos = (close − lo)/(hi − lo) · zage = bars since Z0
    k34 k89 (crosses counted from Z0−19 through d inside that zone) · ztype (ACC / REACC / OTHER / NA at Z0, zone_accum_v1 rule) · zdvs (down-candle volume share Z0−19..Z0)
  zones.parquet   one row per zone: zone tk z0_d zlo zhi ztype zdvs ctx (UP/DOWN/NEUTRAL/NA at Z0)  + LABELS (future, never a feature): zb_d zl (+1 up / −1 down / 0 timeout)
  CONTRACT.json   row counts, duplicate check, TZL coverage by year, AMD spot check.
usage: nice -n 15 backend/.venv/bin/python research_out/zone_pcross_store/build.py"""
import json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from spring_zone import zones_v2  # noqa: E402
LAKE_BARS = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
OUT = os.environ.get("ZONE_PCROSS_OUT", "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross")
import resource
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**30:4.1f}G]", *a, flush=True)


def age_since(flag, starts, n, cap=250):
    """bars since the last True (0 = this bar), −1 if never in the series; capped."""
    last = np.full(n, -1, np.int64); idx = np.arange(n); pos = np.where(flag, idx, -1)
    s = pd.Series(pos).replace(-1, np.nan); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    lp = s.groupby(sid).ffill().to_numpy()
    a = np.where(np.isfinite(lp), idx - np.nan_to_num(lp, nan=0).astype(np.int64), -1)
    return np.where(a > cap, cap, a).astype(np.int16)


def main():
    os.makedirs(OUT, exist_ok=True)
    # light frame loader (2026-11-22, for the nightly): same rows / order / atrp as HBook (hist_1d_v1/hbook.py lines 39-45) without the
    # Book60 simulation; strings dictionary-encoded and the studio join done inside DuckDB (memory cap) → see README for the peak RSS.
    import pyarrow.parquet as pq
    T = pq.read_table(LAKE_BARS, columns=["ticker", "sym", "d", "open", "high", "low", "close", "volume", "atr_14"], read_dictionary=["ticker", "sym", "d"])
    n = T.num_rows; idx = np.arange(n)
    tkc = T.column("ticker").combine_chunks(); dc = T.column("d").combine_chunks(); syc = T.column("sym").combine_chunks()
    tcode = tkc.indices.to_numpy(); tdict = np.asarray(tkc.dictionary.to_pylist(), object)
    dcode = dc.indices.to_numpy(); ddict = np.asarray([str(x)[:10] for x in dc.dictionary.to_pylist()], object)
    tk = pd.Categorical.from_codes(tcode, categories=tdict) if len(set(tdict)) == len(tdict) else pd.Categorical(tdict[tcode])
    D = ddict[dcode]                                                 # object array of shared str refs (cheap)
    sym = pd.Categorical.from_codes(syc.indices.to_numpy(), categories=np.asarray(syc.dictionary.to_pylist(), object))
    # rows must already be sorted by (ticker, d) — analytics n01_bars writes them that way; fail closed otherwise
    tks = tdict[tcode]; assert (tks[1:] >= tks[:-1]).all() and ((tks[1:] != tks[:-1]) | (D[1:] > D[:-1])).all(), "lake bars not sorted by (ticker, d)"
    o = T.column("open").to_numpy().astype(float); h = T.column("high").to_numpy().astype(float); l = T.column("low").to_numpy().astype(float)
    c = T.column("close").to_numpy().astype(float); v = np.nan_to_num(T.column("volume").to_numpy().astype(float)); atr = T.column("atr_14").to_numpy().astype(float) / c
    del T, tks
    starts = np.r_[0, np.flatnonzero(tcode[1:] != tcode[:-1]) + 1].astype(np.int64)
    ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos = idx - starts[sid]; log("frame", n, D.min(), D.max())
    log("loaded"); ema = {s: pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=s, adjust=False).mean()).to_numpy() for s in (9, 20, 34, 50, 89, 200)}
    p34 = (o < ema[34]) & (c > ema[34]); p89 = (o < ema[89]) & (c > ema[89])
    cx = {s: (o < ema[s]) & (c > ema[s]) for s in (9, 20, 50)}; cx50 = cx[50]; p50 = cx50 & ~cx[9] & ~cx[20]   # = combo_engine preup50 = sig_p50
    del ema[9], ema[20]; log("ema done")
    # ---- TZL codes from the two studio DBs (read-only), joined to the lake row number inside DuckDB
    con = duckdb.connect(); con.execute("SET memory_limit='3GB'"); con.execute("SET threads=4")
    con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
    con.execute(f"ATTACH '{ROOT}/data/studio_analytics.duckdb' AS p (READ_ONLY)")
    SEL = "ticker sym, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) tz, nullif(l_sig,'') lsig"
    # 2026-12-26: 2022-25 days the app DB does not hold (~1,500 stocks), built once by backend/hist_build/fill_app.py; disjoint with p.bars by the filter
    fp = f"{ROOT}/data/fill/app/tz_codes.parquet"
    FILL = f""" UNION ALL SELECT f.ticker sym, f.d, f.tz, f.lsig FROM read_parquet('{fp}') f WHERE NOT EXISTS (SELECT 1 FROM p.bars b WHERE b.ticker = f.ticker
                                AND CAST(b.date AS VARCHAR)[:10] = f.d AND b.universe <> 'index' AND b.date >= '2022-01-01')""" if os.path.exists(fp) else ""
    # 2026-12-14: hist-era studio rows carry the SERIES id ('MS~1', 1,152 of 8,608 series); the old join on the raw symbol alone dropped
    # the T/Z / L codes of every recycled-symbol series ≤ 2021 (MS, V, DAL, GM … — up to 14.6 % of liquid rows in 2020). A lake row now
    # takes the studio row of its series id first, of its raw symbol otherwise.
    X = con.execute(f"""WITH L AS (SELECT file_row_number AS i, sym, CAST(d AS VARCHAR)[:10] d FROM read_parquet('{LAKE_BARS}', file_row_number = true)),
                        S AS (SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe <> 'index' AND date <= '2021-12-31'
                                QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe, t_sig, z_sig, l_sig) = 1
                              UNION ALL SELECT {SEL} FROM p.bars WHERE universe <> 'index' AND date >= '2022-01-01'
                                QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe, t_sig, z_sig, l_sig) = 1){FILL}),
                        J AS (SELECT min(L.i) i, S.sym, S.d FROM L JOIN S USING (sym, d) GROUP BY S.sym, S.d)
                        SELECT J.i, S.tz, S.lsig FROM J JOIN S USING (sym, d)""").fetch_arrow_table()
    # second, small pass (one big two-way join ran out of the 3 GB DuckDB limit): lake rows ≤ 2021 whose series id differs from the raw
    # symbol, matched to the hist studio row of that SERIES id. It overrides the symbol match of the same lake row.
    X2 = con.execute(f"""WITH L AS (SELECT file_row_number AS i, series, CAST(d AS VARCHAR)[:10] d FROM read_parquet('{LAKE_BARS}', file_row_number = true)
                                   WHERE series <> sym AND CAST(d AS VARCHAR)[:10] <= '2021-12-31'),
                        S AS (SELECT {SEL} FROM h.bars WHERE universe <> 'index' AND date <= '2021-12-31'
                                QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe, t_sig, z_sig, l_sig) = 1)
                        SELECT L.i, S.tz, S.lsig FROM L JOIN S ON L.series = S.sym AND L.d = S.d""").fetch_arrow_table(); con.close()
    ri = X.column("i").to_numpy(); TZ = np.full(n, None, object); LS = np.full(n, None, object); HAS = np.zeros(n, bool)
    TZ[ri] = np.asarray(X.column("tz").to_pylist(), object); LS[ri] = np.asarray(X.column("lsig").to_pylist(), object); HAS[ri] = True
    r2 = X2.column("i").to_numpy(); n_sym_only = int(HAS[r2].sum())
    assert len(np.unique(r2)) == len(r2), "two hist studio rows for one (series, day)"
    TZ[r2] = np.asarray(X2.column("tz").to_pylist(), object); LS[r2] = np.asarray(X2.column("lsig").to_pylist(), object); HAS[r2] = True
    log("series-id pass: lake rows", len(r2), "| of them already matched by the raw symbol (now overridden)", n_sym_only); del X2, r2
    TZp = np.r_[None, TZ[:-1]]; TZp[starts] = None
    log("studio rows matched to lake", len(ri)); del X, ri
    # ---- zones v2 + causal zone fields
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends); Z0, ZB, ZL, ZLO, ZHI = map(np.asarray, (Z0, ZB, ZL, ZLO, ZHI)); zid = np.asarray(zid)
    K = len(Z0); typ = np.full(K, "NA", object); ctx = np.full(K, "NA", object)
    for k in range(K):                                                   # zone_accum_v1/features.py rule (pos < 250 → NA) + 4-type context
        z = Z0[k]
        if pos[z] < 250:
            continue
        w = h[z - 249:z + 1]; a = int(np.argmax(w)); hi_ = w[a]; dd = 1 - ZLO[k] / hi_; dlen = 249 - a; r120 = c[z] / c[z - 120] - 1; offhi = 1 - c[z] / hi_
        typ[k] = "ACC" if (c[z] < ema[200][z] and dd >= 0.40 and dlen >= 60) else "REACC" if (c[z] > ema[200][z] and r120 >= 0.20 and offhi <= 0.25) else "OTHER"
        ctx[k] = "DOWN" if (c[z] < ema[200][z] and offhi >= 0.25) else "UP" if (c[z] > ema[200][z] and r120 >= 0.20) else "NEUTRAL"
    pc = np.r_[np.nan, c[:-1]]; pc[starts] = np.nan; red = c < pc; csv = np.r_[0, np.cumsum(v)]; csr = np.r_[0, np.cumsum(v * red)]
    s0 = Z0 - 19; den = csv[Z0 + 1] - csv[s0]; zdvs = (csr[Z0 + 1] - csr[s0]) / np.where(den > 0, den, np.nan)
    log("zones done"); zk = np.maximum(zid, 0); inz = zid >= 0
    c34 = np.r_[0, np.cumsum(p34)]; c89 = np.r_[0, np.cumsum(p89)]; c50 = np.r_[0, np.cumsum(p50)]
    k34 = np.where(inz, c34[idx + 1] - c34[s0[zk]], 0).astype(np.int16); k89 = np.where(inz, c89[idx + 1] - c89[s0[zk]], 0).astype(np.int16)
    k50 = np.where(inz, c50[idx + 1] - c50[s0[zk]], 0).astype(np.int16)
    zr = np.where(inz, ZHI[zk] - ZLO[zk], np.nan)
    Dd = pd.DataFrame({"tk": tk, "sym": sym, "d": D, "ema34": ema[34].astype(np.float32), "ema89": ema[89].astype(np.float32), "p34": p34, "p89": p89,
                       "ema50": ema[50].astype(np.float32), "p50": p50, "cx50": cx50, "p50_age": age_since(p50, starts, n), "k50": k50,
                       "tz": TZ, "lsig": LS, "tz_prev": TZp, "has_tzl": HAS,
                       "p34_age": age_since(p34, starts, n), "p89_age": age_since(p89, starts, n),
                       "zone": zid.astype(np.int32), "z0_d": np.where(inz, D[Z0[zk]], None), "zlo": np.where(inz, ZLO[zk], np.nan).astype(np.float32),
                       "zhi": np.where(inz, ZHI[zk], np.nan).astype(np.float32), "zpos": np.where(inz & (zr > 0), (c - ZLO[zk]) / zr, np.nan).astype(np.float32),
                       "zage": np.where(inz, idx - Z0[zk], -1).astype(np.int16), "k34": k34, "k89": k89,
                       "ztype": np.where(inz, typ[zk], None), "zdvs": np.where(inz, zdvs[zk], np.nan).astype(np.float32)})
    log("Dd built"); Dd["gap"] = Dd.tz.fillna("").str.contains("G")
    for col in ("tk", "tz", "lsig", "tz_prev", "ztype", "z0_d"):
        Dd[col] = Dd[col].astype("category")
    Dd = Dd[Dd.d >= "2004-01-02"]
    log("Dd final"); Zt = pd.DataFrame({"zone": np.arange(K, dtype=np.int32), "tk": tk[Z0], "z0_d": D[Z0], "zlo": ZLO, "zhi": ZHI, "ztype": typ, "ctx": ctx, "zdvs": zdvs,
                       "zb_d": np.where(ZB >= 0, D[np.maximum(ZB, 0)], None), "zl": ZL.astype(np.int8)})
    for f, df in (("daily", Dd), ("zones", Zt)):
        tmp = f"{OUT}/{f}.parquet.tmp"; df.to_parquet(tmp, index=False); os.replace(tmp, f"{OUT}/{f}.parquet")
    log("written"); yr = Dd.d.str[:4]
    a = Dd[(Dd.sym == "AMD") & (Dd.d >= "2026-02-01") & (Dd.d <= "2026-04-10") & (Dd.p34 | Dd.p89)][["d", "p34", "p89", "tz", "lsig", "zone", "zpos", "k34", "k89"]]
    C = {"rows_daily": int(len(Dd)), "rows_zones": int(K), "first": Dd.d.min(), "last": Dd.d.max(), "dup_tk_d": int(Dd.duplicated(["tk", "d"]).sum()),
         "dup_sym_d": int(Dd.duplicated(["sym", "d"]).sum()), "p34_rate": round(float(Dd.p34.mean()), 4), "p89_rate": round(float(Dd.p89.mean()), 4), "p50_rate": round(float(Dd.p50.mean()), 4), "cx50_rate": round(float(Dd.cx50.mean()), 4),
         "p34_and_p89_share_of_p89": round(float((Dd.p34 & Dd.p89).sum() / max(Dd.p89.sum(), 1)), 4),
         "tzl_coverage_by_year": Dd.has_tzl.groupby(yr).mean().round(3).to_dict(), "in_zone_share": round(float((Dd.zone >= 0).mean()), 4),
         "AMD_2026_crosses": a.astype(str).values.tolist(), "built": time.strftime("%Y-%m-%d %H:%M"), "secs": round(time.time() - t0_)}
    json.dump(C, open(f"{OUT}/CONTRACT.json", "w"), indent=1, default=str); json.dump(C, open(f"{H}/CONTRACT.json", "w"), indent=1, default=str)
    log("CONTRACT", {k: v for k, v in C.items() if k != "AMD_2026_crosses"}); log("AMD", C["AMD_2026_crosses"])


if __name__ == "__main__":
    main()
