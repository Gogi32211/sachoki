"""ZONE_PCROSS_STORE — persistent daily feature store (NO outcomes), user 2026-11-22 "ki aage da bazashi sheinaxe sul gamogvadgeba".
Frame = Analytics-lake daily bars (stitched 2003-26 + app sessions; row order (ticker chain, d)). Writes, on the research SSD:
  daily.parquet   one row per lake bar (2004-01-02 → newest), all columns CAUSAL (known at the close of d):
    tk sym d · ema34 ema89 (span N, adjust False, per chain) · p34 = open < EMA34 < close · p89 = open < EMA89 < close (= app _cross34 / _cross89)
    tz (t_sig, else z_sig) · lsig · tz_prev · gap (tz code contains 'G')   ← studio_analytics_hist.duckdb ≤ 2021 / data/studio_analytics.duckdb ≥ 2022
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
from book2 import Book21  # noqa: E402
from spring_zone import zones_v2  # noqa: E402
LAKE_BARS = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
OUT = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)


def age_since(flag, starts, n, cap=250):
    """bars since the last True (0 = this bar), −1 if never in the series; capped."""
    last = np.full(n, -1, np.int64); idx = np.arange(n); pos = np.where(flag, idx, -1)
    s = pd.Series(pos).replace(-1, np.nan); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    lp = s.groupby(sid).ffill().to_numpy()
    a = np.where(np.isfinite(lp), idx - np.nan_to_num(lp, nan=0).astype(np.int64), -1)
    return np.where(a > cap, cap, a).astype(np.int16)


def main():
    os.makedirs(OUT, exist_ok=True)
    bk = Book21(first="2004-01-02", last="2026-12-31", hist=LAKE_BARS); n = bk.n; c = bk.c; o = bk.o; h = bk.h; l = bk.l; D = bk.D; idx = np.arange(n)
    sym = bk.B["sym"].to_numpy(); tk = np.asarray(bk.tk); atr = bk.atrp; v = np.nan_to_num(bk.B["volume"].to_numpy(float))
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos = idx - starts[sid]; log("frame", n, D.min(), D.max())
    ema = {s: pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=s, adjust=False).mean()).to_numpy() for s in (34, 89, 200)}
    p34 = (o < ema[34]) & (c > ema[34]); p89 = (o < ema[89]) & (c > ema[89])
    # ---- TZL codes from the two studio DBs (read-only)
    con = duckdb.connect()
    con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
    con.execute(f"ATTACH '{ROOT}/data/studio_analytics.duckdb' AS p (READ_ONLY)")
    SEL = "ticker sym, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) tz, nullif(l_sig,'') lsig"
    X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe <> 'index' AND date <= '2021-12-31'
                          QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1
                        UNION ALL SELECT {SEL} FROM p.bars WHERE universe <> 'index' AND date >= '2022-01-01'
                          QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1)""").fetchdf(); con.close()
    rr = bk.rows_of("sym", X.sym.to_numpy(), X.d.to_numpy()); k_ = rr >= 0
    TZ = np.full(n, None, object); LS = np.full(n, None, object); HAS = np.zeros(n, bool)
    TZ[rr[k_]] = X.tz.to_numpy()[k_]; LS[rr[k_]] = X.lsig.to_numpy()[k_]; HAS[rr[k_]] = True
    TZp = np.r_[None, TZ[:-1]]; TZp[starts] = None
    log("studio rows", len(X), "matched", int(k_.sum()), "frame rows with TZL row", int(HAS.sum())); del X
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
    zk = np.maximum(zid, 0); inz = zid >= 0
    c34 = np.r_[0, np.cumsum(p34)]; c89 = np.r_[0, np.cumsum(p89)]
    k34 = np.where(inz, c34[idx + 1] - c34[s0[zk]], 0).astype(np.int16); k89 = np.where(inz, c89[idx + 1] - c89[s0[zk]], 0).astype(np.int16)
    zr = np.where(inz, ZHI[zk] - ZLO[zk], np.nan)
    Dd = pd.DataFrame({"tk": tk, "sym": sym, "d": D, "ema34": ema[34].astype(np.float32), "ema89": ema[89].astype(np.float32), "p34": p34, "p89": p89,
                       "tz": TZ, "lsig": LS, "tz_prev": TZp, "has_tzl": HAS,
                       "p34_age": age_since(p34, starts, n), "p89_age": age_since(p89, starts, n),
                       "zone": zid.astype(np.int32), "z0_d": np.where(inz, D[Z0[zk]], None), "zlo": np.where(inz, ZLO[zk], np.nan).astype(np.float32),
                       "zhi": np.where(inz, ZHI[zk], np.nan).astype(np.float32), "zpos": np.where(inz & (zr > 0), (c - ZLO[zk]) / zr, np.nan).astype(np.float32),
                       "zage": np.where(inz, idx - Z0[zk], -1).astype(np.int16), "k34": k34, "k89": k89,
                       "ztype": np.where(inz, typ[zk], None), "zdvs": np.where(inz, zdvs[zk], np.nan).astype(np.float32)})
    Dd["gap"] = Dd.tz.fillna("").str.contains("G")
    Dd = Dd[Dd.d >= "2004-01-02"]
    Zt = pd.DataFrame({"zone": np.arange(K, dtype=np.int32), "tk": tk[Z0], "z0_d": D[Z0], "zlo": ZLO, "zhi": ZHI, "ztype": typ, "ctx": ctx, "zdvs": zdvs,
                       "zb_d": np.where(ZB >= 0, D[np.maximum(ZB, 0)], None), "zl": ZL.astype(np.int8)})
    for f, df in (("daily", Dd), ("zones", Zt)):
        tmp = f"{OUT}/{f}.parquet.tmp"; df.to_parquet(tmp, index=False); os.replace(tmp, f"{OUT}/{f}.parquet")
    yr = Dd.d.str[:4]
    a = Dd[(Dd.sym == "AMD") & (Dd.d >= "2026-02-01") & (Dd.d <= "2026-04-10") & (Dd.p34 | Dd.p89)][["d", "p34", "p89", "tz", "lsig", "zone", "zpos", "k34", "k89"]]
    C = {"rows_daily": int(len(Dd)), "rows_zones": int(K), "first": Dd.d.min(), "last": Dd.d.max(), "dup_tk_d": int(Dd.duplicated(["tk", "d"]).sum()),
         "dup_sym_d": int(Dd.duplicated(["sym", "d"]).sum()), "p34_rate": round(float(Dd.p34.mean()), 4), "p89_rate": round(float(Dd.p89.mean()), 4),
         "p34_and_p89_share_of_p89": round(float((Dd.p34 & Dd.p89).sum() / max(Dd.p89.sum(), 1)), 4),
         "tzl_coverage_by_year": Dd.has_tzl.groupby(yr).mean().round(3).to_dict(), "in_zone_share": round(float((Dd.zone >= 0).mean()), 4),
         "AMD_2026_crosses": a.astype(str).values.tolist(), "built": time.strftime("%Y-%m-%d %H:%M"), "secs": round(time.time() - t0_)}
    json.dump(C, open(f"{OUT}/CONTRACT.json", "w"), indent=1, default=str); json.dump(C, open(f"{H}/CONTRACT.json", "w"), indent=1, default=str)
    log("CONTRACT", {k: v for k, v in C.items() if k != "AMD_2026_crosses"}); log("AMD", C["AMD_2026_crosses"])


if __name__ == "__main__":
    main()
