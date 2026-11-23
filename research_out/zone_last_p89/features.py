"""ZONE_LAST_P89 — DESCRIPTIVE anatomy, MINE 2004-12 only (user plan 2026-11-23 'ki, daiwye'). Step 1: build the event table.
Events: in-zone P89 bars (zones_v2 active, Z0 <= d < exit date zb_d, zone exit <= 2012-12-31, timeouts dropped), Book21-eligible.
LABEL (future, never a feature): last_up = the zone's LAST in-zone P89 AND exit UP AND <= 10 bars from this P89 to the exit bar.
  also last_dn (same, exit DOWN), is_last (last in zone, any distance/side), bte = bars to exit.
FEATURES (known at the close of d; 'w3' = any in d-3..d):
  store: tz, lsig, tz_prev, gap, p34, p34_age, k89, zpos, zage, ztype
  bar: vx = vol/avg20, clv, top_atr = (zhi - close)/ATR, rsi14, ret5
  studio (studio_analytics_hist 'hist', 2004-21): every SMALLINT flag (same bar + w3) and a few categorical codes (same bar)
  🏛 TR (backend/tr_range.compute on the Book21 chain, causal): phase, pos, dir, type, events at d and in w3.
Writes data/events.parquet."""
import os, sys, time
import multiprocessing as mp
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path[:0] = [f"{ROOT}/backend", f"{RO}/protocol_v2"]
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"; LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
LO, HI = "2004-01-02", "2012-12-31"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
bk = Book21(first=LO, last=HI, hist=LAKE); n = bk.n; D = bk.D
starts = bk.starts; ends = np.r_[starts[1:], n]; chain = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
TREV = ("SC", "BC", "AR", "SPRING", "UT", "LPS", "LPSY", "ST(B)", "UT(B)", "ATTACK", "SOS", "SOW", "ST")


def trwork(chs):
    from tr_range import compute
    out = {}
    for ch in chs:
        s, e = starts[ch], ends[ch]
        rows = WANT.get(ch)
        if rows is None:
            continue
        r = compute(bk.h[s:e], bk.l[s:e], bk.c[s:e])
        evs = [set(v.split("→")[0] for v in ((x or {}).get("tr_ev") or [])) for x in r]
        for j in rows:
            i = j - s; x = r[i] or {}
            w3 = set().union(*evs[max(0, i - 3):i + 1])
            out[j] = (x.get("tr_phase") or "-", x.get("tr_pos") or "-", x.get("tr_dir") or "-", (x.get("tr_type") or "-"),
                      "|".join(sorted(evs[i])), "|".join(sorted(w3)))
    return out


if __name__ == "__main__":
    S = pd.read_parquet(f"{ST}/daily.parquet", filters=[("d", ">=", LO), ("d", "<=", HI)])
    S = S[(S.zone >= 0)]
    Z = pd.read_parquet(f"{ST}/zones.parquet", columns=["zone", "zb_d", "zl"])
    S = S.merge(Z, on="zone", how="left")
    S = S[(S.zl != 0) & S.zb_d.notna() & (S.zb_d <= HI) & (S.d < S.zb_d)]
    P = S[S.p89].copy(); del S
    P["j"] = bk.rows_of("sym", P.sym.to_numpy(), P.d.to_numpy()); P = P[P.j >= 0]
    P["jb"] = bk.rows_of("sym", P.sym.to_numpy(), P.zb_d.to_numpy())
    P = P[P.jb > P.j]
    last = P.groupby("zone").d.transform("max"); P["is_last"] = P.d == last
    P["bte"] = P.jb - P.j
    P["last_up"] = P.is_last & (P.zl == 1) & (P.bte <= 10); P["last_dn"] = P.is_last & (P.zl == -1) & (P.bte <= 10)
    P = P[bk.ok[P.j.to_numpy()]].reset_index(drop=True); j = P.j.to_numpy()
    log("in-zone P89 events (eligible, MINE, decided zones)", len(P), "zones", P.zone.nunique(), "last_up", int(P.last_up.sum()), "last_dn", int(P.last_dn.sum()))
    # bar features
    vol = bk.B["volume"].to_numpy(float); av = bk.B["avg_vol_20d"].to_numpy(float); atr = bk.atrp * bk.c
    P["vx"] = vol[j] / av[j]; P["clv"] = (bk.c[j] - bk.l[j]) / np.maximum(bk.h[j] - bk.l[j], 1e-9)
    P["top_atr"] = (P.zhi.to_numpy() - bk.c[j]) / atr[j]; P["rsi"] = bk.rsi[j]
    j5 = np.maximum(j - 5, 0); P["ret5"] = np.where(chain[j5] == chain[j], bk.c[j] / bk.c[j5] - 1, np.nan)
    # TR
    global WANT
    WANT = pd.Series(j).groupby(chain[j]).apply(list).to_dict()
    chs = sorted(WANT); parts = [chs[i::24] for i in range(24)]
    with mp.get_context("fork").Pool(6) as pool:
        res = pool.map(trwork, parts)
    TR = {}
    for r in res:
        TR.update(r)
    T = pd.DataFrame([TR.get(x, ("-",) * 6) for x in j], columns=["tr_phase", "tr_pos", "tr_dir", "tr_type", "tr_ev", "tr_ev3"])
    P = pd.concat([P, T], axis=1); log("TR done")
    # studio flags: same bar + any in d-3..d
    con = duckdb.connect(); con.execute("SET memory_limit='4GB'"); con.execute("SET threads=4")
    con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
    flags = [c for c, in con.execute("select column_name from information_schema.columns where table_catalog='h' and table_name='bars' and data_type='SMALLINT'").fetchall()]
    cats = ["combo_sig", "vol_sig", "u_sig", "dn_sig", "ult_sig", "b_sig", "g_sig", "fly_sig", "bar_line5", "phys_wyc", "wyc_phase", "rtb_phase", "swing_type"]
    K = pd.DataFrame({"sym": np.r_[[bk.B["sym"].to_numpy()[x] for x in j]], "d": D[j], "ev": np.arange(len(P)), "off": 0})
    keys = [K]
    for o_ in (1, 2, 3):
        jj = j - o_; okk = chain[np.maximum(jj, 0)] == chain[j]
        keys.append(pd.DataFrame({"sym": bk.B["sym"].to_numpy()[np.maximum(jj, 0)][okk], "d": D[np.maximum(jj, 0)][okk], "ev": np.flatnonzero(okk), "off": o_}))
    KK = pd.concat(keys, ignore_index=True); con.register("KK", KK)
    fl = ", ".join(f'coalesce(b."{f}",0)::TINYINT "{f}"' for f in flags); ct = ", ".join(f'b."{c}"' for c in cats)
    X = con.execute(f"""SELECT KK.ev, KK.off, {fl}, {ct} FROM KK JOIN h.bars b ON b.ticker = KK.sym AND b.date = CAST(KK.d AS DATE)
                        WHERE b.universe = 'hist' QUALIFY row_number() OVER (PARTITION BY KK.ev, KK.off ORDER BY b.t_sig, b.z_sig, b.l_sig) = 1""").df(); con.close()
    log("studio rows", len(X), "events covered", X[X.off == 0].ev.nunique(), "of", len(P))
    X0 = X[X.off == 0].set_index("ev"); W3 = X[flags + ["ev"]].groupby("ev").max()
    F0 = X0[flags].add_prefix("s_").reindex(range(len(P))); F3 = W3[flags].add_prefix("w3_").reindex(range(len(P)))
    C0 = X0[cats].add_prefix("c_").reindex(range(len(P)))
    P = pd.concat([P, F0, F3, C0], axis=1); P["has_studio"] = P.index.isin(X0.index)
    os.makedirs(f"{H}/data", exist_ok=True); P.to_parquet(f"{H}/data/events.parquet", index=False)
    log("written", P.shape)
