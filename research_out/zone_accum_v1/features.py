"""ZONE_ACCUM_V1 — features (NO outcomes: reads bars + SEC shares only). Row order = Book21 (stitched parquet sorted by ticker, d).
writes data/zones_type.parquet (every zone: TYPE at Z0) and data/events.parquet (zone UP exits + TURN/RELVOL/NETACC), CONTRACT.json"""
import json, os, sys, glob
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
from spring_zone import zones_v2  # noqa: E402
SPEC = json.load(open(f"{H}/spec.json")); STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
ROUND = np.array([1.5, 2, 2.5, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 25, 30, 40, 50])


def round_ratio(r):
    if not (r > 0):
        return np.nan
    for q in ROUND:
        for t in (q, 1 / q):
            if abs(r / t - 1) <= 0.04:
                return t
    return np.nan


def shares_table():
    S = pd.read_parquet(f"{H}/data/shares_xbrl.parquet")
    S = S.sort_values(["cik", "end", "filed"]).drop_duplicates(["cik", "end"], keep="last").reset_index(drop=True)
    S["r"] = S.val / S.groupby("cik").val.shift(1); S["split"] = [round_ratio(r) for r in S.r]
    S.loc[S.cik != S.cik.shift(1), "split"] = np.nan
    lg = np.log(S.split.fillna(1.0)); S["fac"] = np.exp(lg[::-1].groupby(S.cik[::-1]).cumsum()[::-1] - lg)   # product of splits AFTER the record
    S["val_adj"] = S.val * S.fac
    return S


def main():
    C = {}
    B = pd.read_parquet(STITCHED, columns=["ticker", "sym", "d", "open", "high", "low", "close", "volume", "atr_14"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy(); sym = B.sym.to_numpy()
    o, h, l, c, v = (B[x].to_numpy(float) for x in ("open", "high", "low", "close", "volume")); atrp = B.atr_14.to_numpy(float) / c
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
    sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); pos = np.arange(n) - starts[sid]
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atrp, starts, ends)
    Z0, ZB, ZL, ZLO, ZHI = map(np.asarray, (Z0, ZB, ZL, ZLO, ZHI)); print("zones", len(Z0), "UP", int((ZL == 1).sum()), flush=True)
    e200 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    vv = np.nan_to_num(v); clv = np.where(h > l, ((c - l) - (h - c)) / np.where(h > l, h - l, 1), 0.0)
    csv = np.r_[0, np.cumsum(vv)]; csa = np.r_[0, np.cumsum(clv * vv)]
    K = len(Z0); typ = np.full(K, "NA", object); dd = np.full(K, np.nan); dlen = np.full(K, np.nan); r120 = np.full(K, np.nan); offhi = np.full(K, np.nan)
    for k in range(K):
        z = Z0[k]
        if pos[z] < 250:
            continue
        w = h[z - 249:z + 1]; a = int(np.argmax(w)); hi = w[a]; dd[k] = 1 - ZLO[k] / hi; dlen[k] = 249 - a; r120[k] = c[z] / c[z - 120] - 1; offhi[k] = 1 - c[z] / hi
        if c[z] < e200[z] and dd[k] >= 0.40 and dlen[k] >= 60:
            typ[k] = "ACC"
        elif c[z] > e200[z] and r120[k] >= 0.20 and offhi[k] <= 0.25:
            typ[k] = "REACC"
        else:
            typ[k] = "OTHER"
    s0 = Z0 - 19
    Zt = pd.DataFrame({"tk": tk[Z0], "z0_d": D[Z0], "s0_d": D[s0], "zb_d": np.where(ZB >= 0, D[np.maximum(ZB, 0)], None), "ZL": ZL, "TYPE": typ, "dd": dd, "dlen": dlen,
                       "r120": r120, "offhi": offhi, "ZLO": ZLO, "ZHI": ZHI})
    Zt.to_parquet(f"{H}/data/zones_type.parquet", index=False); C["zones_by_type"] = Zt.TYPE.value_counts().to_dict()
    up = np.flatnonzero(ZL == 1); b = ZB[up]; ss = s0[up]; L = b - ss
    pre_ok = (ss - 60) >= starts[sid[ss]]
    relvol = np.where(pre_ok, ((csv[b] - csv[ss]) / L) / np.where(pre_ok, (csv[ss] - csv[np.maximum(ss - 60, 0)]) / 60, np.nan), np.nan)
    netacc = (csa[b] - csa[ss]) / np.where(csv[b] - csv[ss] > 0, csv[b] - csv[ss], np.nan)
    E = pd.DataFrame({"tk": tk[b], "sym": sym[b], "d": D[b], "z0_d": D[Z0[up]], "s0_d": D[ss], "L": L, "TYPE": typ[up], "dd": dd[up], "dlen": dlen[up],
                      "RELVOL": relvol, "NETACC": netacc, "vsum": csv[b] - csv[ss]})
    # ---- shares: point-in-time, split-adjusted to the Book21 basis
    S = shares_table(); C["xbrl_records"] = int(len(S)); C["xbrl_splits_detected"] = int(S.split.notna().sum())
    by = {s: g for s, g in S.groupby("sym")}
    root = pd.Series(E.tk.astype(str)).str.replace(r"~\d+$", "", regex=True).to_numpy()
    sh = np.full(len(E), np.nan); src = np.full(len(E), "", object)
    dts = pd.to_datetime(E.d).to_numpy()
    for i in range(len(E)):
        for key, tag in ((E.sym.iat[i], "sym"), (root[i], "root")):
            g = by.get(key)
            if g is None:
                continue
            f = pd.to_datetime(g.filed).to_numpy(); m = (f < dts[i]) & (f >= dts[i] - np.timedelta64(400, "D"))
            if m.any():
                j = np.flatnonzero(m)[np.argmax(f[m])]; sh[i] = g.val_adj.iat[j]; src[i] = tag; break
    E["shares_adj"] = sh; E["sh_src"] = src; E["TURN"] = E.vsum / E.shares_adj
    E.to_parquet(f"{H}/data/events.parquet", index=False)
    vw = (E.d >= SPEC["windows"]["VERIFY"][0]) & (E.d <= SPEC["windows"]["VERIFY"][1])
    C["events_up"] = int(len(E)); C["TURN_coverage_VERIFY_all_events"] = round(float(E.TURN[vw].notna().mean()), 4)
    C["TURN_src"] = E.sh_src[E.TURN.notna()].value_counts().to_dict(); C["TURN_quantiles"] = E.TURN.quantile([.01, .1, .5, .9, .99]).round(4).to_dict()
    C["TURN_gt_5x_float_share"] = round(float((E.TURN > 5).mean()), 4)
    # ---- split agreement vs Massive reference
    ref = sorted(glob.glob("/Users/sachoki/MASSIVE_DATA/OPENING_VOLUME_DYNAMICS_V1/canonical_1d/split_reference/splits_CANON1D_*.parquet"))[-1]
    R = pd.read_parquet(ref); R = R[(R.execution_date >= "2010-06-01")]; R["ratio"] = R.split_to / R.split_from
    agree = tested = 0; miss = []
    for _, r in R.iterrows():
        g = by.get(r.ticker)
        if g is None or not (0.04 < abs(np.log(r.ratio))):
            continue
        g = g.sort_values("end"); e = g.end.to_numpy(); bef = np.flatnonzero(e < r.execution_date); aft = np.flatnonzero(e >= r.execution_date)
        if len(bef) == 0 or len(aft) == 0:
            continue
        i0, i1 = bef[-1], aft[0]
        if (pd.Timestamp(e[i1]) - pd.Timestamp(e[i0])).days > 400:
            continue
        tested += 1; det = g.split.iloc[i0 + 1:i1 + 1].dropna()
        ok = len(det) > 0 and abs(np.log(np.prod(det.to_numpy())) - np.log(r.ratio)) < 0.05
        agree += ok
        if not ok and len(miss) < 25:
            miss.append((r.ticker, r.execution_date, float(r.ratio), float(g.val.iat[i0]), float(g.val.iat[i1])))
    C["split_ref_file"] = os.path.basename(ref); C["split_ref_tested"] = tested; C["split_agree"] = agree
    C["split_agree_rate"] = round(agree / max(tested, 1), 4); C["split_misses_sample"] = miss
    C["gate_split_ge_0.90"] = C["split_agree_rate"] >= 0.90; C["gate_TURN_cov_ge_0.80"] = C["TURN_coverage_VERIFY_all_events"] >= 0.80
    json.dump(C, open(f"{H}/CONTRACT.json", "w"), indent=1, default=str); print(json.dumps(C, indent=1, default=str))


if __name__ == "__main__":
    main()
