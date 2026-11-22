"""ACC_VETO_FWD — pre-seal first tests, NO outcomes (user plan approved 2026-11-22 'ki, daluqe da gaushvi').
(a) share of 2022-01-03..2026-10-28 live Edge-board fire rows (data/brain_edge_fires.parquet, (sym, d)) that sit in 🅰 context:
    inside an active ACC zone (zid[t] = k, TYPE[k] = ACC) or ≤ 10 bars after an ACC zone exit (ZB[k] ≤ t ≤ ZB[k] + 10). Rule: < 2 % → F2 dropped;
    > 40 % → F2 not sealed as a veto.
(b) data path: zones_v2 + ACC type rebuilt on the Analytics-lake daily bars (bars_1d.parquet = stitched + app sessions) must agree with
    research_out/zone_accum_v1/data/zones_type.parquet (stitched frame) on (tk, z0_d) → (ZL, zb_d, TYPE) for zones with exit ≤ 2026-10-28; < 99 % → STOP.
Also counts ACC UP exits / ACC-context Edge rows per year (forward n planning)."""
import json, os, sys
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from spring_zone import zones_v2  # noqa: E402
LAKE_BARS = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"




def main():
    bk = Book21(first="2022-01-03", last="2026-11-20", hist=LAKE_BARS); n = bk.n; c = bk.c; h = bk.h; l = bk.l; D = bk.D; idx = np.arange(n)
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos = idx - starts[sid]; tk = np.asarray(bk.tk); atr = bk.atrp
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends); Z0, ZB, ZL, ZLO, ZHI = map(np.asarray, (Z0, ZB, ZL, ZLO, ZHI)); zid = np.asarray(zid)
    e200 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    K = len(Z0); typ = np.full(K, "NA", object)
    for k in range(K):                                    # verbatim logic of zone_accum_v1/features.py lines 44-52 (pos < 250)
        z = Z0[k]
        if pos[z] < 250:
            continue
        w = h[z - 249:z + 1]; a = int(np.argmax(w)); hi = w[a]; dd = 1 - ZLO[k] / hi; dlen = 249 - a; r120 = c[z] / c[z - 120] - 1; offhi = 1 - c[z] / hi
        if c[z] < e200[z] and dd >= 0.40 and dlen >= 60:
            typ[k] = "ACC"
        elif c[z] > e200[z] and r120 >= 0.20 and offhi <= 0.25:
            typ[k] = "REACC"
        else:
            typ[k] = "OTHER"
    R = {}
    # (b) agreement with the stitched zone table
    ZT = pd.read_parquet(f"{RO}/zone_accum_v1/data/zones_type.parquet")
    L = pd.DataFrame({"tk": tk[Z0], "z0_d": D[Z0], "ZL": ZL, "zb_d": np.where(ZB >= 0, D[np.maximum(ZB, 0)], None), "TYPE": typ})
    S = ZT[ZT.zb_d.notna() & (ZT.zb_d <= "2026-10-28") & (ZT.z0_d >= "2004-01-02")][["tk", "z0_d", "ZL", "zb_d", "TYPE"]]
    m = S.merge(L, on=["tk", "z0_d"], how="left", suffixes=("_s", "_l"))
    found = m.ZL_l.notna(); same = found & (m.ZL_s == m.ZL_l) & (m.zb_d_s == m.zb_d_l) & (m.TYPE_s == m.TYPE_l)
    mm = m[found & ~same]
    R["b_agreement"] = {"stitched_zones_exited_by_2026-10-28": int(len(S)), "found_in_lake": round(float(found.mean()), 5), "identical": round(float(same.mean()), 5),
                        "TYPE_mismatch": int((found & (m.TYPE_s != m.TYPE_l)).sum()), "ACC_identical": round(float(same[m.TYPE_s == "ACC"].mean()), 5),
                        "examples": mm.head(8).astype(str).values.tolist(), "STOP_b": bool(same.mean() < 0.99)}
    print("(b)", R["b_agreement"], flush=True)
    # (a) Edge share in ACC context
    accz = (zid >= 0) & (typ[np.maximum(zid, 0)] == "ACC")
    post = np.zeros(n, bool)
    for k in np.flatnonzero((typ == "ACC") & (ZB >= 0)):
        b = ZB[k]; post[b:min(b + 11, ends[sid[b]])] = True
    ctx = accz | post
    F = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); F["d"] = F.d.astype(str).str[:10]
    F = F[(F.d >= "2022-01-03") & (F.d <= "2026-10-28")]
    j = bk.rows_of("sym", F.ticker.to_numpy(), F.d.to_numpy()); F = F.assign(j=j)[j >= 0]; F = F[bk.ok[F.j.to_numpy()]]
    F["acc"] = ctx[F.j.to_numpy()]; F["acc_in"] = accz[F.j.to_numpy()]; F["yr"] = F.d.str[:4]
    codes = F.assign(code=F.codes.str.split(" ")).explode("code")
    per = codes.groupby("code").agg(n=("acc", "size"), acc_share=("acc", "mean")).query("n >= 2000").sort_values("n", ascending=False)
    R["a_edge_share"] = {"fire_rows": int(len(F)), "share_ACC_context": round(float(F.acc.mean()), 4), "share_inside_ACC_zone": round(float(F.acc_in.mean()), 4),
                         "share_post_exit_10": round(float((F.acc & ~F.acc_in).mean()), 4), "per_year_ACC_rows": F[F.acc].groupby("yr").size().to_dict(),
                         "per_code": per.round(4).reset_index().values.tolist()[:25],
                         "rule": "<0.02 → F2 dropped; >0.40 → F2 not sealed as a veto"}
    print("(a)", {k: v for k, v in R["a_edge_share"].items() if k != "per_code"}, flush=True)
    # forward n planning: ACC UP exits per year (lake, eligible exit bar)
    upx = np.flatnonzero((ZL == 1) & (typ == "ACC")); upx = upx[bk.ok[ZB[upx]]]
    allx = np.flatnonzero(ZL == 1); allx = allx[bk.ok[ZB[allx]]]
    R["F1_counts"] = {"ACC_UP_exits_per_year": pd.Series(D[ZB[upx]]).str[:4].value_counts().sort_index().to_dict(),
                      "all_UP_exits_per_year": pd.Series(D[ZB[allx]]).str[:4].value_counts().sort_index().to_dict()}
    print("F1", R["F1_counts"], flush=True)
    json.dump(R, open(f"{H}/FIRST_TEST.json", "w"), indent=1, default=str, ensure_ascii=False)


if __name__ == "__main__":
    main()
