"""L34CONT_HIST_V1 — sealed audit (spec.json / SPEC.md).
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/l34cont_hist_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
os.environ.pop("PROTOCOL_V3", None)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]; SIDE = +1
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"; STORE = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet"


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1], hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); tk = np.asarray(bk.tk)
    M = bk.market_excess(); c = bk.c
    starts = np.asarray(bk.starts, np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); pos = idx - starts[sid]
    first = np.zeros(n, bool); first[starts] = True
    # ---- studio hist DB recompute (≤ 2021)
    con = duckdb.connect(); con.execute("SET memory_limit='3GB'")
    con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
    X = con.execute("""SELECT ticker sym, CAST(date AS VARCHAR)[:10] d, coalesce(t_sig,'') t, coalesce(z_sig,'') z, coalesce(l_sig,'') l FROM h.bars
                       WHERE universe <> 'index' AND date <= '2021-12-31'
                       QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe, t_sig, z_sig, l_sig) = 1""").fetchdf(); con.close()
    j = bk.rows_of("sym", X.sym.to_numpy(), X.d.to_numpy()); k_ = j >= 0
    T = np.full(n, "", object); Zs = np.full(n, "", object); L = np.full(n, "", object)
    T[j[k_]] = X.t.to_numpy()[k_]; Zs[j[k_]] = X.z.to_numpy()[k_]; L[j[k_]] = X.l.to_numpy()[k_]; del X
    pz = np.r_[[""], Zs[:-1]]; pl = np.r_[[""], L[:-1]]; pz[starts] = ""; pl[starts] = ""
    band_ok = (c >= 21) & (c <= 377)
    REC = (T == "T1") & (pz != "") & (pl == "L34") & (L == "L34") & band_ok
    CTRL2 = (T == "T1") & (L == "L34") & band_ok & ~((pz != "") & (pl == "L34"))
    # ---- official hist fires
    F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); F["d"] = F.d.astype(str).str[:10]
    def fires(setup):
        g = F[F.setup == setup]; jj = bk.rows_of("sym", g.ticker.to_numpy(), g.d.to_numpy()); m = np.zeros(n, bool); m[jj[jj >= 0]] = True; return m, int((jj < 0).sum())
    EV, unm = fires("🏆L34→L34"); EVRS, _ = fires("🏆L34→L34+RS")
    P = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); P["d"] = P.d.astype(str).str[:10]; P = P[P.codes.str.split(" ").apply(lambda s: "🏆L34C" in s)]
    jp = bk.rows_of("sym", P.ticker.to_numpy(), P.d.to_numpy()); LIVE = np.zeros(n, bool); LIVE[jp[jp >= 0]] = True
    hw = (D >= "2004-01-02") & (D <= "2021-09-30")
    a1 = float((EV & REC & hw).sum() / max((EV & hw).sum(), 1)); a2 = float((EV & REC & hw).sum() / max((REC & hw).sum(), 1))
    res = {"spec": f"seal {SEAL}", "first_test": {"hist_fires_2004_21": int((EV & hw).sum()), "hist_unmapped": unm, "recomputed_2004_21": int((REC & hw).sum()),
           "share_hist_reproduced": r3(a1), "share_recomputed_in_hist": r3(a2), "STOP_a": bool(min(a1, a2) < SPEC["first_test_agreement"])}, "tests": {}, "descriptive": {}}
    def save():
        json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
    save(); log("first test (a)", res["first_test"])
    c60 = np.r_[np.full(60, np.nan), c[:-60]].astype(float); c60[pos < 60] = np.nan; RET60 = c / c60 - 1
    EL = bk.ok & np.isfinite(M) & (pos >= 200) & np.isfinite(RET60); ix = np.flatnonzero(EL)
    rq = np.full(n, -1); rq[ix] = np.minimum((pd.Series(RET60[ix]).groupby(D[ix]).rank(pct=True).to_numpy() * 5).astype(int), 4)
    dayi = np.full(n, -1, np.int64); dayi[ix] = np.unique(D[ix], return_inverse=True)[1]
    CELL = np.full(n, -1, np.int64); CELL[ix] = ((dayi[ix] * 3 + bk.band[ix]) * 5 + bk.aq(ix)) * 5 + rq[ix]
    S = pd.read_parquet(STORE, columns=["sym", "d", "zone", "ztype"]); js = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy()); ks = js >= 0
    ZN = np.full(n, -1, np.int64); ZT = np.full(n, None, object); ZN[js[ks]] = S.zone.to_numpy()[ks]; ZT[js[ks]] = S.ztype.astype(object).to_numpy()[ks]; del S
    W = {w: bk.in_window(idx, a, b) & EL for w, (a, b) in WIN.items()}

    def xs(ev, ctrlmask, w, extra=None):
        ctrl = EL & ctrlmask; cm = pd.Series(M[ctrl]).groupby(CELL[ctrl]).mean()
        e = np.flatnonzero(ev & W[w] & (extra if extra is not None else True)); mu = cm.reindex(CELL[e]).to_numpy(); kk = np.isfinite(mu)
        return e[kk], M[e[kk]] - mu[kk], int((~kk).sum())

    def stats(e, x, drop):
        if len(x) < 20:
            return {"n": int(len(x))}
        dd = D[e]; yd = pd.Series(x).groupby(dd.astype("U4")).mean(); ys = pd.Series(x).groupby(dd.astype("U4")).sum(); o_ = np.argsort(-M[e])
        top20 = pd.Series(M[e]).groupby(tk[e]).size().sort_values(ascending=False).index[:20]; keep = ~np.isin(tk[e], top20)
        return {"mean": r3(x.mean()), "median": r3(np.median(x)), "n": int(len(x)), "dropped_no_cell": drop, "days": int(len(np.unique(dd))), "tickers": int(len(np.unique(tk[e]))),
                "block_bound": r3(block_bound(x, dd, ALPHA, SIDE)), "day_bound": r3(day_bound(x, dd, ALPHA, SIDE)), "drop_top3": r3(x[o_[3:]].mean()),
                "years_pos": f"{int((yd > 0).sum())}/{len(yd)}", "years": yd.round(3).to_dict(), "max_year_share": r3(float(ys.clip(lower=0).max() / max(ys.clip(lower=0).sum(), 1e-9))),
                "day_mean": r3(pd.Series(x).groupby(dd).mean().mean()), "top20_removed": r3(x[keep].mean()), "minus_50bp": r3(x.mean() - 0.5),
                "plain_M_mean": r3(M[e].mean()), "raw60_mean": r3(np.nanmean(bk.R2[e])), "raw60_median": r3(np.nanmedian(bk.R2[e]))}

    def block(ev, ctrlmask, extra=None):
        return {w: stats(*xs(ev, ctrlmask, w, extra)) for w in WIN}

    def verdict(T):
        P_, Mi, Ve = T["POOLED"], T["MINE"], T["VERIFY"]
        if P_.get("mean") is None:
            return "NULL (too few)"
        sup = (P_["mean"] >= 0.5 and P_["block_bound"] > 0 and (Mi.get("mean") or -1) > 0 and (Ve.get("mean") or -1) > 0 and int(P_["years_pos"].split("/")[0]) >= 12
               and P_["max_year_share"] <= 0.25 and P_["days"] >= 200 and P_["tickers"] >= 100)
        return "SUPPORTED" if sup else "WEAK" if P_["mean"] >= 0.3 and P_["day_bound"] > 0 else "NULL"
    brief = lambda T: {w: {kk: T[w].get(kk) for kk in ("mean", "median", "n", "days", "tickers", "block_bound", "day_bound", "drop_top3", "years_pos", "plain_M_mean", "raw60_mean", "raw60_median")} for w in WIN}
    T1 = block(EV, ~EV); stop_b = T1["POOLED"].get("days", 0) < 200; stop = res["first_test"]["STOP_a"] or stop_b
    res["first_test"].update({"b_pooled_days": T1["POOLED"].get("days"), "STOP_b": bool(stop_b)})
    T1["verdict"] = ("NULL (first-test STOP: data path)" if res["first_test"]["STOP_a"] else "NULL (first-test STOP: power)") if stop else verdict(T1)
    res["tests"]["H1"] = T1; save(); log("H1", T1["verdict"], brief(T1))
    if stop:
        res["tests"]["H2"] = {"verdict": "NULL (first-test STOP — not read)"}
    else:
        T2 = block(EV, CTRL2); T2["verdict"] = verdict(T2); res["tests"]["H2"] = T2; log("H2", T2["verdict"], brief(T2))
    save()
    DS = res["descriptive"]
    DS["RS_variant_H1"] = brief(block(EVRS, ~EV)); DS["live_board_L34C_H1"] = brief(block(LIVE, ~LIVE)); DS["recomputed_H1"] = brief(block(REC, ~REC))
    for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
        DS[f"H1_band_{bn}"] = brief(block(EV, ~EV, bk.band == b))
    DS["H1_in_zone"] = brief(block(EV, ~EV, ZN >= 0)); DS["H1_out_of_zone"] = brief(block(EV, ~EV, ZN < 0))
    for t_ in ("ACC", "REACC", "OTHER"):
        DS[f"H1_ztype_{t_}"] = brief(block(EV, ~EV, ZT == t_))
    for kk, vv in DS.items():
        log(kk, vv)
    save(); log("done", {hh: t["verdict"] for hh, t in res["tests"].items()})


if __name__ == "__main__":
    main()
