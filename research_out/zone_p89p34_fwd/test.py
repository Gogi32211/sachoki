"""ZONE_P89P34_FWD — sealed FORWARD test (spec.json / SPEC.md). Event + cells copied from research_out/p89_p34_reclaim_v1/test.py (seal
20fd49f8b4e53085); zone flag from the nightly store research_features/zone_pcross (zones_v2, causal from Z0).
usage (repo root):
  nice -n 15 backend/.venv/bin/python research_out/zone_p89p34_fwd/test.py <seal16> dry       # outcome-free code check (2022-26, counts only)
  nice -n 15 backend/.venv/bin/python research_out/zone_p89p34_fwd/test.py <seal16> interim   # on/after 2027-11-22 (report only)
  nice -n 15 backend/.venv/bin/python research_out/zone_p89p34_fwd/test.py <seal16> final     # on/after 2029-11-19 (verdict)"""
import datetime as dt, hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 2 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
MODE = sys.argv[2]; assert MODE in ("dry", "interim", "final")
SPEC = json.load(open(f"{H}/spec.json"))
if MODE != "dry":
    due = SPEC["reads"][MODE]; assert dt.date.today().isoformat() >= due, f"{MODE} read not before {due}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
LAKE = SPEC["data"]["bars"]; STORE = SPEC["data"]["store"]; ALPHA = SPEC["tests"]["alpha"]; SIDE = +1


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    probe = pd.read_parquet(LAKE, columns=["d"]).d.astype(str).str[:10].max()
    lo = SPEC["events_from"] if MODE != "dry" else "2022-01-03"; hi = probe if MODE != "dry" else "2026-10-28"
    bk = Book21(first=lo, last=hi, hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); tk = np.asarray(bk.tk); c = bk.c; o = bk.o; av = bk.B["avg_vol_20d"].to_numpy(float)
    starts = np.asarray(bk.starts, np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); pos = idx - starts[sid]
    e34 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=34, adjust=False).mean()).to_numpy()
    e89 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=89, adjust=False).mean()).to_numpy()
    P34 = (o < e34) & (c > e34); P89 = (o < e89) & (c > e89)
    S = pd.read_parquet(STORE, columns=["sym", "d", "p34", "p89", "zone"], filters=[("d", ">=", lo)])
    if MODE != "dry":
        assert S.d.max() >= hi, f"zone store ends {S.d.max()} < lake {hi}: rebuild research_out/zone_pcross_store/build.py first"
    j = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy()); k_ = j >= 0
    agree = float(((P34[j[k_]] == S.p34.to_numpy()[k_]) & (P89[j[k_]] == S.p89.to_numpy()[k_])).mean()); ZONE = np.zeros(n, bool); ZONE[j[k_]] = S.zone.to_numpy()[k_] >= 0
    del S; assert agree >= 0.999, f"store / test P-cross disagreement {agree}"

    def last_before(flag):
        p = np.where(flag, idx, -1).astype(float); p[p < 0] = np.nan
        lp = pd.Series(p).groupby(sid).ffill().to_numpy(); lp = np.r_[np.nan, lp[:-1]]; lp[starts] = np.nan; return lp
    lp89 = last_before(P89); lp34 = last_before(P34); age89 = idx - lp89
    EVENT = P34 & ~P89 & (age89 >= 1) & (age89 <= 10) & ~(lp34 >= lp89)
    M = bk.market_excess() if MODE != "dry" else np.zeros(n)
    c60 = np.r_[np.full(60, np.nan), c[:-60]].astype(float); c60[pos < 60] = np.nan; RET60 = c / c60 - 1
    EL = bk.ok & np.isfinite(M) & (pos >= 200) & np.isfinite(RET60) & bk.in_window(idx, lo, hi); ix = np.flatnonzero(EL)
    rq = np.full(n, -1); rq[ix] = np.minimum((pd.Series(RET60[ix]).groupby(D[ix]).rank(pct=True).to_numpy() * 5).astype(int), 4)
    dayi = np.full(n, -1, np.int64); dayi[ix] = np.unique(D[ix], return_inverse=True)[1]
    CELL = np.full(n, -1, np.int64); CELL[ix] = ((dayi[ix] * 3 + bk.band[ix]) * 5 + bk.aq(ix)) * 5 + rq[ix]
    rk = pd.Series(c * av).where(bk.ok).groupby(D).rank(ascending=False).to_numpy(); L500 = rk <= 500
    ARMS = {"F1": EVENT & ZONE, "F2": EVENT & (age89 >= 1) & (age89 <= 3)}
    res = {"spec": f"seal {SEAL}", "mode": MODE, "window": [lo, hi], "store_agreement": r3(agree),
           "counts": {f"{a}|{u}": int((EL & m & U).sum()) for a, m in ARMS.items() for u, U in (("liquid500", L500), ("all", np.ones(n, bool)))}}
    log("counts", res["counts"])
    if MODE == "dry":
        json.dump(res, open(f"{H}/DRY.json", "w"), indent=1); return

    def contrast(evmask, U):
        ctrl = EL & U & ~EVENT; cm = pd.Series(M[ctrl]).groupby(CELL[ctrl]).mean()
        e = np.flatnonzero(EL & U & evmask); mu = cm.reindex(CELL[e]).to_numpy(); kk = np.isfinite(mu); e = e[kk]; x = M[e] - mu[kk]
        if len(x) < 20:
            return {"n": int(len(x))}
        dd = D[e]; o_ = np.argsort(-M[e]); dm = pd.Series(x).groupby(dd).mean(); mo = pd.Series(x).groupby(pd.Series(dd).str[:7].to_numpy()).mean()
        top20 = pd.Series(M[e]).groupby(tk[e]).size().sort_values(ascending=False).index[:20]; keep = ~np.isin(tk[e], top20)
        return {"mean": r3(x.mean()), "median": r3(np.median(x)), "n": int(len(x)), "dropped_no_cell": int((~kk).sum()), "days": int(len(np.unique(dd))),
                "tickers": int(len(np.unique(tk[e]))), "block_bound": r3(block_bound(x, dd, ALPHA, SIDE)), "day_bound": r3(day_bound(x, dd, ALPHA, SIDE)),
                "drop_top3": r3(x[o_[3:]].mean()), "months_pos": f"{int((mo > 0).sum())}/{len(mo)}", "day_mean": r3(dm.mean()), "top20_removed": r3(x[keep].mean()),
                "minus_50bp": r3(x.mean() - 0.5), "raw60_mean": r3(np.nanmean(bk.R2[e])), "raw60_median": r3(np.nanmedian(bk.R2[e]))}

    def verdict(T):
        if T.get("mean") is None:
            return "NULL (too few)"
        if T["mean"] >= 0.5 and T["block_bound"] > 0 and T["median"] > 0:
            return "CONFIRMED"
        return "WEAK" if T["mean"] >= 0.19 and T["day_bound"] > 0 else "NULL (underpowered: a NULL is not a refutation)"
    for a, m in ARMS.items():
        T = contrast(m, L500); T["verdict"] = verdict(T) if MODE == "final" else f"interim (report only) — would be {verdict(T)}"
        res[a] = T; log(a, T)
        res[f"{a}_descriptive"] = {"full_universe": contrast(m, np.ones(n, bool))}
        for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
            res[f"{a}_descriptive"][f"band_{bn}"] = contrast(m & (bk.band == b), L500)
    res["descriptive_other"] = {"P89P34_out_of_zone": contrast(EVENT & ~ZONE, L500), "P89P34_p89age_4_10": contrast(EVENT & (age89 >= 4), L500),
                                "P89P34_all": contrast(EVENT, L500)}
    json.dump(res, open(f"{H}/RESULT_{MODE}.json", "w"), indent=1, default=str, ensure_ascii=False); log("done")


if __name__ == "__main__":
    main()
