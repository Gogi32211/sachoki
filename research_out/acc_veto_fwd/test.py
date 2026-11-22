"""ACC_VETO_FWD — sealed FORWARD test (spec.json / SPEC.md). Zone + 🅰 (ACC) definitions frozen from first_test.py (= zone_accum_v1/features.py,
verified 100 % identical on the lake bars). Events from 2026-11-23 only; outcomes may be read only on/after the read dates.
usage (repo root):
  nice -n 15 backend/.venv/bin/python research_out/acc_veto_fwd/test.py <seal16> dry       # outcome-free code check (any day, 2022-26 window, counts only)
  nice -n 15 backend/.venv/bin/python research_out/acc_veto_fwd/test.py <seal16> interim   # on/after 2027-11-22 (report only)
  nice -n 15 backend/.venv/bin/python research_out/acc_veto_fwd/test.py <seal16> final     # on/after 2028-11-20 (verdict)"""
import datetime as dt, hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 2 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
MODE = sys.argv[2]; assert MODE in ("dry", "interim", "final")
SPEC = json.load(open(f"{H}/spec.json"))
if MODE != "dry":
    due = SPEC["reads"][MODE]; assert dt.date.today().isoformat() >= due, f"{MODE} read not before {due}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{RO}/zone_1m_anatomy")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
from spring_zone import zones_v2  # noqa: E402
t0_ = time.time(); log = lambda *a: print(f"[{time.time() - t0_:5.0f}s]", *a, flush=True)
LAKE_BARS = SPEC["data"]["bars"]; ALPHA = SPEC["tests"]["alpha"]; SIDE = -1


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    probe = pd.read_parquet(LAKE_BARS, columns=["d"]).d.astype(str).str[:10].max()
    lo = SPEC["events_from"] if MODE != "dry" else "2022-01-03"; hi = probe if MODE != "dry" else "2026-10-28"
    bk = Book21(first=lo, last=hi, hist=LAKE_BARS); n = bk.n; c = bk.c; h = bk.h; l = bk.l; o = bk.o; D = bk.D; idx = np.arange(n)
    starts = np.asarray(bk.starts, np.int64); ends = np.r_[starts[1:], n].astype(np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n]))
    pos = idx - starts[sid]; tk = np.asarray(bk.tk); atr = bk.atrp; av = bk.B["avg_vol_20d"].to_numpy(float)
    zid, LO, HI, Z0, ZB, ZL, ZLO, ZHI = zones_v2(h, l, c, atr, starts, ends); Z0, ZB, ZL, ZLO, ZHI = map(np.asarray, (Z0, ZB, ZL, ZLO, ZHI)); zid = np.asarray(zid)
    e200 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=200, adjust=False).mean()).to_numpy()
    K = len(Z0); typ = np.full(K, "NA", object)
    for k in range(K):                                    # frozen = zone_accum_v1/features.py lines 44-52
        z = Z0[k]
        if pos[z] < 250:
            continue
        w = h[z - 249:z + 1]; a = int(np.argmax(w)); hi_ = w[a]; dd = 1 - ZLO[k] / hi_; dlen = 249 - a; r120 = c[z] / c[z - 120] - 1; offhi = 1 - c[z] / hi_
        typ[k] = "ACC" if (c[z] < e200[z] and dd >= 0.40 and dlen >= 60) else "REACC" if (c[z] > e200[z] and r120 >= 0.20 and offhi <= 0.25) else "OTHER"
    accz = (zid >= 0) & (typ[np.maximum(zid, 0)] == "ACC"); post = np.zeros(n, bool)
    for k in np.flatnonzero((typ == "ACC") & (ZB >= 0)):
        b = ZB[k]; post[b:min(b + 11, ends[sid[b]])] = True
    ctx = accz | post
    WIN = bk.ok & bk.in_window(idx, lo, hi)
    yrs = pd.Series(D).str[:4].to_numpy(); ym = pd.Series(D).str[:7].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[bk.ok]):
        g_ = np.flatnonzero(bk.ok & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band)
    L500 = (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
    base_cell = lambda j: pd.Series(ym[j]).str.cat([pd.Series(band[j]).astype(str), pd.Series(aq[j]).astype(str), pd.Series(dvq[j]).astype(str)], sep="_").to_numpy()
    # F1 events: zone UP exits (entry next open after ZB)
    up = np.flatnonzero((ZL == 1) & (ZB >= 0)); up = up[WIN[ZB[up]]]; b_ = ZB[up]; Lz = b_ - Z0[up]
    lq = np.quantile(Lz, [1 / 3, 2 / 3]) if len(Lz) else [0, 0]
    E1 = pd.DataFrame({"j": b_, "acc": typ[up] == "ACC", "cell": pd.Series(base_cell(b_)) + "_L" + pd.Series(np.searchsorted(lq, Lz, side="right")).astype(str)})
    # F2 events: live Edge-board fire rows × code
    F = pd.read_parquet(f"{ROOT}/{SPEC['data']['edge_fires']}"); F["d"] = F.d.astype(str).str[:10]
    if MODE != "dry":
        lag = (dt.date.fromisoformat(hi) - dt.date.fromisoformat(F.d.max())).days
        assert lag <= 7, f"edge fires stale by {lag} d: rebuild first (spec data.edge_fires_refresh)"
    F = F[(F.d >= lo) & (F.d <= hi)]; j = bk.rows_of("sym", F.ticker.to_numpy(), F.d.to_numpy()); F = F.assign(j=j)[j >= 0]; F = F[WIN[F.j.to_numpy()]]
    F = F.assign(code=F.codes.str.split(" ")).explode("code"); F = F[F.code.notna() & (F.code != "")]
    E2 = pd.DataFrame({"j": F.j.to_numpy(), "acc": ctx[F.j.to_numpy()], "code": F.code.to_numpy()}); E2["cell"] = pd.Series(base_cell(E2.j.to_numpy())) + "_" + E2.code.to_numpy()
    res = {"spec": f"seal {SEAL}", "mode": MODE, "window": [lo, hi], "counts": {"F1_arm": int(E1.acc.sum()), "F1_base": int((~E1.acc).sum()),
           "F2_arm_rows": int(E2.acc.sum()), "F2_base_rows": int((~E2.acc).sum()), "F2_arm_days": int(len(np.unique(D[E2.j[E2.acc]])))}}
    log("counts", res["counts"])
    if MODE == "dry":
        json.dump(res, open(f"{H}/DRY.json", "w"), indent=1); return
    M = bk.market_excess(); R2 = bk.R2
    nxt = np.minimum(idx + 1, n - 1); runup = np.full(n, np.nan)
    for jj in np.unique(np.r_[E1.j.to_numpy(), E2.j.to_numpy()]):
        e = min(jj + 61, ends[sid[jj]]); runup[jj] = (h[jj + 1:e].max() / o[nxt[jj]] - 1) * 100 if e > jj + 1 else np.nan

    def contrast(E, sub=None):
        E = E.assign(M=M[E.j.to_numpy()]); E = E[np.isfinite(E.M)]
        if sub is not None:
            E = E[sub(E)]
        cm = E[~E.acc].groupby("cell").M.mean(); X = E[E.acc]; ref = X.cell.map(cm); k_ = ref.notna().to_numpy(); X = X[k_]; x = (X.M - ref[k_]).to_numpy()
        if len(x) < 5:
            return {"n": int(len(x))}
        jj = X.j.to_numpy(); dd = D[jj]; Mw = X.M.to_numpy(); o_ = np.argsort(Mw); md = pd.Series(x).groupby(pd.Series(dd).str[:7].to_numpy()).mean()
        return {"mean": r3(x.mean()), "median": r3(np.median(x)), "n": int(len(x)), "dropped_no_cell": int((~k_).sum()), "days": int(len(np.unique(dd))),
                "tickers": int(len(np.unique(tk[jj]))), "block_bound": r3(block_bound(x, dd, ALPHA, SIDE)) if len(x) >= 20 else None,
                "day_bound": r3(day_bound(x, dd, ALPHA, SIDE)) if len(x) >= 20 else None, "drop_worst3": r3(x[o_[3:]].mean()) if len(x) > 3 else None,
                "months_neg": f"{int((md < 0).sum())}/{len(md)}", "raw60_mean": r3(np.nanmean(R2[jj])), "raw60_median": r3(np.nanmedian(R2[jj])),
                "P_raw60_ge30": r3(100 * np.mean(R2[jj] >= 30)), "runup60_median": r3(np.nanmedian(runup[jj])),
                "base_runup60_median": r3(np.nanmedian(runup[E[~E.acc].j.to_numpy()]))}

    def verdict(T):
        if T.get("mean") is None or T["n"] < SPEC["min_n"] or T["days"] < SPEC["min_days"]:
            return "NULL (too few)"
        if T["mean"] <= -0.5 and T["block_bound"] < 0 and T["median"] < 0:
            return "CONFIRMED"
        return "WEAK" if T["mean"] <= -0.19 and T["day_bound"] < 0 else "NULL"
    for nm, E in (("F1", E1), ("F2", E2)):
        T = contrast(E); T["verdict"] = verdict(T) if MODE == "final" else f"interim (report only) — would be {verdict(T)}"
        res[nm] = T; log(nm, T)
        res[f"{nm}_descriptive"] = {f"band_{bn}": contrast(E, lambda X, b=b: band[X.j.to_numpy()] == b) for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89"))}
        res[f"{nm}_descriptive"]["liquid500"] = contrast(E, lambda X: L500[X.j.to_numpy()])
    json.dump(res, open(f"{H}/RESULT_{MODE}.json", "w"), indent=1, default=str, ensure_ascii=False); log("done")


if __name__ == "__main__":
    main()
