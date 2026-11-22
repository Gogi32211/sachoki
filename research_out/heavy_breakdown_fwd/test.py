"""HEAVY_BREAKDOWN_FWD — sealed FORWARD test of ZONE_HEAVY_BREAKDOWN_V1 H1 (seal deea518224982d4f; definitions / cells copied from its test.py).
usage (repo root):
  nice -n 15 backend/.venv/bin/python research_out/heavy_breakdown_fwd/test.py <seal16> dry       # outcome-free counts (2022-26)
  nice -n 15 backend/.venv/bin/python research_out/heavy_breakdown_fwd/test.py <seal16> interim   # on/after 2027-11-22 (report only)
  nice -n 15 backend/.venv/bin/python research_out/heavy_breakdown_fwd/test.py <seal16> final     # on/after 2029-11-19 (verdict)"""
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
LAKE = SPEC["data"]["bars"]; ST = SPEC["data"]["store"]; ALPHA = SPEC["tests"]["alpha"]; SIDE = -1


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def main():
    probe = pd.read_parquet(LAKE, columns=["d"]).d.astype(str).str[:10].max()
    lo = SPEC["events_from"] if MODE != "dry" else "2022-01-03"; hi = probe if MODE != "dry" else "2026-10-28"
    bk = Book21(first="2004-01-02", last=hi, hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); tk = np.asarray(bk.tk); c = bk.c
    av = bk.B["avg_vol_20d"].to_numpy(float); v = bk.B["volume"].to_numpy(float); starts = np.asarray(bk.starts); avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan
    yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
    for yy in np.unique(yrs[bk.ok]):
        g_ = np.flatnonzero(bk.ok & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
    aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); L500 = (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
    Z = pd.read_parquet(f"{ST}/zones.parquet", columns=["tk", "zlo", "zhi", "ztype", "zb_d", "zl"])
    if MODE != "dry":
        assert pd.read_parquet(f"{ST}/daily.parquet", columns=["d"]).d.max() >= hi, "zone store older than the lake: rebuild zone_pcross_store first"
    Z = Z[(Z.zl == -1) & Z.zb_d.notna()].copy(); Z["zb_d"] = Z.zb_d.astype(str)
    b = bk.rows_of("ticker", Z.tk.to_numpy(), Z.zb_d.to_numpy()); Z = Z.assign(b=b)[b >= 0].copy(); b = Z.b.to_numpy()
    Z["vrel"] = v[b] / avp[b]; Z["yr"] = yrs[b]; bw = ((Z.zhi - Z.zlo) / c[b]).to_numpy()
    Z["bw"] = pd.Series(bw).groupby(Z.yr.to_numpy()).transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=False)).to_numpy()
    Z["cell"] = Z.yr + "_" + pd.Series(dvq[b]).astype(str).to_numpy() + "_" + pd.Series(aq[b]).astype(str).to_numpy() + "_" + pd.Series(band[b]).astype(str).to_numpy() + "_" + Z.bw.astype(str) + "_" + Z.ztype.astype(str)
    Z["HEAVY"] = Z.vrel >= 2.5; Z["LIGHT"] = Z.vrel < 1.0; Z["d"] = D[b]; Z["tkr"] = tk[b]
    WIN = bk.in_window(b, lo, hi) & bk.ok[b]; Z = Z[WIN].copy()
    res = {"spec": f"seal {SEAL}", "mode": MODE, "window": [lo, hi],
           "counts": {u: {"HEAVY": int((Z.HEAVY & m).sum()), "LIGHT": int((Z.LIGHT & m).sum())} for u, m in (("liquid500", L500[Z.b.to_numpy()]), ("all", np.ones(len(Z), bool)))}}
    log("counts", res["counts"])
    if MODE == "dry":
        json.dump(res, open(f"{H}/DRY.json", "w"), indent=1); return
    M = bk.market_excess(); Z["M"] = M[Z.b.to_numpy()]

    def h1(U):
        U = U[np.isfinite(U.M)].copy(); U["x"] = U.M - U.groupby("cell").M.transform("mean"); Hh, Ll = U[U.HEAVY], U[U.LIGHT]
        if len(Hh) < 20 or len(Ll) < 20:
            return {"n_heavy": int(len(Hh)), "n_light": int(len(Ll))}
        N = len(Hh) + len(Ll); y = np.r_[Hh.x.to_numpy() * N / len(Hh), -Ll.x.to_numpy() * N / len(Ll)]; dd = np.r_[Hh.d.to_numpy(), Ll.d.to_numpy()]
        mo = (Hh.groupby(Hh.d.str[:7]).x.mean() - Ll.groupby(Ll.d.str[:7]).x.mean()).dropna()
        return {"diff": r3(Hh.x.mean() - Ll.x.mean()), "heavy_x": r3(Hh.x.mean()), "light_x": r3(Ll.x.mean()), "median_diff": r3(Hh.x.median() - Ll.x.median()),
                "n_heavy": int(len(Hh)), "n_light": int(len(Ll)), "days": int(len(np.unique(dd))), "block_bound": r3(block_bound(y, dd, ALPHA, SIDE)),
                "day_bound": r3(day_bound(y, dd, ALPHA, SIDE)), "months_neg": f"{int((mo < 0).sum())}/{len(mo)}"}
    T = h1(Z[L500[Z.b.to_numpy()]])
    if T.get("diff") is None:
        v_ = "NULL (too few)"
    elif T["diff"] <= -0.5 and T["block_bound"] < 0 and T["median_diff"] < 0:
        v_ = "CONFIRMED"
    elif T["diff"] <= -0.19 and T["day_bound"] < 0:
        v_ = "WEAK"
    else:
        v_ = "NULL (underpowered: a NULL is not a refutation)"
    T["verdict"] = v_ if MODE == "final" else f"interim (report only) — would be {v_}"
    res["H1"] = T; res["H1_full_universe"] = h1(Z); log("H1", T)
    json.dump(res, open(f"{H}/RESULT_{MODE}.json", "w"), indent=1, default=str)


if __name__ == "__main__":
    main()
