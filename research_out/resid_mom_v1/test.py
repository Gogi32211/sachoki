"""RESID_MOM_V1 — sealed test. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/resid_mom_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)
# descriptive long holds: open t+1 → close t+H, minus same-day mean of eligible bars
LH = {}
for Hh in (120, 250):
    i = np.arange(n); okh = bk.ok & (i + Hh < bk.ends_of)
    r = np.full(n, np.nan); j = np.flatnonzero(okh); r[j] = (bk.c[j + Hh] / bk.o[j + 1] - 1) * 100
    s = pd.Series(r[okh]).groupby(D[okh]).mean(); LH[Hh] = r - s.reindex(D).to_numpy()
log("long holds ready")
R = pd.read_parquet(f"{H}/data/rm.parquet")
R["r"] = bk.rows_of("ticker", R.ticker.to_numpy(), R.d.astype(str).to_numpy())
R = R[R.r >= 0]; R = R[EL[R.r.to_numpy()]].drop_duplicates("r").reset_index(drop=True)
# RS from the lake (ticker chain, d)
LB = pd.read_parquet(f"{LAKE}/bars_1d.parquet", columns=["ticker", "d"]); rs = np.load(f"{LAKE}/atoms/dense/C:rs.npy", mmap_mode="r")
li = pd.MultiIndex.from_frame(LB.astype({"d": str})).get_indexer(pd.MultiIndex.from_frame(R[["ticker", "d"]].astype({"d": str})))
R["rs"] = np.where(li >= 0, np.asarray(rs)[np.maximum(li, 0)], -1); del LB
log("rows", len(R), "rs known", round(float((R.rs >= 0).mean()), 3), "rs intact", round(float((R.rs == 1).mean()), 3))
r = R.r.to_numpy(); ME = M[r]; DE = D[r]; TE = tk[r]
YR = np.array([int(x[:4]) for x in D], np.int16)
ix = np.flatnonzero(EL); AQ = np.full(n, -1); AQ[ix] = bk.aq(ix)
BASECELL = ((YR.astype(np.int64) * 3 + bk.band) * 5 + AQ)[r]
EW = {}
for w, (a, b) in WIN.items():
    m = np.zeros(n, bool); m[ix[bk.in_window(ix, a, b)]] = True; EW[w] = m[r]
EDES = EW["MINE"] | EW["VERIFY"]
r3 = lambda x: None if x is None or not np.isfinite(x) else round(float(x), 3)


def q(col, by, k):
    return np.minimum((R.groupby(by)[col].rank(pct=True) * k).astype(int), k - 1).to_numpy()


def wstat(k, val=None):
    k = np.asarray(k, bool); x = (ME if val is None else val)[k]; x = x[np.isfinite(x)]
    if len(x) < 20:
        return {"n": int(len(x))}
    out = {"n": int(len(x)), "days": int(len(np.unique(DE[k]))), "tickers": int(len(np.unique(TE[k]))), "M": r3(x.mean()), "M_median": r3(np.median(x))}
    if val is None:
        out |= {"raw": r3(bk.R2[r][k].mean()), "up": r3((bk.R2[r][k] > 0).mean() * 100)}
    return out


def contrast(val, ev, ctl, cell):
    okc = ctl & np.isfinite(val); oke = ev & np.isfinite(val)
    cm = pd.Series(val[okc]).groupby(cell[okc]).mean()
    mu = cm.reindex(cell[oke]).to_numpy(); k = np.isfinite(mu); idx = np.flatnonzero(oke)[k]
    return idx, val[idx] - mu[k], int((~k).sum())


def run(nm, verdict=True):
    RMc, RAWc = f"RM{nm}", f"raw{nm}"
    v = np.isfinite(R[RMc].to_numpy()) & np.isfinite(R[RAWc].to_numpy())
    rmq5 = q(RMc, "d", 5); rawq5 = q(RAWc, "d", 5)
    t_in_raw = q(RMc, [R.d, rawq5], 3)
    t_in_rs = np.full(len(R), -1); rsk = (R.rs == 1).to_numpy()
    t_in_rs[rsk] = np.minimum((R[rsk].groupby("d")[RMc].rank(pct=True) * 3).astype(int), 2).to_numpy()
    cell = BASECELL * 5 + rawq5
    res = {}
    # H1
    T = {w: wstat(v & (rmq5 == 4) & EW[w]) for w in WIN}
    T["bottom_quintile"] = {w: wstat(v & (rmq5 == 0) & EW[w]).get("M") for w in WIN}
    T["raw_top_quintile"] = {w: wstat(v & (rawq5 == 4) & EW[w]).get("M") for w in WIN}
    T["hold120"] = {w: wstat(v & (rmq5 == 4) & EW[w], LH[120][r]).get("M") for w in WIN}
    T["hold250"] = {w: wstat(v & (rmq5 == 4) & EW[w], LH[250][r]).get("M") for w in WIN}
    T["raw_top_hold250"] = {w: wstat(v & (rawq5 == 4) & EW[w], LH[250][r]).get("M") for w in WIN}
    if verdict:
        ev = v & (rmq5 == 4) & EDES
        V = verdict_v3(bk.R2[r][ev], ME[ev], DE[ev], TE[ev], ALPHA, +1, a2=bk.A2[r][ev]); T["v3_2004_21"] = V
        stop = (T["MINE"].get("M") or -9) < SPEC["first_test"]["mine_min"]; bv = V["verdict"].split(" ")[0]
        T["first_test"] = {"MINE_M": T["MINE"].get("M"), "STOP": bool(stop)}
        T["verdict"] = ("NULL (first-test STOP)" if stop else "SUPPORTED" if bv == "SUPPORTED" and all((T[w].get("M") or -9) > 0 for w in WIN)
                        else "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
        T["bands"] = {bn: wstat(ev & (bk.band[r] == b)) for b, bn in enumerate(("<21", "21-89", ">=89"))}
        top = pd.Series(TE[ev]).value_counts().index[:20]; T["top20_removed"] = wstat(ev & ~np.isin(TE, top))
        T["years"] = pd.Series(ME[v & (rmq5 == 4)]).groupby(DE[v & (rmq5 == 4)].astype("U4")).mean().round(3).to_dict()
    res["H1"] = T
    # H2 / H3
    for h, ter, extra in (("H2", t_in_raw, np.ones(len(R), bool)), ("H3", t_in_rs, rsk)):
        hi_, lo_ = v & extra & (ter == 2), v & extra & (ter == 0)
        T = {}
        for w in WIN:
            _, x, dr = contrast(ME, hi_ & EW[w], lo_ & EW[w], cell); T[w] = {"delta": r3(x.mean()) if len(x) else None, "n": int(len(x)), "dropped": dr}
            for Hh in (120, 250):
                _, x2, _ = contrast(LH[Hh][r], hi_ & EW[w], lo_ & EW[w], cell); T[w][f"delta_hold{Hh}"] = r3(x2.mean()) if len(x2) else None
        i2, x2, dr = contrast(ME, hi_ & EDES, lo_ & EDES, cell)
        T["pooled"] = {"delta": r3(x2.mean()), "n": int(len(x2)), "days": int(len(np.unique(DE[i2]))), "tickers": int(len(np.unique(TE[i2]))), "dropped": dr}
        if verdict:
            T["pooled"] |= {"block_bound": r3(block_bound(x2, DE[i2], ALPHA, +1)), "day_bound": r3(day_bound(x2, DE[i2], ALPHA, +1)),
                            "years_pos": f"{int((pd.Series(x2).groupby(DE[i2].astype('U4')).mean() > 0).sum())}/{len(np.unique(DE[i2].astype('U4')))}"}
            p = T["pooled"]; stop = (T["MINE"]["delta"] if T["MINE"]["delta"] is not None else -9) < SPEC["first_test"]["mine_min"]
            T["first_test"] = {"MINE_delta": T["MINE"]["delta"], "STOP": bool(stop)}
            T["verdict"] = ("NULL (first-test STOP)" if stop else "SUPPORTED" if p["delta"] >= 0.19 and p["block_bound"] > 0 and all((T[w]["delta"] or -9) > 0 for w in WIN)
                            else "WEAK" if p["delta"] > 0 and p["day_bound"] > 0 else "NULL")
            top = pd.Series(TE[i2]).value_counts().index[:20]; T["top20_removed_delta"] = r3(x2[~np.isin(TE[i2], top)].mean())
        res[h] = T
    return res


out = {"spec": f"seal {SEAL}", "tests": run("12"), "descriptive": {}}
for h in ("H1", "H2", "H3"):
    T = out["tests"][h]
    log(h, T["verdict"], {w: (T[w].get("M") if h == "H1" else T[w]["delta"]) for w in WIN}, T.get("pooled") or {k: T["v3_2004_21"].get(k) for k in ("mkt_mean", "block_bound", "years_sign")})
    if h == "H1":
        log("   bottom q", T["bottom_quintile"], "raw top q", T["raw_top_quintile"], "hold120", T["hold120"], "hold250", T["hold250"], "raw top hold250", T["raw_top_hold250"])
    else:
        log("   hold120/250", {w: (T[w]["delta_hold120"], T[w]["delta_hold250"]) for w in WIN}, "top20rm", T["top20_removed_delta"])
for nm in ("6", "3"):
    d = run(nm, verdict=False)
    out["descriptive"][f"RM{nm}"] = {"H1": {w: d["H1"][w].get("M") for w in WIN}, "H2": {w: d["H2"][w]["delta"] for w in WIN}, "H3": {w: d["H3"][w]["delta"] for w in WIN}}
    log(f"RM{nm}", out["descriptive"][f"RM{nm}"])
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in out["tests"].items()})
