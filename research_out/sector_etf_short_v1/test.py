"""SECTOR_ETF_SHORT_V1 — sealed test. usage (repo root): backend/.venv/bin/python research_out/sector_etf_short_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import trail_v2_short  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; BAR = SPEC["bar_numbers"]; S = 0.0015; CARRY = 0.005 + 0.02
SECT = set(SPEC["data"]["etfs_sector"])

B = pd.read_parquet(f"{H}/data/bars.parquet").sort_values(["sym", "i"]).reset_index(drop=True)
E = pd.read_parquet(f"{H}/data/events.parquet")
n = len(B); start = B.groupby("sym").i.transform("size").to_numpy(); ends_of = (np.arange(n) - B.i.to_numpy() + start).astype(np.int64)
D = B.d.to_numpy(); sym = B.sym.to_numpy()
o, h, l, c, atrp = (B[k].to_numpy(float) for k in ("o", "h", "l", "c", "atrp"))
ok = B.ok.to_numpy() & (np.arange(n) + 61 < ends_of)
el = np.flatnonzero(ok)
r, xb = trail_v2_short(o, h, l, c, atrp, el.astype(np.int64), ends_of, S)
days = (pd.to_datetime(pd.Series(D[np.maximum(xb, 0)])) - pd.to_datetime(pd.Series(D[el]))).dt.days.to_numpy()
RS = np.full(n, np.nan); RS[el] = (r - CARRY * np.maximum(days, 1) / 365.0) * 100
hend = np.where(ok, D[np.minimum(np.arange(n) + 61, ends_of - 1)], "")
Wb = {w: ok & (D >= a) & (hend <= b) & np.isfinite(RS) for w, (a, b) in WIN.items()}
key = dict(zip(zip(B.sym, B.i), range(n))); E["row"] = [key[(s, i)] for s, i in zip(E.sym, E.i)]
log("bars", n, "eligible", int(ok.sum()), {w: int(v.sum()) for w, v in Wb.items()})
spy_days = np.unique(D[B.sym.isin(["XLK"]).to_numpy()])            # XLK trades every SPY day 2003-26 = the trading calendar


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def st(v, rows=None):
    v = np.asarray(v, float); v = v[np.isfinite(v)]
    if len(v) == 0:
        return {"n": 0}
    out = {"n": int(len(v)), "mean": r3(v.mean()), "median": r3(np.median(v)), "hit": r3((v > 0).mean() * 100)}
    if rows is not None:
        out["days"] = int(len(np.unique(D[rows]))); out["etfs"] = int(len(np.unique(sym[rows])))
    return out


def boot(vals, dts, cal, iid=False, mb=20, nb=5000, seed=20261124):
    ix = np.searchsorted(cal, dts); nd = len(cal)
    s = np.bincount(ix, vals, nd); w = np.bincount(ix, minlength=nd).astype(float)
    if iid:
        ev = np.flatnonzero(w > 0); s, w, nd = s[ev], w[ev], len(ev)
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        if iid:
            idx = rng.integers(0, nd, nd)
        else:
            idx = np.empty(nd, np.int64); i = 0
            while i < nd:
                s0 = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); idx[i:i + k] = (s0 + np.arange(k)) % nd; i += k
        out[b] = s[idx].sum() / max(w[idx].sum(), 1)
    return out


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
DEC = Wb["MINE"] | Wb["VERIFY"]
cal = spy_days[(spy_days >= WIN["MINE"][0]) & (spy_days <= WIN["VERIFY"][1])]
for arm in ("S1", "S2", "S3"):
    ar = np.unique(E[E.arm == arm].row.to_numpy()); isarm = np.zeros(n, bool); isarm[ar] = True
    T = {"rule": SPEC["tests"][arm]}
    dl = np.full(n, np.nan)
    for w in WIN:
        bm = pd.Series(RS[Wb[w] & ~isarm]).groupby(sym[Wb[w] & ~isarm]).mean()
        a_ = ar[Wb[w][ar]]; dl[a_] = RS[a_] - bm.reindex(sym[a_]).to_numpy()
        T[w] = {"arm": st(RS[a_], a_), "base": st(RS[Wb[w] & ~isarm]), "delta": r3(np.nanmean(dl[a_])) if len(a_) else None}
    T["first_test_MINE"] = T["MINE"]["arm"].get("mean"); T["STOP"] = bool(not (T["first_test_MINE"] is not None and T["first_test_MINE"] >= BAR["first_test"]))
    a_ = ar[DEC[ar]]; v = RS[a_]; dv = dl[a_]
    T["mean"] = r3(v.mean()); T["median"] = r3(np.median(v)); T["delta"] = r3(np.nanmean(dv))
    T["block_bound"] = r3(np.percentile(boot(v, D[a_], cal), 100 * ALPHA))
    fd = np.isfinite(dv); T["delta_block_bound"] = r3(np.percentile(boot(dv[fd], D[a_][fd], cal), 100 * ALPHA))
    T["day_bound"] = r3(np.percentile(boot(v, D[a_], cal, iid=True), 100 * ALPHA))
    yr = pd.Series(v).groupby(D[a_].astype("U4")); ym = yr.mean(); ys = yr.sum()
    T["yearly"] = {k: [r3(ym[k]), int(yr.size()[k])] for k in ym.index}; T["years_pos"] = int((ym > 0).sum()); T["years_n"] = int(len(ym))
    ps = ys[ys > 0]; T["max_year_share"] = r3(ps.max() / ps.sum()) if len(ps) else None
    es = pd.Series(v).groupby(sym[a_]).sum(); pe = es[es > 0]
    T["etfs"] = int(len(es)); T["max_etf_share"] = r3(pe.max() / pe.sum()) if len(pe) else None
    T["per_etf"] = {k: [r3(m), int(nn)] for k, m, nn in zip(es.index, pd.Series(v).groupby(sym[a_]).mean(), pd.Series(v).groupby(sym[a_]).size())}
    T["days"] = int(len(np.unique(D[a_])))
    sup = (not T["STOP"]) and T["mean"] >= BAR["mean"] and T["block_bound"] > 0 and T["delta_block_bound"] > 0 and \
        (T["MINE"]["arm"].get("mean") or -1) > 0 and (T["VERIFY"]["arm"].get("mean") or -1) > 0 and T["years_pos"] >= BAR["years"] and \
        (T["max_year_share"] or 1) <= BAR["max_year_share"] and T["etfs"] >= BAR["etfs"] and (T["max_etf_share"] or 1) <= BAR["max_etf_share"]
    weak = (not T["STOP"]) and T["mean"] >= BAR["weak_mean"] and T["day_bound"] > 0
    T["verdict"] = "NULL (first-test STOP)" if T["STOP"] else "SUPPORTED" if sup else "WEAK" if weak else "NULL"
    # descriptive
    sec = np.isin(sym[a_], list(SECT))
    T["sector_vs_industry"] = {"sector": st(v[sec]), "industry": st(v[~sec])}
    no08 = ~((D[a_] >= "2008-01-01") & (D[a_] <= "2009-06-30")); T["without_2008"] = st(v[no08])
    if arm == "S3":
        sd = B.spy_dn.to_numpy()
        T["base_same_etf_spy_down"] = {w: st(RS[Wb[w] & ~isarm & sd]) for w in WIN}
    res["tests"][arm] = T
    log(arm, "MINE", T["MINE"]["arm"], "VERIFY", T["VERIFY"]["arm"], "HOLDOUT", T["HOLDOUT"]["arm"])
    log("   pooled", T["mean"], "med", T["median"], "block", T["block_bound"], "day", T["day_bound"], "delta", T["delta"], "Δblock", T["delta_block_bound"],
        "deltas", {w: T[w]["delta"] for w in WIN}, f"years {T['years_pos']}/{T['years_n']}", "yshare", T["max_year_share"],
        "etfs", T["etfs"], "eshare", T["max_etf_share"], "→", T["verdict"])
    log("   sector/industry", T["sector_vs_industry"], "no-2008", T["without_2008"])
    log("   yearly", T["yearly"])
res["descriptive"]["all_etf_days"] = {w: st(RS[Wb[w]]) for w in WIN}
res["descriptive"]["SPY_short_hint"] = "SPY is not in the bar frame; all-ETF-days short is the market short proxy"
res["descriptive"]["per_etf_all_days"] = {w: {k: r3(m) for k, m in pd.Series(RS[Wb[w]]).groupby(sym[Wb[w]]).mean().items()} for w in WIN}
log("all ETF days short", res["descriptive"]["all_etf_days"])
v = [res["tests"][a]["verdict"] for a in ("S1", "S2", "S3")]
res["verdict"] = f"{sum(x == 'SUPPORTED' for x in v)}/3 SUPPORTED · " + " · ".join(f"{a} {x}" for a, x in zip(("S1", "S2", "S3"), v))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", res["verdict"])
