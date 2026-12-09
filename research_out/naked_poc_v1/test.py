"""NAKED_POC_V1 — sealed test. usage (repo root): nice -n 10 backend/.venv/bin/python research_out/naked_poc_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = SPEC["tests"]["alpha"]
WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
bk = Book21(first="2004-01-02", last="2026-10-28"); M = bk.market_excess(); D = bk.D; tk = bk.tk; A2 = bk.A2; R2 = bk.R2
DIST = json.load(open(f"{H}/data/distinct.json"))

E = pd.read_parquet(f"{H}/data/events.parquet")
E = E[bk.ok[E.row.to_numpy()] & np.isfinite(M[E.row.to_numpy()])].reset_index(drop=True)
log("event rows (liquid-500, ok, M known)", len(E))


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def st(rr):
    if len(rr) < 20:
        return {"n": int(len(rr))}
    return {"n": int(len(rr)), "days": int(len(np.unique(D[rr]))), "tickers": int(len(np.unique(tk[rr]))), "raw": r3(R2[rr].mean()),
            "M": r3(M[rr].mean()), "M_median": r3(np.median(M[rr])), "A2": r3(np.nanmean(A2[rr])), "up": r3((R2[rr] > 0).mean() * 100)}


def dbound(ra, rb, iid=False, mb=20, nb=5000, seed=20261124):
    days = np.unique(np.r_[D[ra], D[rb]]); ia = np.searchsorted(days, D[ra]); ib = np.searchsorted(days, D[rb]); nd = len(days)
    sa = np.bincount(ia, M[ra], nd); wa = np.bincount(ia, minlength=nd).astype(float); sb = np.bincount(ib, M[rb], nd); wb = np.bincount(ib, minlength=nd).astype(float)
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        if iid:
            idx = rng.integers(0, nd, nd)
        else:
            idx = np.empty(nd, np.int64); i = 0
            while i < nd:
                s0 = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); idx[i:i + k] = (s0 + np.arange(k)) % nd; i += k
        out[b] = sa[idx].sum() / max(wa[idx].sum(), 1) - sb[idx].sum() / max(wb[idx].sum(), 1)
    return out


def delta(ra, rb):
    return r3(M[ra].mean() - M[rb].mean()) if len(ra) >= 20 and len(rb) >= 20 else None


ERAS = [("2004-07", "2004", "2007"), ("2008-12", "2008", "2012"), ("2013-17", "2013", "2017"), ("2018-21", "2018", "2021"), ("2022-26", "2022", "2026")]
TESTS = {"H1": ("1d", "above", +1), "H2": ("1w", "above", +1), "H3": ("1d", "below", -1)}
res = {"spec": f"seal {SEAL}", "events": int(len(E)), "distinct": DIST, "tests": {}, "descriptive": {}}

for h, (tf, side, sg) in TESTS.items():
    x = E[(E.tf == tf) & (E.side == side)].reset_index(drop=True)
    row = x.row.to_numpy(); W = {w: bk.in_window(row, a, b) for w, (a, b) in WIN.items()}
    arm = x.n_poc.to_numpy() > 0; con = (x.n_mid.to_numpy() > 0) & ~arm
    T = {"tf": tf, "side": side, "claimed": "+" if sg > 0 else "−"}
    for w in WIN:
        a_, b_ = row[arm & W[w]], row[con & W[w]]
        T[w] = {"arm": st(a_), "contrast": st(b_), "delta": delta(a_, b_),
                "delta_A2": r3(np.nanmean(A2[a_]) - np.nanmean(A2[b_])) if len(a_) and len(b_) else None}
    md = T["MINE"]["delta"]; mdays = T["MINE"]["arm"].get("days", 0); dsh = DIST[tf]["distinct_share"]
    why = []
    if md is None or sg * md < 0.25:
        why.append("MINE Δ " + ("< +0.25" if sg > 0 else "> −0.25"))
    if dsh < 0.20:
        why.append("distinct share < 0.20")
    if mdays < 200:
        why.append("arm < 200 days in MINE")
    T["distinct_share"] = dsh
    T["STOP"] = bool(why); T["STOP_reason"] = " · ".join(why)
    a_, b_ = row[arm & W["VERIFY"]], row[con & W["VERIFY"]]
    dv = float(M[a_].mean() - M[b_].mean()); armM = float(M[a_].mean())
    bb_d = dbound(a_, b_); bi_d = dbound(a_, b_, iid=True)
    if sg > 0:
        bb = float(np.percentile(bb_d, 100 * ALPHA)); bi = float(np.percentile(bi_d, 100 * ALPHA))
        beyond_b, beyond_i = bb > 0, bi > 0
    else:
        bb = float(np.percentile(bb_d, 100 * (1 - ALPHA))); bi = float(np.percentile(bi_d, 100 * (1 - ALPHA)))
        beyond_b, beyond_i = bb < 0, bi < 0
    size = len(np.unique(D[a_])) >= 200 and len(np.unique(tk[a_])) >= 100
    T.update({"VERIFY_delta": r3(dv), "VERIFY_arm_M": r3(armM), "block_bound": r3(bb), "iid_bound": r3(bi), "size_ok": bool(size)})
    T["verdict"] = ("NULL (first-test STOP: " + T["STOP_reason"] + ")" if T["STOP"] else
                    "SUPPORTED" if sg * dv >= 0.19 and beyond_b and sg * armM > 0 and size else
                    "WEAK" if sg * dv >= 0.095 and beyond_i else "NULL")
    hd = T["HOLDOUT"]["delta"]
    T["HOLDOUT_same_side"] = None if hd is None else bool(sg * hd > 0)
    # ── descriptive
    allw = W["MINE"] | W["VERIFY"] | W["HOLDOUT"]; dec = W["MINE"] | W["VERIFY"]
    ra, rb = row[allw & arm], row[allw & con]
    ya = pd.Series(M[ra]).groupby(D[ra].astype("U4")).mean(); yb = pd.Series(M[rb]).groupby(D[rb].astype("U4")).mean()
    T["years"] = {y: r3(v) for y, v in (ya - yb).dropna().items()}
    T["years_claimed_side"] = f"{int(sum(sg * v > 0 for v in T['years'].values() if v is not None))}/{len(T['years'])}"
    T["eras"] = {}
    for en, lo, hi in ERAS:
        ea = ra[(D[ra].astype("U4") >= lo) & (D[ra].astype("U4") <= hi)]; eb = rb[(D[rb].astype("U4") >= lo) & (D[rb].astype("U4") <= hi)]
        dd = delta(ea, eb); T["eras"][en] = {"delta": dd, "arm_M": st(ea).get("M"), "n_arm": int(len(ea)), "n_con": int(len(eb))}
    T["bands"] = {bn: {"delta": delta(row[dec & arm & (bk.band[row] == b)], row[dec & con & (bk.band[row] == b)]),
                       "n_arm": int((dec & arm & (bk.band[row] == b)).sum())} for b, bn in enumerate(("<21", "21-89", ">=89"))}
    q = bk.aq(row)
    T["atr_quintiles"] = {f"q{k}": delta(row[dec & arm & (q == k)], row[dec & con & (q == k)]) for k in range(5)}
    T["atr_matched_delta"] = r3(np.nanmean([v for v in T["atr_quintiles"].values() if v is not None]))
    if tf == "1d":
        ag = x.age_poc.to_numpy(); buckets = (("5-10", (ag >= 5) & (ag <= 10)), ("11-30", (ag >= 11) & (ag <= 30)),
                                              ("31-90", (ag >= 31) & (ag <= 90)), ("91-250", (ag >= 91) & (ag <= 250)))
    else:
        ag = x.agew_poc.to_numpy(); buckets = (("2-4w", (ag >= 2) & (ag <= 4)), ("5-12w", (ag >= 5) & (ag <= 12)), ("13-52w", (ag >= 13) & (ag <= 52)))
    T["by_age"] = {k: {"delta": delta(row[dec & arm & m], row[dec & con]), "n": int((dec & arm & m).sum())} for k, m in buckets}
    hp = x.held_poc.to_numpy()
    T["held_vs_broke"] = {"held": delta(row[dec & arm & hp], row[dec & con]), "broke": delta(row[dec & arm & ~hp], row[dec & con]),
                          "held_share": r3(hp[dec & arm].mean())}
    fr = x.frac_poc.to_numpy(); cut = np.nanpercentile(fr[dec & arm], [33.3, 66.7])
    T["by_poc_mid_distance"] = {k: delta(row[dec & arm & m], row[dec & con]) for k, m in
                                (("near", fr <= cut[0]), ("mid", (fr > cut[0]) & (fr <= cut[1])), ("far", fr > cut[1]))}
    T["multi_poc_same_day"] = delta(row[dec & arm & (x.n_poc.to_numpy() >= 2)], row[dec & con])
    top = pd.Series(tk[row[dec & arm]]).value_counts().index[:20].to_numpy(); keep = ~np.isin(tk[row], top)
    T["drop_top20_arm_tickers"] = delta(row[dec & arm & keep], row[dec & con & keep])
    res["tests"][h] = T
    log(h, tf, side, {k: T[k] for k in ("STOP", "STOP_reason", "VERIFY_delta", "VERIFY_arm_M", "block_bound", "iid_bound", "verdict")},
        "MINE", T["MINE"]["delta"], "HOLDOUT", T["HOLDOUT"]["delta"])

# all touch days vs the market (both kinds), per tf × side
for tf, side in (("1d", "above"), ("1w", "above"), ("1d", "below"), ("1w", "below")):
    x = E[(E.tf == tf) & (E.side == side)]; row = x.row.to_numpy()
    res["descriptive"][f"all_touch_days_{tf}_{side}_vs_market"] = {w: st(row[bk.in_window(row, a, b)]) for w, (a, b) in WIN.items()}

# revisit ('magnet') rate — no outcome: of distinct levels still naked at the age floor, the share first-touched within the next
# 60 sessions (1D) / 12 weeks (1W), POC vs MID; only sources with enough room left in the chain
L = pd.read_parquet(f"{H}/data/levels.parquet", columns=["tf", "kind", "side", "age", "age_w", "room", "src_d"])
rv = {}
for tf in ("1d", "1w"):
    z = L[(L.tf == tf) & (L.side != 0)]
    if tf == "1d":
        z = z[((z.age == -1) | (z.age >= 5)) & (z.room >= 65)]; hit = (z.age >= 5) & (z.age <= 65)
    else:
        z = z[((z.age_w == -1) | (z.age_w >= 2)) & (z.room >= 80)]; hit = (z.age_w >= 2) & (z.age_w <= 14)
    rv[tf] = {f"{k}_{s}": r3(hit[(z.kind == k) & (z.side == s)].mean()) for k in ("POC", "MID") for s in (1, -1)}
    rv[tf]["n"] = int(len(z))
res["descriptive"]["revisit_rate"] = rv
log("revisit", rv)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: res["tests"][h]["verdict"] for h in res["tests"]})
