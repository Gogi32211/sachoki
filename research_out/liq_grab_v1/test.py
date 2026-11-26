"""LIQ_GRAB_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/liq_grab_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
FT = SPEC["first_test_threshold"]; BAR = 0.19
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); M = bk.market_excess(); tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)
E = pd.read_parquet(f"{H}/data/events.parquet"); E["row"] = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy())
log("events joined", round(float((E.row >= 0).mean()), 4))
E = E[(E.row >= 0)]; E = E[EL[E.row.to_numpy()]].reset_index(drop=True)
row = E.row.to_numpy(); kind = E.kind.to_numpy(); key = E.key.to_numpy(); tch = E.touches.to_numpy(); SP = (E.spring | E.dl1).to_numpy()
W = {w: bk.in_window(row, a, b) for w, (a, b) in WIN.items()}; DES = W["MINE"] | W["VERIFY"]
log("eligible events", len(E), E.groupby(["kind", "key"]).size().to_dict())


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def wstat(rr):
    rr = np.asarray(rr, np.int64)
    if len(rr) < 20:
        return {"n": int(len(rr))}
    x = M[rr]; dm = pd.Series(x).groupby(D[rr]).mean()
    return {"n": int(len(rr)), "days": int(len(dm)), "tickers": int(len(np.unique(tk[rr]))), "M": r3(x.mean()), "M_daymean": r3(dm.mean()),
            "M_median": r3(np.median(x)), "raw": r3(bk.R2[rr].mean()), "raw_median": r3(np.median(bk.R2[rr])), "up": r3((bk.R2[rr] > 0).mean() * 100),
            "A2_matched": r3(np.nanmean(bk.A2[rr]))}


def diff_bound(ra, rb, alpha, iid=False, mb=20, nb=5000, seed=20261124):
    days = np.unique(np.r_[D[ra], D[rb]]); ia = np.searchsorted(days, D[ra]); ib = np.searchsorted(days, D[rb]); nd = len(days)
    sa = np.bincount(ia, M[ra], nd); wa = np.bincount(ia, minlength=nd).astype(float)
    sb = np.bincount(ib, M[rb], nd); wb = np.bincount(ib, minlength=nd).astype(float)
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        if iid:
            idx = rng.integers(0, nd, nd)
        else:
            idx = np.empty(nd, np.int64); i = 0
            while i < nd:
                st = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); idx[i:i + k] = (st + np.arange(k)) % nd; i += k
        out[b] = sa[idx].sum() / max(wa[idx].sum(), 1) - sb[idx].sum() / max(wb[idx].sum(), 1)
    return float(np.percentile(out, 100 * alpha))


def arm(mask):
    return row[mask]


A = {"grab": (kind == "grab") & key, "touch": (kind == "touch") & key}
res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
ov = float(SP[A["grab"] & W["MINE"]].mean() * 100)
res["first_test_overlap"] = {"MINE_key_grab_share_spring_or_dl1_pct": r3(ov), "STOP": bool(ov > 80)}
log("overlap Spring|D+L1 (MINE key grab) %", r3(ov))
OVSTOP = ov > 80

# ---- H1
m = A["grab"]; T = {"arm": "key grab (0 < depth <= 0.5 ATR, close > S)", "side": 1}
for w in WIN:
    T[w] = wstat(arm(m & W[w]))
ev = arm(m & DES); V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, 1, a2=bk.A2[ev]); T["v3_2004_21"] = V
mm = T["MINE"].get("M"); T["first_test"] = {"MINE_M": mm, "STOP": bool(OVSTOP or mm is None or mm < FT)}
halves = all(T[w].get("M") is not None and T[w]["M"] > 0 for w in ("MINE", "VERIFY")); bv = V["verdict"].split(" ")[0]
T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if bv == "SUPPORTED" and halves else
                "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
res["tests"]["H1"] = T; log("H1", T["verdict"], {w: T[w].get("M") for w in WIN}, "bb", V.get("block_bound"), V.get("years_sign"))

# ---- H2
ma, mb = A["grab"], A["touch"]; T = {"arm": "key grab − key touch", "side": 1}
for w in WIN:
    a_, b_ = arm(ma & W[w]), arm(mb & W[w])
    T[w] = {"A": wstat(a_), "B": wstat(b_), "delta": r3(M[a_].mean() - M[b_].mean()) if len(a_) >= 20 and len(b_) >= 20 else None}
a_, b_ = arm(ma & DES), arm(mb & DES)
dl = float(M[a_].mean() - M[b_].mean()); bb = diff_bound(a_, b_, ALPHA); db = diff_bound(a_, b_, ALPHA, iid=True)
ya = pd.Series(M[a_]).groupby(D[a_].astype("U4")).mean(); yb = pd.Series(M[b_]).groupby(D[b_].astype("U4")).mean(); yd = (ya - yb).dropna()
T["pooled_2004_21"] = {"delta": r3(dl), "block_bound": r3(bb), "day_bound": r3(db), "years_pos": f"{int((yd > 0).sum())}/{len(yd)}",
                       "A_days": int(len(np.unique(D[a_]))), "A_tickers": int(len(np.unique(tk[a_]))),
                       "B_days": int(len(np.unique(D[b_]))), "B_tickers": int(len(np.unique(tk[b_]))), "years": yd.round(3).to_dict()}
mi = T["MINE"]["delta"]; T["first_test"] = {"MINE_delta": mi, "STOP": bool(OVSTOP or mi is None or mi < FT)}
P = T["pooled_2004_21"]; halves = all(T[w]["delta"] is not None and T[w]["delta"] > 0 for w in ("MINE", "VERIFY"))
size = min(P["A_days"], P["B_days"]) >= 200 and min(P["A_tickers"], P["B_tickers"]) >= 100
T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if dl >= BAR and bb > 0 and halves and size else
                "WEAK" if dl >= BAR / 2 and db > 0 else "NULL")
res["tests"]["H2"] = T; log("H2", T["verdict"], {w: T[w]["delta"] for w in WIN}, P)

# ---- descriptive
lad = {}
for kd in ("touch", "grab", "grab_mid", "grab_deep", "breakdown"):
    for kk, km in (("key", key), ("nonkey", ~key)):
        lad[f"{kd}_{kk}"] = {"2004_21": wstat(arm(DES & (kind == kd) & km)), "HOLDOUT": wstat(arm(W["HOLDOUT"] & (kind == kd) & km))}
res["descriptive"]["depth_ladder"] = lad
log("depth ladder M 2004-21", {k: v["2004_21"].get("M") for k, v in lad.items()})
res["descriptive"]["touches_ladder_grab"] = {f"t{t}": wstat(arm(DES & (kind == "grab") & ((tch == t) if t < 4 else (tch >= 4)))) for t in (1, 2, 3, 4)}
log("touches ladder", {k: v.get("M") for k, v in res["descriptive"]["touches_ladder_grab"].items()})
res["descriptive"]["grab_not_spring_dl1"] = wstat(arm(DES & A["grab"] & ~SP))
for nm in ("grab", "touch"):
    ev = arm(A[nm] & DES); top = pd.Series(tk[ev]).value_counts().index[:20]
    res["descriptive"][nm] = {"2004_21": wstat(ev), "HOLDOUT": wstat(arm(A[nm] & W["HOLDOUT"])),
                              "bands": {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))},
                              "top20_removed": wstat(ev[~np.isin(tk[ev], top)]),
                              "years": pd.Series(M[ev]).groupby(D[ev].astype("U4")).mean().round(3).to_dict(),
                              "v3": verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, 1, a2=bk.A2[ev])}
    log(nm, res["descriptive"][nm]["2004_21"], "HOLDOUT", res["descriptive"][nm]["HOLDOUT"].get("M"),
        "bands", {b: v.get("M") for b, v in res["descriptive"][nm]["bands"].items()}, "top20-", res["descriptive"][nm]["top20_removed"].get("M"))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
