"""LIQ_GRAB_BOS_V1 — sealed test. usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/liq_grab_bos_v1/test.py <seal16>"""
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


def load(path, filt):
    E = pd.read_parquet(path); E = E[filt(E)]
    r = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy()); E = E.assign(row=r)
    E = E[(E.row >= 0)]; return E[EL[E.row.to_numpy()]].reset_index(drop=True)


C = load(f"{H}/data/events.parquet", lambda e: e.index >= 0)
P = load(f"{RO}/liq_grab_v1/data/events.parquet", lambda e: (e.kind == "grab") & e.key)
log("confirmed", C.groupby("src").size().to_dict(), "plain grab", len(P))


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


def win(rows):
    return {w: bk.in_window(rows, a, b) for w, (a, b) in WIN.items()}


ra_all = C.row.to_numpy()[(C.src == "grab").to_numpy()]; rt_all = C.row.to_numpy()[(C.src == "touch").to_numpy()]; rb_all = P.row.to_numpy()
Wa, Wb, Wt = win(ra_all), win(rb_all), win(rt_all)
res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
T = {"arm": "confirmed key grab − plain key grab", "side": 1}
for w in WIN:
    a_, b_ = ra_all[Wa[w]], rb_all[Wb[w]]
    T[w] = {"A": wstat(a_), "B": wstat(b_), "delta": r3(M[a_].mean() - M[b_].mean()) if len(a_) >= 20 and len(b_) >= 20 else None}
a_, b_ = ra_all[Wa["MINE"] | Wa["VERIFY"]], rb_all[Wb["MINE"] | Wb["VERIFY"]]
dl = float(M[a_].mean() - M[b_].mean()); bb = diff_bound(a_, b_, ALPHA); db = diff_bound(a_, b_, ALPHA, iid=True)
ya = pd.Series(M[a_]).groupby(D[a_].astype("U4")).mean(); yb = pd.Series(M[b_]).groupby(D[b_].astype("U4")).mean(); yd = (ya - yb).dropna()
T["pooled_2004_21"] = {"delta": r3(dl), "block_bound": r3(bb), "day_bound": r3(db), "years_pos": f"{int((yd > 0).sum())}/{len(yd)}",
                       "A_days": int(len(np.unique(D[a_]))), "A_tickers": int(len(np.unique(tk[a_]))), "years": yd.round(3).to_dict()}
mi = T["MINE"]["delta"]; T["first_test"] = {"MINE_delta": mi, "STOP": bool(mi is None or mi < FT)}
Pp = T["pooled_2004_21"]
halves = all(T[w]["delta"] is not None and T[w]["delta"] > 0 for w in ("MINE", "VERIFY"))
apos = all((T[w]["A"].get("M") or -1) > 0 for w in ("MINE", "VERIFY"))
size = Pp["A_days"] >= 200 and Pp["A_tickers"] >= 100
T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if dl >= BAR and bb > 0 and halves and apos and size else
                "WEAK" if dl >= BAR / 2 and db > 0 else "NULL")
res["tests"]["H1"] = T; log("H1", T["verdict"], {w: T[w]["delta"] for w in WIN}, {w: T[w]["A"].get("M") for w in WIN}, Pp)

DES = Wa["MINE"] | Wa["VERIFY"]; ev = ra_all[DES]; top = pd.Series(tk[ev]).value_counts().index[:20]
lag = C.lag.to_numpy()[(C.src == "grab").to_numpy()]
res["descriptive"]["confirmed_grab"] = {"2004_21": wstat(ev), "HOLDOUT": wstat(ra_all[Wa["HOLDOUT"]]),
    "v3": verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, 1, a2=bk.A2[ev]),
    "bands": {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))},
    "lag": {f"lag{k}": wstat(ra_all[DES & (lag == k)]) for k in (1, 2, 3)},
    "top20_removed": wstat(ev[~np.isin(tk[ev], top)]), "years": pd.Series(M[ev]).groupby(D[ev].astype("U4")).mean().round(3).to_dict()}
et = rt_all[Wt["MINE"] | Wt["VERIFY"]]
res["descriptive"]["confirmed_touch"] = {"2004_21": wstat(et), "HOLDOUT": wstat(rt_all[Wt["HOLDOUT"]])}
res["descriptive"]["confirmed_grab_minus_confirmed_touch"] = r3(M[ev].mean() - M[et].mean())
d = res["descriptive"]
log("confirmed grab", d["confirmed_grab"]["2004_21"], "v3", d["confirmed_grab"]["v3"]["verdict"], "eras",
    [(e["era"], e.get("mkt")) for e in d["confirmed_grab"]["v3"]["eras"]])
log("bands", {k: v.get("M") for k, v in d["confirmed_grab"]["bands"].items()}, "lag", {k: v.get("M") for k, v in d["confirmed_grab"]["lag"].items()},
    "top20-", d["confirmed_grab"]["top20_removed"].get("M"), "HOLDOUT", d["confirmed_grab"]["HOLDOUT"].get("M"))
log("confirmed touch", d["confirmed_touch"]["2004_21"], "grab−touch (confirmed)", d["confirmed_grab_minus_confirmed_touch"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
