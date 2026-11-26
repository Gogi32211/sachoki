"""LIQ_GRAB_X_V1 — sealed test. usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/liq_grab_x_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
FT = SPEC["first_test_threshold"]; BAR = 0.19
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); M = bk.market_excess(); tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)
E = pd.read_parquet(f"{H}/data/events.parquet"); E["row"] = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy())
E = E[(E.row >= 0)]; E = E[EL[E.row.to_numpy()]].reset_index(drop=True)
row = E.row.to_numpy(); vr = E.vratio.to_numpy(); h1 = E.h1_ok.to_numpy(); fast = E.fast.to_numpy(); fh = E.first_hour.to_numpy()
W = {w: bk.in_window(row, a, b) for w, (a, b) in WIN.items()}; DES = W["MINE"] | W["VERIFY"]
log("eligible key grabs", len(E), "2004-21", int(DES.sum()), "h1_ok", int((DES & h1).sum()))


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


def dtest(name, ma, mb):
    T = {"arm": name, "side": 1}
    for w in WIN:
        a_, b_ = row[ma & W[w]], row[mb & W[w]]
        T[w] = {"A": wstat(a_), "B": wstat(b_), "delta": r3(M[a_].mean() - M[b_].mean()) if len(a_) >= 20 and len(b_) >= 20 else None}
    a_, b_ = row[ma & DES], row[mb & DES]
    dl = float(M[a_].mean() - M[b_].mean()); bb = diff_bound(a_, b_, ALPHA); db = diff_bound(a_, b_, ALPHA, iid=True)
    ya = pd.Series(M[a_]).groupby(D[a_].astype("U4")).mean(); yb = pd.Series(M[b_]).groupby(D[b_].astype("U4")).mean(); yd = (ya - yb).dropna()
    P = {"delta": r3(dl), "block_bound": r3(bb), "day_bound": r3(db), "years_pos": f"{int((yd > 0).sum())}/{len(yd)}",
         "A_days": int(len(np.unique(D[a_]))), "A_tickers": int(len(np.unique(tk[a_]))), "B_days": int(len(np.unique(D[b_]))),
         "B_tickers": int(len(np.unique(tk[b_]))), "years": yd.round(3).to_dict()}
    T["pooled_2004_21"] = P
    mi = T["MINE"]["delta"]; T["first_test"] = {"MINE_delta": mi, "STOP": bool(mi is None or mi < FT)}
    halves = all(T[w]["delta"] is not None and T[w]["delta"] > 0 for w in ("MINE", "VERIFY"))
    apos = all((T[w]["A"].get("M") or -1) > 0 for w in ("MINE", "VERIFY"))
    size = min(P["A_days"], P["B_days"]) >= 200 and min(P["A_tickers"], P["B_tickers"]) >= 100
    T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if dl >= BAR and bb > 0 and halves and apos and size else
                    "WEAK" if dl >= BAR / 2 and db > 0 else "NULL")
    log(name, T["verdict"], {w: T[w]["delta"] for w in WIN}, {w: (T[w]["A"].get("M"), T[w]["B"].get("M")) for w in WIN}, {k: v for k, v in P.items() if k != "years"})
    return T


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
fin = np.isfinite(vr)
res["tests"]["H1"] = dtest("vratio >= 2 − vratio < 2", fin & (vr >= 2), fin & (vr < 2))
res["tests"]["H2"] = dtest("fast 1H reclaim − slow", h1 & fast, h1 & ~fast)
d = res["descriptive"]
d["vratio_ladder"] = {nm: {"2004_21": wstat(row[DES & m]), "HOLDOUT": wstat(row[W["HOLDOUT"] & m])} for nm, m in
                      (("<1", fin & (vr < 1)), ("1-2", fin & (vr >= 1) & (vr < 2)), ("2-3", fin & (vr >= 2) & (vr < 3)), ("3+", fin & (vr >= 3)))}
d["first_hour"] = {"first": wstat(row[DES & h1 & fh]), "later": wstat(row[DES & h1 & ~fh])}
d["fast_and_vol2"] = wstat(row[DES & h1 & fast & (vr >= 2)])
for nm, m in (("vol2", fin & (vr >= 2)), ("fast", h1 & fast)):
    ev = row[DES & m]; top = pd.Series(tk[ev]).value_counts().index[:20]
    d[nm] = {"bands": {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}, "top20_removed": wstat(ev[~np.isin(tk[ev], top)])}
log("vratio ladder", {k: (v["2004_21"].get("M"), v["2004_21"].get("M_median"), v["HOLDOUT"].get("M")) for k, v in d["vratio_ladder"].items()})
log("first hour", {k: v.get("M") for k, v in d["first_hour"].items()}, "fast&vol2", d["fast_and_vol2"].get("M"))
log("bands", {nm: {b: v.get("M") for b, v in d[nm]["bands"].items()} for nm in ("vol2", "fast")}, "top20-", {nm: d[nm]["top20_removed"].get("M") for nm in ("vol2", "fast")})
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
