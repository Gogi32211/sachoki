"""RSI_COIL_RETEST_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/rsi_coil_retest_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound, verdict_v3  # noqa: E402
from fm import FM  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
FT = SPEC["first_test_threshold"]; BAR = 0.19
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)
E = pd.read_parquet(f"{H}/data/events.parquet"); E["row"] = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy())
log("events joined", round(float((E.row >= 0).mean()), 4))
E = E[(E.row >= 0)]; E = E[EL[E.row.to_numpy()]].reset_index(drop=True)
row = E.row.to_numpy(); kind = E.kind.to_numpy(); VAR = E.variant.to_numpy(); MAIN = VAR == "main"
W = {w: bk.in_window(row, a, b) for w, (a, b) in WIN.items()}; DES = W["MINE"] | W["VERIFY"]
log("eligible events", len(E), E[E.variant == "main"].groupby("kind").size().to_dict())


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
    """joint bootstrap over the union day calendar: mean(A) − mean(B); stationary blocks (mean 20 d) or iid days."""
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



A = {"signal": MAIN & (kind == "signal"), "plain": MAIN & (kind == "plain"), "nocoil_pp": MAIN & (kind == "nocoil_pp")}
res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
m = A["signal"]; T = {"arm": "signal (coil + push + retest + 2nd reclaim)", "side": 1}
for w in WIN:
    T[w] = wstat(arm(m & W[w]))
ev = arm(m & DES); V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, 1, a2=bk.A2[ev]); T["v3_2004_21"] = V
mm = T["MINE"].get("M"); T["first_test"] = {"MINE_M": mm, "STOP": bool(mm is None or mm < FT)}
halves = all(T[w].get("M") is not None and T[w]["M"] > 0 for w in ("MINE", "VERIFY")); bv = V["verdict"].split(" ")[0]
T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if bv == "SUPPORTED" and halves else
                "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
res["tests"]["H1"] = T; log("H1", T["verdict"], {w: T[w].get("M") for w in WIN}, "bb", V.get("block_bound"), V.get("years_sign"), V.get("works_in"), V.get("against_in"))

# ---- H2 / H3 differences
def dtest(name, ma, mb):
    T = {"arm": name, "side": 1}
    for w in WIN:
        a_, b_ = arm(ma & W[w]), arm(mb & W[w])
        T[w] = {"A": wstat(a_), "B": wstat(b_), "delta": r3(M[a_].mean() - M[b_].mean()) if len(a_) >= 20 and len(b_) >= 20 else None}
    a_, b_ = arm(ma & DES), arm(mb & DES)
    dl = float(M[a_].mean() - M[b_].mean()); bb = diff_bound(a_, b_, ALPHA); db = diff_bound(a_, b_, ALPHA, iid=True)
    ya = pd.Series(M[a_]).groupby(D[a_].astype("U4")).mean(); yb = pd.Series(M[b_]).groupby(D[b_].astype("U4")).mean()
    yd = (ya - yb).dropna()
    T["pooled_2004_21"] = {"delta": r3(dl), "block_bound": r3(bb), "day_bound": r3(db), "years_pos": f"{int((yd > 0).sum())}/{len(yd)}",
                           "A_days": int(len(np.unique(D[a_]))), "A_tickers": int(len(np.unique(tk[a_]))),
                           "B_days": int(len(np.unique(D[b_]))), "B_tickers": int(len(np.unique(tk[b_]))), "years": yd.round(3).to_dict()}
    mi = T["MINE"]["delta"]; T["first_test"] = {"MINE_delta": mi, "STOP": bool(mi is None or mi < FT)}
    P = T["pooled_2004_21"]; halves = all(T[w]["delta"] is not None and T[w]["delta"] > 0 for w in ("MINE", "VERIFY"))
    size = min(P["A_days"], P["B_days"]) >= 200 and min(P["A_tickers"], P["B_tickers"]) >= 100
    T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if dl >= BAR and bb > 0 and halves and size else
                    "WEAK" if dl >= BAR / 2 and db > 0 else "NULL")
    log(name, T["verdict"], {w: T[w]["delta"] for w in WIN}, P)
    return T


res["tests"]["H2"] = dtest("signal − plain", A["signal"], A["plain"])
res["tests"]["H3"] = dtest("signal − nocoil_pp", A["signal"], A["nocoil_pp"])

DS = res["descriptive"]
DS["plateau"] = {}
for v in ("main", "hi65", "lo30", "lo40", "n15", "n30", "push60"):
    s_, p_ = arm((VAR == v) & (kind == "signal") & DES), arm((VAR == v) & (kind == "plain") & DES)
    DS["plateau"][v] = {"signal": wstat(s_), "plain": wstat(p_), "delta": r3(M[s_].mean() - M[p_].mean())}
log("plateau", {v: (x["signal"].get("M"), x["delta"]) for v, x in DS["plateau"].items()})
n_ = bk.n; ent = bk.o[np.minimum(np.arange(n_) + 1, n_ - 1)].astype(float)
st0 = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en = np.repeat(np.r_[st0[1:], n_], np.diff(np.r_[st0, n_]))
def hz(rr, h_):
    j = rr + h_; g = j < en[rr]; x = np.full(len(rr), np.nan); x[g] = (bk.c[j[g]] / ent[rr[g]] - 1) * 100; return x
for nm in A:
    ev = arm(A[nm] & DES); top = pd.Series(tk[ev]).value_counts().index[:20]
    DS[nm] = {"2004_21": wstat(ev), "HOLDOUT": wstat(arm(A[nm] & W["HOLDOUT"])),
              "bands": {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))},
              "top20_removed": wstat(ev[~np.isin(tk[ev], top)]), "years": pd.Series(M[ev]).groupby(D[ev].astype("U4")).mean().round(3).to_dict(),
              "raw_h": {f"h{h_}": r3(np.nanmean(hz(ev, h_))) for h_ in (5, 10, 20)}, "v3": verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, 1, a2=bk.A2[ev])}
    log(nm, DS[nm]["2004_21"], "HOLDOUT", DS[nm]["HOLDOUT"].get("M"), "bands", {b: v.get("M") for b, v in DS[nm]["bands"].items()}, "top20-", DS[nm]["top20_removed"].get("M"), DS[nm]["raw_h"])
symc = bk.B["sym"].to_numpy()
ex = {}
for sym, d in (("COKE", "2025-09-30"), ("AMD", "2026-04-01")):
    i = np.flatnonzero((symc == sym) & (D == d))
    ex[f"{sym} {d}"] = {"M": r3(M[i[0]]), "raw": r3(bk.R2[i[0]]), "h20": r3(hz(i, 20)[0])} if len(i) else None
DS["user_examples"] = ex; log("examples", ex)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
f = FM(bk, verbose=False)
DS["fama_macbeth"] = {"signal": f.test(arm(A["signal"]).astype(np.int64), name="signal")["windows"]}
log("FM", json.dumps(DS["fama_macbeth"]))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
