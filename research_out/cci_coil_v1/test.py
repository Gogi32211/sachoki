"""CCI_COIL_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/cci_coil_v1/test.py <seal16>"""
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
FT = SPEC["first_test_threshold"]; OV = SPEC["overlap_stop"]; BAR = 0.19
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); M = bk.market_excess(); tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)


def load(path):
    E = pd.read_parquet(path); E["row"] = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy())
    log(os.path.basename(path), "joined", round(float((E.row >= 0).mean()), 4))
    E = E[E.row >= 0]; return E[EL[E.row.to_numpy()]].reset_index(drop=True)


C = load(f"{H}/data/cci_events.parquet"); R = load(f"{H}/data/rsi_conf.parquet")
cW = {w: bk.in_window(C.row.to_numpy(), a, b) for w, (a, b) in WIN.items()}; rW = {w: bk.in_window(R.row.to_numpy(), a, b) for w, (a, b) in WIN.items()}
cD = cW["MINE"] | cW["VERIFY"]; rD = rW["MINE"] | rW["VERIFY"]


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


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
crow = C.row.to_numpy(); ckind = C.kind.to_numpy(); cvar = C.variant.to_numpy(); CM = cvar == "main"
rrow = R.row.to_numpy(); RS = R.kind.to_numpy() == "signal"; CONF = R.cci_conf.to_numpy()

# ---- H1 CCI signal
m = CM & (ckind == "signal"); T = {"arm": "CCI coil-retest signal", "side": 1}
for w in WIN:
    T[w] = wstat(crow[m & cW[w]])
ev = crow[m & cD]; V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, 1, a2=bk.A2[ev]); T["v3_2004_21"] = V
yr = pd.Series(M[ev]).groupby(D[ev].astype("U4")).mean(); T["years_pos"] = f"{int((yr > 0).sum())}/{len(yr)}"
mm = T["MINE"].get("M"); T["first_test"] = {"MINE_M": mm, "STOP": bool(mm is None or mm < FT)}
halves = all(T[w].get("M") is not None and T[w]["M"] > 0 for w in ("MINE", "VERIFY")); bv = V["verdict"].split(" ")[0]
T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if bv == "SUPPORTED" and halves and (yr > 0).sum() >= 12 else
                "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
res["tests"]["H1"] = T; log("H1", T["verdict"], {w: T[w].get("M") for w in WIN}, "bb", V.get("block_bound"), T["years_pos"])


# ---- H2 RSI signal with vs without CCI confirmation
def dtest(name, ma, mb, ov=None):
    T = {"arm": name, "side": 1}
    for w in WIN:
        a_, b_ = rrow[ma & rW[w]], rrow[mb & rW[w]]
        T[w] = {"A": wstat(a_), "B": wstat(b_), "delta": r3(M[a_].mean() - M[b_].mean()) if len(a_) >= 20 and len(b_) >= 20 else None}
    a_, b_ = rrow[ma & rD], rrow[mb & rD]
    dl = float(M[a_].mean() - M[b_].mean()); bb = diff_bound(a_, b_, ALPHA); db = diff_bound(a_, b_, ALPHA, iid=True)
    ya = pd.Series(M[a_]).groupby(D[a_].astype("U4")).mean(); yb = pd.Series(M[b_]).groupby(D[b_].astype("U4")).mean(); yd = (ya - yb).dropna()
    T["pooled_2004_21"] = {"delta": r3(dl), "block_bound": r3(bb), "day_bound": r3(db), "years_pos": f"{int((yd > 0).sum())}/{len(yd)}",
                           "A_days": int(len(np.unique(D[a_]))), "A_tickers": int(len(np.unique(tk[a_]))),
                           "B_days": int(len(np.unique(D[b_]))), "B_tickers": int(len(np.unique(tk[b_]))), "years": yd.round(3).to_dict()}
    mi = T["MINE"]["delta"]; red = ov is not None and ov >= OV
    T["first_test"] = {"overlap_share": r3(ov), "MINE_delta": mi, "STOP": bool(red or mi is None or mi < FT)}
    P = T["pooled_2004_21"]; halves = all(T[w]["delta"] is not None and T[w]["delta"] > 0 for w in ("MINE", "VERIFY"))
    size = min(P["A_days"], P["B_days"]) >= 200 and min(P["A_tickers"], P["B_tickers"]) >= 100
    T["verdict"] = ("NULL (first-test STOP" + (", redundant)" if red else ")") if T["first_test"]["STOP"] else
                    "SUPPORTED" if dl >= BAR and bb > 0 and halves and size and (yd > 0).sum() >= 12 else
                    "WEAK" if dl >= BAR / 2 and db > 0 else "NULL")
    log(name, T["verdict"], {w: T[w]["delta"] for w in WIN}, {k: v for k, v in P.items() if k != "years"}, "overlap", r3(ov))
    return T


ov = float(CONF[RS & rD].mean())
res["tests"]["H2"] = dtest("RSI∧CCI − RSI∧¬CCI", RS & CONF, RS & ~CONF, ov)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

# ---- descriptive
DS = res["descriptive"]
DS["cci_plateau"] = {v: wstat(crow[(cvar == v) & (ckind == "signal") & cD]) for v in ("main", "push50", "push60", "lo125", "lo150", "hi150", "hi200", "n15", "n30")}
log("cci plateau", {v: x.get("M") for v, x in DS["cci_plateau"].items()})
DS["cci_kinds"] = {k: {w: wstat(crow[CM & (ckind == k) & cW[w]]) for w in WIN} for k in ("signal", "plain", "nocoil_pp", "other")}
log("cci kinds pooled", {k: (wstat(crow[CM & (ckind == k) & cD]).get("M")) for k in ("signal", "plain", "nocoil_pp", "other")})
DS["conf_windows"] = {}
for c in ("conf01", "cci_conf", "conf05"):
    cf = R[c].to_numpy(); a_, b_ = rrow[RS & cf & rD], rrow[RS & ~cf & rD]
    DS["conf_windows"][c] = {"share": r3(cf[RS & rD].mean()), "with": wstat(a_), "without": wstat(b_), "delta": r3(M[a_].mean() - M[b_].mean()),
                             "HOLDOUT_delta": r3(M[rrow[RS & cf & rW["HOLDOUT"]]].mean() - M[rrow[RS & ~cf & rW["HOLDOUT"]]].mean())}
log("conf windows", {c: (x["share"], x["delta"], x["HOLDOUT_delta"]) for c, x in DS["conf_windows"].items()})
# CCI confirmation among non-signal RSI kinds (does CCI add anywhere)
DS["conf_by_rsi_kind"] = {k: {"with": wstat(rrow[(R.kind.to_numpy() == k) & CONF & rD]), "without": wstat(rrow[(R.kind.to_numpy() == k) & ~CONF & rD])} for k in ("signal", "plain", "nocoil_pp", "other")}
# washout × CCI
W4 = pd.read_parquet(f"{RO}/rsi_coil_4h_v1/data/h4.parquet")[["ticker", "d", "h1_min_ret", "h4_min_ret"]].drop_duplicates(["ticker", "d"])
X = R.merge(W4, on=["ticker", "d"], how="left"); h1 = X.h1_min_ret.to_numpy() < 25; h4 = X.h4_min_ret.to_numpy() < 35.5; have = np.isfinite(X.h1_min_ret.to_numpy())
DS["washout_x_cci"] = {}
for wn, wm in (("both", h1 & h4), ("h1_only", h1 & ~h4), ("h4_only", ~h1 & h4), ("neither", have & ~h1 & ~h4)):
    for cn, cm in (("cci", CONF), ("no_cci", ~CONF)):
        DS["washout_x_cci"][f"{wn}|{cn}"] = {w: wstat(rrow[RS & have & wm & cm & rW[w]]) for w in WIN}
log("washout×cci 2004-21", {k: (wstat(rrow[RS & have & {'both': h1 & h4, 'h1_only': h1 & ~h4, 'h4_only': ~h1 & h4, 'neither': have & ~h1 & ~h4}[k.split('|')[0]] & (CONF if k.endswith('|cci') else ~CONF) & rD]).get('M')) for k in DS["washout_x_cci"]})
n_ = bk.n; ent = bk.o[np.minimum(np.arange(n_) + 1, n_ - 1)].astype(float)
st0 = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; en = np.repeat(np.r_[st0[1:], n_], np.diff(np.r_[st0, n_]))
def hz(rr, h_):
    j = rr + h_; g = j < en[rr]; x = np.full(len(rr), np.nan); x[g] = (bk.c[j[g]] / ent[rr[g]] - 1) * 100; return x
for nm, (rows_all, wins, dm) in {"cci_signal": (crow, cW, CM & (ckind == "signal")), "rsi_and_cci": (rrow, rW, RS & CONF), "rsi_no_cci": (rrow, rW, RS & ~CONF)}.items():
    ev = rows_all[dm & (wins["MINE"] | wins["VERIFY"])]; top = pd.Series(tk[ev]).value_counts().index[:20]
    DS[nm] = {"2004_21": wstat(ev), "HOLDOUT": wstat(rows_all[dm & wins["HOLDOUT"]]),
              "bands": {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))},
              "top20_removed": wstat(ev[~np.isin(tk[ev], top)]), "years": pd.Series(M[ev]).groupby(D[ev].astype("U4")).mean().round(3).to_dict(),
              "raw_h": {f"h{h_}": r3(np.nanmean(hz(ev, h_))) for h_ in (5, 10, 20)}}
    log(nm, DS[nm]["2004_21"], "HOLDOUT", DS[nm]["HOLDOUT"].get("M"), "bands", {b: v.get("M") for b, v in DS[nm]["bands"].items()}, "top20-", DS[nm]["top20_removed"].get("M"), DS[nm]["raw_h"])
symc = bk.B["sym"].to_numpy(); ex = {}
for sym, d in (("COKE", "2025-09-30"), ("AMD", "2026-04-01")):
    q = R[(R.sym == sym) & (R.d == d)]
    ex[f"{sym} {d}"] = None if q.empty else {"kind": q.kind.iloc[0], "cci_conf": bool(q.cci_conf.iloc[0]), "conf05": bool(q.conf05.iloc[0]), "cci_t": r3(q.cci_t.iloc[0])}
DS["user_examples"] = ex; log("examples", ex)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
