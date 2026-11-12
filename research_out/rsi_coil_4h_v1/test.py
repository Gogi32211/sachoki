"""RSI_COIL_4H_V1 — sealed test. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/rsi_coil_4h_v1/test.py <seal16>"""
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
Q4 = SPEC["features"]["Q4"]; FT = SPEC["first_test_threshold"]
bk = Book21(first="2004-01-02", last="2026-10-28"); M = bk.market_excess(); D = bk.D; tk = bk.tk
F = pd.read_parquet(f"{H}/data/h4.parquet"); F["row"] = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.to_numpy())
F = F[(F.row >= 0) & F.h4_min_ret.notna() & F.h1_min_ret.notna()]; F = F[bk.ok[F.row.to_numpy()] & np.isfinite(M[F.row.to_numpy()])].reset_index(drop=True)
row = F.row.to_numpy(); W = {w: bk.in_window(row, a, b) for w, (a, b) in WIN.items()}; DES = W["MINE"] | W["VERIFY"]
W4 = (F.h4_min_ret < Q4).to_numpy(); F6 = (F.h1_min_ret < 25).to_numpy(); h4 = F.h4_min_ret.to_numpy()
log("signals", {w: int(v.sum()) for w, v in W.items()}, "W4 share", round(float(W4.mean()), 3))


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def st(rr):
    if len(rr) < 20:
        return {"n": int(len(rr))}
    return {"n": int(len(rr)), "days": int(len(np.unique(D[rr]))), "tickers": int(len(np.unique(tk[rr]))), "M": r3(M[rr].mean()), "M_median": r3(np.median(M[rr])),
            "raw": r3(bk.R2[rr].mean()), "up": r3((bk.R2[rr] > 0).mean() * 100)}


def boot(ra, rb, iid=False, mb=20, nb=5000, seed=20261124):
    days = np.unique(np.r_[D[ra], D[rb]]); ia = np.searchsorted(days, D[ra]); ib = np.searchsorted(days, D[rb]); nd = len(days)
    sa = np.bincount(ia, M[ra], nd); wa = np.bincount(ia, minlength=nd).astype(float); sb = np.bincount(ib, M[rb], nd); wb = np.bincount(ib, minlength=nd).astype(float)
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        if iid:
            idx = rng.integers(0, nd, nd)
        else:
            idx = np.empty(nd, np.int64); i = 0
            while i < nd:
                s0 = rng.integers(nd); L = rng.geometric(1 / mb); kk = min(L, nd - i); idx[i:i + kk] = (s0 + np.arange(kk)) % nd; i += kk
        out[b] = sa[idx].sum() / max(wa[idx].sum(), 1) - sb[idx].sum() / max(wb[idx].sum(), 1)
    return out


def test(name, scope):
    T = {"arm": name}
    for w in WIN:
        a_, b_ = row[scope & W4 & W[w]], row[scope & ~W4 & W[w]]
        T[w] = {"with": st(a_), "without": st(b_), "delta": r3(M[a_].mean() - M[b_].mean()) if len(a_) >= 20 and len(b_) >= 20 else None}
    a_, b_ = row[scope & W4 & DES], row[scope & ~W4 & DES]
    dl = float(M[a_].mean() - M[b_].mean()); bb = float(np.percentile(boot(a_, b_), 100 * ALPHA)); bi = float(np.percentile(boot(a_, b_, iid=True), 100 * ALPHA))
    y = D[row].astype("U4"); yd = {yy: r3(M[row[scope & W4 & DES & (y == yy)]].mean() - M[row[scope & ~W4 & DES & (y == yy)]].mean()) for yy in sorted(set(y[DES]))}
    A = st(a_); T["pooled_2004_21"] = {"delta": r3(dl), "block_bound": r3(bb), "iid_bound": r3(bi), "years_pos": f"{sum(1 for v in yd.values() if v and v > 0)}/{len(yd)}", "years": yd}
    mi = T["MINE"]["delta"]; T["first_test"] = {"MINE_delta": mi, "STOP": bool(mi is None or mi < FT)}
    halves = all(T[w]["delta"] is not None and T[w]["delta"] > 0 for w in ("MINE", "VERIFY")); size = A["days"] >= 200 and A["tickers"] >= 100
    T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if dl >= 0.19 and bb > 0 and halves and size else
                    "WEAK" if dl >= 0.095 and bi > 0 else "NULL")
    log(name, T["verdict"], {w: T[w]["delta"] for w in WIN}, {k: v for k, v in T["pooled_2004_21"].items() if k != "years"})
    return T


ALL = np.ones(len(F), bool)
res = {"spec": f"seal {SEAL}", "tests": {"H1": test("W4 vs rest (all signals)", ALL), "H2": test("W4 vs rest (signals without the 1H washout)", ~F6)}, "descriptive": {}}
DS = res["descriptive"]
DS["2x2"] = {w: {f"1H{'<25' if a else '>=25'} 4H{'<Q4' if b else '>=Q4'}": st(row[(F6 == a) & (W4 == b) & W[w]]).get("M") for a in (True, False) for b in (True, False)} for w in WIN}
for w in WIN:
    log("2x2", w, DS["2x2"][w])
DS["ladder_2004_21"] = {f"{lo}-{hi}": st(row[(h4 >= lo) & (h4 < hi) & DES]) for lo, hi in ((0, 28), (28, 32), (32, 35.5), (35.5, 39), (39, 43), (43, 101))}
log("ladder", {k: v.get("M") for k, v in DS["ladder_2004_21"].items()})
aq = bk.aq(row); DS["atr_q_delta_2004_21"] = [r3(M[row[W4 & DES & (aq == q)]].mean() - M[row[~W4 & DES & (aq == q)]].mean()) for q in range(5)]
DS["bands_2004_21"] = {bn: {"W4": st(row[W4 & DES & (bk.band[row] == b)]).get("M"), "rest": st(row[~W4 & DES & (bk.band[row] == b)]).get("M")} for b, bn in enumerate(("<21", "21-89", ">=89"))}
log("atr q", DS["atr_q_delta_2004_21"], "bands", DS["bands_2004_21"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
