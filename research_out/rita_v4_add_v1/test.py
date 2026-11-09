"""RITA_V4_ADD_V1 — sealed test (spec.json / SPEC.md): does a RITA TEST / RC / CMP code add to V4 at the same V4 score?
usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/rita_v4_add_v1/test.py <seal16>              # history read (kill-only)
    nice -n 15 backend/.venv/bin/python research_out/rita_v4_add_v1/test.py <seal16> --forward    # forward read, >= 2027-11-30"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
FWD = "--forward" in sys.argv
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]
CODES = {"H1": "TEST", "H2": "RC", "H3": "CMP"}
W = json.load(open(f"{H}/v4_weights_frozen.json"))
assert hashlib.sha256(open(f"{H}/v4_weights_frozen.json", "rb").read()).hexdigest()[:16] == "274ef0c3811c7fb4", "weights changed"
if FWD:
    assert time.strftime("%Y-%m-%d") >= "2027-11-30", "forward read opens 2027-11-30"
    prev = json.load(open(f"{H}/RESULT.json"))
    CODES = {h: c for h, c in CODES.items() if prev["tests"][h]["verdict"] == "FORWARD_CANDIDATE"}
    assert CODES, "no FORWARD_CANDIDATE code — nothing to read"
    LO, HI = WIN["FWD"]; ALPHA = 0.05 / len(CODES)
else:
    LO, HI = WIN["HIST"]; ALPHA = SPEC["tests"]["alpha"]

bk = Book21(first="2021-07-01", last=HI)
M2 = bk.market_excess(); n = bk.n
log("frame", n, "eligible", int(bk.ok.sum()), "last day", bk.D[-1])

# ---- V4 per frame row (frozen weights) --------------------------------------------------------------------------
v4 = np.full(n, np.nan)
pf = pq.ParquetFile(f"{ROOT}/data/v4_signals.parquet"); nv = 0
for b in pf.iter_batches(batch_size=500_000, columns=["ticker", "date", "v4_keys"]):
    t = b.to_pandas(); t = t[t.date.astype(str) >= "2021-07-01"]
    r = bk.rows_of("sym", t.ticker.to_numpy(), t.date.astype(str).str[:10].to_numpy())
    s = np.array([sum(W.get(k, 0) for k in (ks or "").split()) for ks in t.v4_keys.to_numpy()], float)
    m = r >= 0; v4[r[m]] = s[m]; nv += int(m.sum())
log("v4 joined rows", nv)

# ---- RITA codes per frame row -----------------------------------------------------------------------------------
R = pd.read_parquet(f"{ROOT}/data/rita_signals.parquet"); R = R[R.date.astype(str) >= "2021-06-01"]
rr = bk.rows_of("sym", R.ticker.to_numpy(), R.date.astype(str).str[:10].to_numpy()); R = R[rr >= 0].assign(r=rr[rr >= 0])
anyc = np.zeros(n, bool); anyc[R.r.to_numpy()] = R.rita.fillna("").str.strip().ne("").to_numpy()
has = {c: np.zeros(n, bool) for c in CODES.values()}
toks = R.rita.fillna("").str.split()
for c in has:
    has[c][R.r.to_numpy()[toks.apply(lambda z: c in z).to_numpy()]] = True
# any RITA code on t-5..t, same ticker chain
starts = np.r_[0, np.flatnonzero(bk.tk[1:] != bk.tk[:-1]) + 1]; st_of = np.repeat(starts, np.diff(np.r_[starts, n]))
cs = np.r_[0, np.cumsum(anyc)]; ii = np.arange(n); lo6 = np.maximum(ii - 5, st_of)
any6 = (cs[ii + 1] - cs[lo6]) > 0
log("rita rows joined", len(R), {c: int(v.sum()) for c, v in has.items()})

# ---- cells: day × V4 decile × band × ATR quintile ----------------------------------------------------------------
el = np.flatnonzero(bk.ok & np.isfinite(v4) & np.isfinite(M2))
el = el[(bk.D[el] >= LO) & (bk.D[el] <= HI)]
pct = pd.Series(v4[el]).groupby(bk.D[el]).rank(pct=True, method="average").to_numpy()
dec = np.clip(np.floor(pct * 10 - 1e-9), 0, 9).astype(int)
dayi = np.unique(bk.D[el], return_inverse=True)[1]
cell = ((dayi * 10 + dec) * 3 + bk.band[el]) * 5 + bk.aq(el)
DEC = np.full(n, -1); DEC[el] = dec; CELL = np.full(n, -1, np.int64); CELL[el] = cell
base = el[~any6[el]]
bm = pd.Series(M2[base]).groupby(CELL[base]).agg(["mean", "size"])
log("scored eligible", len(el), "base bars", len(base), "cells with base", len(bm))
rng = np.random.default_rng(SPEC["seed"])
bsort = base[np.argsort(CELL[base], kind="stable")]; bcell = CELL[bsort]
ucell, ustart, ucount = np.unique(bcell, return_index=True, return_counts=True)


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def delta(ev):
    """x = M2(event) − base mean of its cell; returns events kept, x, dates, tickers."""
    c = CELL[ev]; mu = bm["mean"].reindex(c).to_numpy(); k = np.isfinite(mu)
    return ev[k], M2[ev[k]] - mu[k], int((~k).sum())


def summ(ev, x, alpha=ALPHA, bounds=True):
    if len(x) < 20:
        return {"n": int(len(x))}
    d = bk.D[ev]
    out = {"n": int(len(x)), "days": int(len(np.unique(d))), "tickers": int(len(np.unique(bk.tk[ev]))), "delta": r3(x.mean()),
           "delta_median": r3(np.median(x))}
    if bounds:
        out["block_bound"] = r3(block_bound(x, d, alpha, +1)); out["day_bound"] = r3(day_bound(x, d, alpha, +1))
    return out


res = {"spec": f"seal {SEAL}", "mode": "forward" if FWD else "history", "window": [LO, HI], "alpha": ALPHA, "tests": {}}
for h, c in CODES.items():
    ev0 = el[has[c][el]]
    ev0 = ev0[bk.in_window(ev0, LO, HI)]
    ev, x, dropped = delta(ev0)
    T = {"code": c, "events_in_window": int(len(ev0)), "dropped_no_base": dropped, **summ(ev, x)}
    T["share_v4_dec9"] = r3((DEC[ev0] == 9).mean()); T["mean_v4_dec"] = r3(DEC[ev0].mean()); T["mean_v4_dec_all"] = r3(dec.mean())
    T["raw_arm"] = {"mean": r3(bk.R2[ev].mean()), "median": r3(np.median(bk.R2[ev])), "up": r3((bk.R2[ev] > 0).mean() * 100),
                    "M2": r3(M2[ev].mean())}
    bsel = base[np.isin(CELL[base], np.unique(CELL[ev]))]
    T["raw_base_same_cells"] = {"mean": r3(bk.R2[bsel].mean()), "median": r3(np.median(bk.R2[bsel])), "up": r3((bk.R2[bsel] > 0).mean() * 100)}
    if not FWD:
        halves = {}
        for w in ("H_A", "H_B"):
            m = bk.in_window(ev, *WIN[w]); halves[w] = summ(ev[m], x[m], bounds=False)
        T["halves"] = halves
        stop_a = halves["H_A"].get("delta") is None or halves["H_A"]["delta"] < 0.10
        stop_b = T["share_v4_dec9"] >= 0.80
        T["first_test"] = {"H_A_delta": halves["H_A"].get("delta"), "share_dec9": T["share_v4_dec9"], "STOP": bool(stop_a or stop_b),
                           "why": [w for w, f in (("H_A delta < +0.10", stop_a), ("≥ 80 % in V4 decile 9", stop_b)) if f]}
        ok = (not T["first_test"]["STOP"] and T.get("delta", -9) >= 0.19 and (T.get("block_bound") or -9) > 0 and T.get("days", 0) >= 200
              and T.get("tickers", 0) >= 100 and (halves["H_A"].get("delta") or -9) > 0 and (halves["H_B"].get("delta") or -9) > 0)
        T["verdict"] = "FORWARD_CANDIDATE" if ok else ("NULL (first-test STOP)" if T["first_test"]["STOP"] else
                       ("WEAK" if T.get("delta", -9) >= 0.095 and (T.get("day_bound") or -9) > 0 else "NULL"))
    else:
        ok = T.get("delta", -9) >= 0.19 and (T.get("block_bound") or -9) > 0 and T.get("days", 0) >= 150 and T.get("tickers", 0) >= 100
        T["verdict"] = "CONFIRMED" if ok else "NOT_CONFIRMED"
    # descriptive
    yy = pd.Series(x).groupby(bk.D[ev].astype("U4")).agg(["mean", "size"]).round(3)
    T["years"] = {y: [float(r["mean"]), int(r["size"])] for y, r in yy.iterrows()}
    T["years_pos"] = f"{int((yy['mean'] > 0).sum())}/{len(yy)}"
    T["bands"] = {bn: summ(ev[bk.band[ev] == b], x[bk.band[ev] == b], bounds=False) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    dg = DEC[ev]
    T["v4_groups"] = {g: summ(ev[m], x[m], bounds=False) for g, m in (("dec0-3", dg <= 3), ("dec4-6", (dg >= 4) & (dg <= 6)), ("dec7-9", dg >= 7))}
    top = pd.Series(bk.tk[ev]).value_counts().index[:20]; m = ~np.isin(bk.tk[ev], top)
    T["top20_removed"] = summ(ev[m], x[m], bounds=False)
    others = [o for o in has if o != c]
    T["co_fire_with_other_two"] = r3(np.mean(np.logical_or.reduce([has[o][ev0] for o in others]))) if others else None
    # size-matched placebo: one random base bar per event from the same cell
    j = np.searchsorted(ucell, CELL[ev]); j_ok = (j < len(ucell)) & (ucell[np.minimum(j, len(ucell) - 1)] == CELL[ev])
    js, jc = ustart[j[j_ok]], ucount[j[j_ok]]; mu = bm["mean"].reindex(CELL[ev][j_ok]).to_numpy()
    P = np.array([(M2[bsort[js + (rng.random(len(js)) * jc).astype(np.int64)]] - mu).mean() for _ in range(500)])
    T["placebo"] = {"p01": r3(np.percentile(P, 1)), "p99": r3(np.percentile(P, 99)), "share_ge_arm": r3((P >= T.get("delta", 9)).mean())}
    res["tests"][h] = T
    log(h, c, json.dumps({k: T.get(k) for k in ("verdict", "delta", "block_bound", "day_bound", "days", "tickers", "halves", "first_test",
                                                 "share_v4_dec9", "years_pos", "placebo")}, ensure_ascii=False, default=str))
out = f"{H}/RESULT{'_FWD' if FWD else ''}.json"
json.dump(res, open(out, "w"), indent=1, default=str, ensure_ascii=False)
log("done →", out, {h: t["verdict"] for h, t in res["tests"].items()})
