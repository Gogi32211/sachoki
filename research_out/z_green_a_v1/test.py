"""Z_GREEN_A_V1 — sealed test. usage (repo root):
    taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/z_green_a_v1/test.py <seal16> > research_out/z_green_a_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path[:0] = [f"{RO}/protocol_v2", f"{ROOT}/backend"]
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from numba import njit
from book2 import Book21, verdict_v3, day_demean
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; S = 0.0015
t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
r3 = lambda v: None if v is None or not np.isfinite(v) else round(float(v), 3)

# ── frame, features, universe (identical to contract.py)
META = json.load(open(f"{H}/data/features_meta.json"))
assert hashlib.sha256(open(f"{H}/data/feat.parquet", "rb").read()).hexdigest()[:16] == SPEC["data"]["feat_sha16"] == META["feat_sha16"], "feat.parquet changed"
F = pd.read_parquet(f"{H}/data/feat.parquet")
bk = Book21(first="2004-01-02", last="2026-10-28")
n = len(bk.tk); idx = np.arange(n); D = bk.D.astype(str); tk = bk.tk
ri = bk.rows_of("sym", F.sym.to_numpy(), F.d.to_numpy()); G = F[ri >= 0]; gi = ri[ri >= 0]
A = np.full(n, np.nan, np.float32); A[gi] = G.A
Ad = np.full(n, np.nan, np.float32); Ad[gi] = G.A_dec
NS = np.full(n, np.nan, np.float32); NS[gi] = G.n_scored
TZ = np.full(n, "", object); TZ[gi] = G.tz.to_numpy(); TZs = TZ.astype(str)
del F, G
R2 = bk.R2; fin = np.isfinite(R2); ok = bk.ok
dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
E = pd.DataFrame({"d": D[ok], "dv": dv[ok]}, index=np.flatnonzero(ok))
L500 = np.zeros(n, bool); L500[E.index[E.groupby("d").dv.rank(ascending=False, method="first").to_numpy() <= 500]] = True
ML = day_demean(R2, D, L500 & fin)                                             # absolute lens: R2 − same-day liquid-500 mean
same = np.r_[False, tk[1:] == tk[:-1]]
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; age = idx - np.repeat(starts, np.diff(np.r_[starts, n]))
pA = np.r_[np.nan, A[:-1]]; pA[~same] = np.nan
pTZ = np.r_[np.array([""], object), TZ[:-1]]; pTZ[~same] = ""; pTZs = pTZ.astype(str)
isT = np.char.startswith(TZs, "T"); pZ = np.char.startswith(pTZs, "Z")
warm = (age >= 120) & (NS >= 20)
hiZ = same & pZ & (pA >= 20)
U = L500 & warm & fin
arm = U & hiZ & isT & (A > 10)
c1 = U & hiZ & ~isT & (TZs != "")
c2 = U & same & isT & (A > 10) & np.isfinite(pA) & (pTZs != "") & ~(pZ & (pA >= 20))
tlo = U & hiZ & isT & (A <= 10)
anyhiZ = U & hiZ & (TZs != "")
INW = {w: bk.in_window(idx, lo, hi) for w, (lo, hi) in WIN.items()}
log("frame", n, {w: {"arm": int((arm & m).sum()), "c1": int((c1 & m).sum()), "c2": int((c2 & m).sum())} for w, m in INW.items()})


def delta(armm, ctrl, key):
    """x_i = R2_i − mean R2 of the control rows with the same key (rows whose key has no control → NaN, dropped)."""
    s = pd.Series(R2[ctrl]).groupby(key[ctrl]).mean()
    x = np.full(n, np.nan); ia = np.flatnonzero(armm); x[ia] = R2[ia] - pd.Series(key[ia]).map(s).to_numpy(float)
    return x


def V(mask, x, side=+1, alpha=ALPHA):
    m = mask & np.isfinite(x)
    return verdict_v3(R2[m], x[m], D[m], tk[m], alpha, side=side)


def simple(mask, x):
    v = x[mask]; v = v[np.isfinite(v)]
    return {"n": int(len(v)), "mean": r3(v.mean()) if len(v) else None, "median": r3(np.median(v)) if len(v) else None}


KEEP = ("n", "days", "tickers", "raw_mean", "raw_median", "up", "mkt_mean", "mkt_median", "block_bound", "day_bound", "years_sign", "works_in", "against_in", "verdict")
days_u, di = np.unique(D, return_inverse=True); di = di.astype(np.int64)            # integer keys (memory): day, day × A decile, day × prev code
codes_u, ci = np.unique(pTZs, return_inverse=True)
kday = di; kdec = di * 100 + np.where(np.isfinite(Ad), Ad, 99).astype(np.int64); kcode = di * 1000 + ci.astype(np.int64)
X1 = delta(arm, c1, kday); X2 = delta(arm, c2, kdec); X1c = delta(arm, c1, kcode)

OUT = {"name": SPEC["name"], "seal": SEAL, "H1": {}, "H2": {}, "descriptive": {}}
for w in WIN:
    OUT["H1"][w] = V(arm & INW[w], X1); OUT["H2"][w] = V(arm & INW[w], X2)
DW = SPEC["decides"]
ft = OUT["H1"][DW].get("mkt_mean")
OUT["first_test"] = {"H1_mean": ft, "threshold": FT, "stop": bool(ft is None or ft < FT)}
if OUT["first_test"]["stop"]:
    OUT["verdict"] = {"H1": "NULL (STOPPED by the first test)", "H2": "not tested (STOP) — descriptive only", "k_pass": 0}
else:
    v1 = OUT["H1"][DW]["verdict"]; v2 = OUT["H2"][DW]["verdict"]
    OUT["verdict"] = {"H1": v1, "H2": v2, "k_pass": int(v1.startswith("SUPPORTED")) + int(v2.startswith("SUPPORTED"))}
log("first test", OUT["first_test"], "verdict", OUT["verdict"])
for h in ("H1", "H2"):
    for w in WIN:
        log(h, w, {k: OUT[h][w].get(k) for k in KEEP})

DS = OUT["descriptive"]
DS["H1_code_matched"] = {w: {k: V(arm & INW[w], X1c).get(k) for k in KEEP} for w in WIN}
log("H1 code-matched", {w: (DS["H1_code_matched"][w]["mkt_mean"], DS["H1_code_matched"][w]["block_bound"]) for w in WIN})
# absolute lens (vs the same-day liquid-500): arm, both controls, T with A ≤ 10, every hiZ next day
DS["absolute"] = {nm: {w: {k: V(mk & INW[w], ML).get(k) for k in KEEP} for w in WIN}
                  for nm, mk in (("arm", arm), ("c1_hiZ_not_green", c1), ("c2_green_A10_prev_not_hiZ", c2), ("T_A_le10_after_hiZ", tlo), ("any_day_after_hiZ", anyhiZ))}
for nm, v in DS["absolute"].items():
    log("absolute", nm, {w: (v[w].get("raw_mean"), v[w].get("raw_median"), v[w].get("up"), v[w].get("mkt_mean"), v[w].get("n")) for w in WIN})


@njit(cache=False)
def fut_low(l, rows, ends, Hh):
    out = np.full(len(rows), np.nan)
    for k in range(len(rows)):
        i = rows[k]
        if i + Hh >= ends[i]:
            continue
        m = l[i + 1]
        for q in range(i + 2, i + Hh + 1):
            if l[q] < m:
                m = l[q]
        out[k] = m
    return out


# turn = the two-bar low min(low[t−1], low[t]) is not broken by any low in t+1 … t+H (strictly forward label)
pl = np.r_[np.nan, bk.l[:-1]]; pl[~same] = np.nan; lo2 = np.fmin(pl, bk.l)
base = U & same & (TZs != "") & np.isfinite(pA)
TURN = {}
for Hh in (10, 20):
    rows = np.flatnonzero(base | arm | c1 | c2).astype(np.int64)
    fl = fut_low(bk.l, rows, bk.ends_of, Hh); held = np.full(n, np.nan); held[rows] = np.where(np.isfinite(fl), (fl >= lo2[rows]).astype(float), np.nan)
    for w in WIN:
        TURN.setdefault(w, {})[f"H{Hh}"] = {nm: r3(np.nanmean(held[mk & INW[w]]) * 100) for nm, mk in (("arm", arm), ("c1", c1), ("c2", c2), ("all_L500", base))}
DS["turn_low_held_pct"] = TURN; log("turn", TURN)
# fixed horizons h5 / h10 / h20: close t+k / (open t+1 × (1 + S)) − 1 − S, raw and minus the same-day liquid-500 mean
FH = {}
for k in (5, 10, 20):
    hk = np.full(n, np.nan); j = np.flatnonzero(L500 & (idx + k + 1 < bk.ends_of)); e = bk.o[j + 1] * (1 + S); hk[j] = (bk.c[j + k] / e - 1 - S) * 100
    Mk = day_demean(hk, D, L500 & np.isfinite(hk))
    for w in WIN:
        FH.setdefault(w, {})[f"h{k}"] = {nm: {"raw": simple(mk & INW[w], hk), "vs_L500": simple(mk & INW[w], Mk)["mean"],
                                              "up": r3(np.nanmean(hk[mk & INW[w] & np.isfinite(hk)] > 0) * 100)}
                                         for nm, mk in (("arm", arm), ("c1", c1), ("c2", c2))}
DS["fixed_horizon"] = FH; log("fixed horizon", json.dumps(FH, ensure_ascii=False))
# price bands, years, prev Z code, T code, A dose, SPY regime
DS["bands"] = {w: {nm: {"H1": simple(arm & INW[w] & (bk.band == b), X1), "abs": simple(arm & INW[w] & (bk.band == b), ML)}
                   for b, nm in enumerate(("<21", "21-89", ">=89"))} for w in WIN}
yy = D.astype("U4")
DS["years"] = {nm: {y: r3(v) for y, v in pd.Series(x[arm & np.isfinite(x)]).groupby(yy[arm & np.isfinite(x)]).mean().items()} for nm, x in (("H1", X1), ("H2", X2), ("abs", ML))}
top = pd.Series(pTZs[arm & INW[DW]]).value_counts().index[:8]
DS["prev_Z_code"] = {w: {c: {"n": int((arm & INW[w] & (pTZs == c)).sum()), "H1_code": simple(arm & INW[w] & (pTZs == c), X1c)["mean"],
                             "abs": simple(arm & INW[w] & (pTZs == c), ML)["mean"]} for c in top} for w in WIN}
topT = pd.Series(TZs[arm & INW[DW]]).value_counts().index[:8]
DS["T_code"] = {w: {c: {"n": int((arm & INW[w] & (TZs == c)).sum()), "H1": simple(arm & INW[w] & (TZs == c), X1)["mean"],
                        "abs": simple(arm & INW[w] & (TZs == c), ML)["mean"]} for c in topT} for w in WIN}
DS["A_prev_dose"] = {w: {nm: {"H1": simple(arm & INW[w] & (pA >= lo) & (pA < hi), X1)["mean"], "abs": simple(arm & INW[w] & (pA >= lo) & (pA < hi), ML)}
                         for nm, lo, hi in (("20-29", 20, 30), ("30-39", 30, 40), (">=40", 40, 1e9))} for w in WIN}
DS["A_t_dose"] = {w: {nm: {"H1": simple(arm & INW[w] & (A >= lo) & (A < hi), X1)["mean"], "abs": simple(arm & INW[w] & (A >= lo) & (A < hi), ML)}
                      for nm, lo, hi in (("11-19", 11, 20), ("20-29", 20, 30), (">=30", 30, 1e9))} for w in WIN}
SP = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet").assign(d=lambda x: x.d.astype(str)).set_index("d")
above = pd.Series((SP.close > SP.close.rolling(200, min_periods=200).mean()).reindex(D).to_numpy())
abv = above.eq(True).to_numpy(); bel = above.eq(False).to_numpy()
DS["spy_regime"] = {w: {"above200": {"H1": simple(arm & INW[w] & abv, X1)["mean"], "abs": simple(arm & INW[w] & abv, ML)["mean"]},
                        "below200": {"H1": simple(arm & INW[w] & bel, X1)["mean"], "abs": simple(arm & INW[w] & bel, ML)["mean"]}} for w in WIN}
for k in ("bands", "years", "prev_Z_code", "T_code", "A_prev_dose", "A_t_dose", "spy_regime"):
    log(k, json.dumps(DS[k], ensure_ascii=False))
OUT["secs"] = round(time.time() - t0)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("done")
