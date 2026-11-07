"""FURIE_QUIET_V1 — the sealed test (spec.json / SPEC.md). Needs data/quiet.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/furie_quiet_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                              # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2; HO = WIN["HOLDOUT_descriptive"]
BEAR = {2008, 2011, 2015, 2016, 2018, 2020, 2022}
bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2
log("frame", n)
F = pd.read_parquet(f"{H}/data/quiet.parquet")
row = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.to_numpy())
log("rows", len(F), "on frame", round(float((row >= 0).mean()), 4))
F = F[row >= 0]; row = row[row >= 0]
S, R2 = {}, {}
for N in (12, 32, 64, 128):
    S[N] = np.full(n, np.nan, np.float32); S[N][row] = F[f"s{N}"].to_numpy()
    R2[N] = np.full(n, np.nan, np.float32); R2[N][row] = F[f"r{N}"].to_numpy()
RNG = np.full(n, np.nan, np.float32); RNG[row] = F.rng25.to_numpy()
del F
HAS = np.isfinite(S[12]) & np.isfinite(S[32]) & np.isfinite(S[64]) & np.isfinite(S[128]) & np.isfinite(RNG)
EL = bk.ok & np.isfinite(A2) & HAS & ~np.isin(tk, ["AMD", "CAR", "NVCT"])
log("eligible", int(EL.sum()))


def lag(x, k, fill=False):
    out = np.full(n, fill, dtype=x.dtype); out[k:] = x[:-k]
    same = np.zeros(n, bool); same[k:] = tk[k:] == tk[:-k]
    out[~same] = fill
    return out, same


QUIET = HAS & (R2[12] < 15) & (R2[32] < 15) & (R2[64] >= 75)
q1, same1 = lag(QUIET, 1); h1, _ = lag(HAS, 1)
TRQ = QUIET & same1 & h1 & ~q1
LOW12 = HAS & (R2[12] < 15); HI12 = HAS & (R2[12] >= 80)
was_low = np.zeros(n, bool)
for k in range(1, 9):
    was_low |= lag(LOW12, k)[0]
hi_prev, _ = lag(HI12, 1)
ORDER = HI12 & same1 & h1 & ~hi_prev & was_low
STALE = QUIET.copy()
for k in range(1, 5):
    STALE &= lag(QUIET, k)[0]
was_struct = np.zeros(n, bool)
for k in range(1, 11):
    was_struct |= lag(HAS & (R2[12] >= 60), k)[0]
# floor of the 25-bar base (contiguous ticker rows)
lo25 = pd.Series(bk.l).rolling(25).min().to_numpy(); ok25 = lag(np.ones(n, bool), 24)[1]
FLOOR = ok25 & (bk.c <= 1.06 * lo25)
T128 = np.where(np.abs(S[128]) < 0.05, 1, np.where(S[128] > 0, 2, 0)).astype(np.int8)
# per-date rng25 quintile among eligible rows
RQ = np.full(n, -1, np.int8); el_i = np.flatnonzero(EL)
RQ[el_i] = np.minimum((pd.Series(RNG[el_i]).groupby(D[el_i]).rank(pct=True).to_numpy() * 5).astype(int), 4)
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}; W["HOLDOUT"] = bk.in_window(idx, *HO); MV = W["MINE"] | W["VERIFY"]
YR = np.array([int(x[:4]) for x in D], np.int16)

S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
_a = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
S2 = _a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); _a.close()
SPYD = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").reset_index(drop=True)
sd = SPYD.d.to_numpy(); sc = SPYD.close.astype(float).reset_index(drop=True)
up = (sc > sc.ewm(span=200, adjust=False).mean()).to_numpy()
vol = sc.pct_change().rolling(20).std().to_numpy(); vmed = np.nanmedian(vol[(sd >= "2004-01-01") & (sd <= "2021-12-31")])
reg = (np.where(up, 0, 2) + (vol > vmed).astype(int)).astype(float); reg[:200] = np.nan
REG = pd.Series(reg, index=sd).reindex(D).fillna(-1).to_numpy().astype(np.int8)
RN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}


def cooldown(m, gap=20):
    rows = np.flatnonzero(m); keep = np.zeros(n, bool); last_t, last_i = None, -10**9
    for r in rows:
        if tk[r] != last_t or r - last_i > gap:
            keep[r] = True; last_t, last_i = tk[r], r
    return keep


def same_date_adj(arm, ctrl, key2=None):
    keys = [D[ctrl]] + ([key2[ctrl]] if key2 is not None else [])
    cm = pd.Series(A2[ctrl]).groupby(keys).mean()
    out = np.full(n, np.nan); ar = np.flatnonzero(arm)
    k_ar = pd.MultiIndex.from_arrays([D[ar], key2[ar]]) if key2 is not None else pd.Index(D[ar])
    out[ar] = A2[ar] - cm.reindex(k_ar).to_numpy()
    return out


def stats(m, x):
    x = x[m]; x = x[np.isfinite(x)]
    if not len(x):
        return {"n": 0}
    return {"n": int(len(x)), "mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3)}


def day_mean(m, x):
    mm = m & np.isfinite(x)
    if mm.sum() < 2:
        return {"n": int(mm.sum())}
    s = pd.Series(x[mm]).groupby(D[mm]).mean()
    return {"n": int(mm.sum()), "days": int(len(s)), "mean": round(float(x[mm].mean()), 3), "median": round(float(np.median(x[mm])), 3),
            "day_mean": round(float(s.mean()), 3)}


def by_year(m, x):
    return {int(y): {**day_mean(m & (YR == y), x), "bear": int(y) in BEAR} for y in range(2004, 2027) if (m & (YR == y)).any()}


def by_regime(m, x):
    return {w: {RN[k]: day_mean(m & W[w] & (REG == k), x) for k in RN} for w in ("MINE", "VERIFY", "HOLDOUT")}


win3 = lambda m, x: {w: day_mean(m & W[w], x) for w in ("MINE", "VERIFY", "HOLDOUT")}
R = {"seal": SEAL, "universe_eligible": int(EL.sum()),
     "counts_MINE": {k: int((v & EL & W["MINE"]).sum()) for k, v in (("QUIET", QUIET), ("TRQ", TRQ), ("ORDER", ORDER), ("STALE", STALE))}}
log("counts", R["counts_MINE"])


def arm(name, mask, side):
    ev = cooldown(mask & EL)
    CC = same_date_adj(ev, EL & ~mask, RQ)
    rec = {w: stats(ev & W[w], A2) for w in ("MINE", "VERIFY", "HOLDOUT")}
    mm = ev & MV & np.isfinite(A2)
    rec["MINE+VERIFY"] = verdict_v2(A2[mm], D[mm], tk[mm], ALPHA, mine_sign=np.sign(rec["MINE"].get("mean") or 0), side=side)
    rec["CC"] = {w: stats(ev & W[w], CC) for w in ("MINE", "VERIFY", "HOLDOUT")}
    rec["CC"]["MINE+VERIFY"] = stats(ev & MV, CC)
    mA, mC = rec["MINE"].get("mean"), rec["CC"]["MINE"].get("mean")
    if side > 0:
        stop = mA is None or mA < 0.25 or mC is None or mC < 0
    else:
        stop = mA is None or mA > -0.25
    rec["first_test"] = {"MINE_mean": mA, "MINE_CC": mC, "STOP": bool(stop)}
    v = rec["MINE+VERIFY"]["verdict"]
    if v == "SUPPORTED" and side * (rec["VERIFY"].get("mean") or 0) <= 0:
        v = "NULL"
    if side > 0:
        cok = ((rec["CC"]["MINE+VERIFY"].get("mean") or 0) >= 0.25 and (rec["CC"]["MINE"].get("mean") or 0) > 0
               and (rec["CC"]["VERIFY"].get("mean") or 0) > 0)
        rec["compression_condition"] = bool(cok)
        if v != "NULL" and not cok:
            v = "COMPRESSION_ONLY"
    rec["verdict"] = "STOP" if stop else v
    rec["by_year"] = by_year(ev, A2)
    rec["by_spy_regime"] = by_regime(ev, A2)
    rec["bands"] = {b: {w: stats(ev & W[w] & (bk.band == k), A2) for w in ("MINE", "VERIFY", "HOLDOUT")} for k, b in enumerate(("<21", "21-89", ">=89"))}
    rec["by_128_arrow"] = {a: win3(ev & (T128 == k), A2) for k, a in enumerate(("128↓", "128→", "128↑"))}
    log(name, {w: rec[w] for w in ("MINE", "VERIFY", "HOLDOUT")}, "CC", rec["CC"], rec["MINE+VERIFY"], "→", rec["verdict"])
    return rec, ev


R["H1_QUIET"], EV1 = arm("H1_QUIET", TRQ, +1)
R["H2_ORDER"], EV2 = arm("H2_ORDER", ORDER, -1)

DS = {}
DS["STATE_all_QUIET_bars"] = win3(EL & QUIET, A2)
DS["STALE_cooldown"] = win3(cooldown(STALE & EL), A2)
DS["MOMENT_over_STALE"] = win3(EV1, same_date_adj(EV1, EL & STALE))
DS["all_eligible"] = win3(EL, A2)
DS["SOURCE"] = {"from_structure(r12>=60 in t-10..t-1)": win3(EV1 & was_struct, A2), "always_noise": win3(EV1 & ~was_struct, A2)}
ev_r = np.flatnonzero(EV1)
run = np.zeros(len(ev_r), np.int32)
for i, r in enumerate(ev_r):
    j = r
    while j < n and tk[j] == tk[r] and QUIET[j] and j - r < 60:
        j += 1
    run[i] = j - r
DS["run_length_bars"] = {"median": float(np.median(run)), "p75": float(np.percentile(run, 75)), "share_ge_5": round(float((run >= 5).mean()), 3)}
DS["DEVELOPMENT"] = {}
for k in (1, 2, 3, 5):
    j = ev_r + k; okj = j < n; j = np.where(okj, j, 0); okj &= (tk[j] == tk[ev_r]) & EL[j]
    still = okj & QUIET[j]; wake = okj & (R2[12][j] >= 40)
    a = np.zeros(n, bool); a[j[still]] = True; b = np.zeros(n, bool); b[j[wake]] = True
    DS["DEVELOPMENT"][f"t+{k}"] = {"still_QUIET": win3(a, A2), "r12>=40_order_returning": win3(b, A2)}
wk = np.zeros(n, bool)
for r in ev_r:
    for j in range(r + 1, min(r + 11, n)):
        if tk[j] != tk[r]:
            break
        if HAS[j] and R2[12][j] >= 40:
            if EL[j]:
                wk[j] = True
            break
DS["WAKE_entry"] = win3(wk, A2)
DS["WAKE_by_s12_dir"] = {"s12>0": win3(wk & (S[12] > 0), A2), "s12<0": win3(wk & (S[12] < 0), A2)}
DS["ORDER_by_s12_dir"] = {"s12>0 (up order)": win3(EV2 & (S[12] > 0), A2), "s12<0 (down order)": win3(EV2 & (S[12] < 0), A2)}
DS["QUIET_in_base"] = {"rng25<=35": win3(EV1 & (RNG <= 35), A2), "rng25<=35 & floor": win3(EV1 & (RNG <= 35) & FLOOR, A2),
                       "rng25>35": win3(EV1 & (RNG > 35), A2)}
for t in ("AMD", "CAR", "NVCT"):
    m = bk.ok & np.isfinite(A2) & HAS & (tk == t)
    DS[f"{t}_reference"] = {w: stats(cooldown(m & TRQ) & W[w], A2) for w in ("MINE", "VERIFY", "HOLDOUT")}
for k_, v_ in DS.items():
    log("desc", k_, v_)
R["descriptive"] = DS
R["k_pass"] = sum(R[h_]["verdict"] == "SUPPORTED" for h_ in ("H1_QUIET", "H2_ORDER"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h_: R[h_]["verdict"] for h_ in ("H1_QUIET", "H2_ORDER")}, "k_pass", R["k_pass"])
