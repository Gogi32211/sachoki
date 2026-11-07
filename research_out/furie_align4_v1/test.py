"""FURIE_ALIGN4_V1 — the sealed test (spec.json / SPEC.md). Reads ../furie_u64_v1/data/u64.parquet (no outcomes).
usage: backend/.venv/bin/python research_out/furie_align4_v1/test.py <seal16>"""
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
FP = f"{RO}/furie_u64_v1/data/u64.parquet"
h = hashlib.sha256()
with open(FP, "rb") as fh:
    for blk in iter(lambda: fh.read(1 << 24), b""):
        h.update(blk)
assert h.hexdigest()[:16] == "43e8c31e1f4fc2d8", h.hexdigest()[:16]
bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2
log("frame", n)
F = pd.read_parquet(FP, columns=["ticker", "d", "s12", "s32", "s64", "s128"])
row = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.to_numpy())
log("rows", len(F), "on frame", round(float((row >= 0).mean()), 4))
F = F[row >= 0]; row = row[row >= 0]
S = {}
for N in (12, 32, 64, 128):
    S[N] = np.full(n, np.nan, np.float32); S[N][row] = F[f"s{N}"].to_numpy()
del F
HAS = np.isfinite(S[12]) & np.isfinite(S[32]) & np.isfinite(S[64]) & np.isfinite(S[128])
EX = np.isin(tk, ["AMD", "CAR", "NVCT"])
EL = bk.ok & np.isfinite(A2) & HAS & ~EX
log("eligible", int(EL.sum()))
ALL4 = HAS & (S[12] >= 0.05) & (S[32] >= 0.05) & (S[64] >= 0.05) & (S[128] >= 0.05)


def lag(x, k, fill=False):
    """x at row t-k when it is the same ticker, else fill."""
    out = np.full(n, fill, dtype=x.dtype)
    out[k:] = x[:-k]
    same = np.zeros(n, bool); same[k:] = tk[k:] == tk[:-k]
    out[~same] = fill
    return out, same


A1, same1 = lag(ALL4, 1)
H1prev, _ = lag(HAS, 1)
TR = ALL4 & same1 & H1prev & ~A1
DN64 = HAS & (S[64] <= -0.05)
was64 = np.zeros(n, bool)
for k in range(1, 11):
    was64 |= lag(DN64, k)[0]
TURN64 = TR & was64
STALE = ALL4.copy()
for k in range(1, 5):
    STALE &= lag(ALL4, k)[0]
T128 = np.where(np.abs(S[128]) < 0.05, 1, np.where(S[128] > 0, 2, 0)).astype(np.int8)
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}; W["HOLDOUT"] = bk.in_window(idx, *HO); MV = W["MINE"] | W["VERIFY"]
YR = np.array([int(x[:4]) for x in D], np.int16)

# SPY regime (same source and rule as FURIE_U64_V1)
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
     "counts_MINE": {k: int((v & EL & W["MINE"]).sum()) for k, v in (("ALL4", ALL4), ("TR", TR), ("TURN64", TURN64), ("STALE", STALE))}}
log("counts", R["counts_MINE"])


def arm(name, mask, side=+1):
    ev = cooldown(mask & EL)
    TA = same_date_adj(ev, EL & ~mask, T128)
    rec = {w: stats(ev & W[w], A2) for w in ("MINE", "VERIFY", "HOLDOUT")}
    mm = ev & MV & np.isfinite(A2)
    rec["MINE+VERIFY"] = verdict_v2(A2[mm], D[mm], tk[mm], ALPHA, mine_sign=np.sign(rec["MINE"].get("mean") or 0), side=side)
    rec["TA"] = {w: stats(ev & W[w], TA) for w in ("MINE", "VERIFY", "HOLDOUT")}
    rec["TA"]["MINE+VERIFY"] = stats(ev & MV, TA)
    mA, mT = rec["MINE"].get("mean"), rec["TA"]["MINE"].get("mean")
    stop = mA is None or side * mA < 0.25 or mT is None or side * mT < 0
    rec["first_test"] = {"MINE_mean": mA, "MINE_TA": mT, "STOP": bool(stop)}
    v = rec["MINE+VERIFY"]["verdict"]
    if v == "SUPPORTED" and side * (rec["VERIFY"].get("mean") or 0) <= 0:
        v = "NULL"
    tok = (side * (rec["TA"]["MINE+VERIFY"].get("mean") or 0) >= 0.25 and side * (rec["TA"]["MINE"].get("mean") or 0) > 0
           and side * (rec["TA"]["VERIFY"].get("mean") or 0) > 0)
    rec["trend_condition"] = bool(tok)
    if v != "NULL" and not tok:
        v = "TREND_ONLY"
    rec["verdict"] = "STOP" if stop else v
    rec["by_year"] = by_year(ev, A2)
    rec["by_spy_regime"] = by_regime(ev, A2)
    rec["bands"] = {b: {w: stats(ev & W[w] & (bk.band == k), A2) for w in ("MINE", "VERIFY", "HOLDOUT")} for k, b in enumerate(("<21", "21-89", ">=89"))}
    log(name, {w: rec[w] for w in ("MINE", "VERIFY", "HOLDOUT")}, "TA", rec["TA"], rec["MINE+VERIFY"], "→", rec["verdict"])
    return rec, ev


R["H1_TR"], EV1 = arm("H1_TR", TR)
R["H2_TURN64"], EV2 = arm("H2_TURN64", TURN64)

# ---- dynamics (descriptive) ----
DS = {}
DS["STATE_all_ALL4_bars"] = win3(EL & ALL4, A2)
DS["STALE_cooldown"] = win3(cooldown(STALE & EL), A2)
DS["MOMENT_over_STALE"] = win3(EV1, same_date_adj(EV1, EL & STALE))
DS["all_eligible"] = win3(EL, A2)
# source: previous bar's arrows
arr = lambda s: np.where(s >= 0.05, "↑", np.where(s <= -0.05, "↓", "→"))
ev_r = np.flatnonzero(EV1 & EL)
src = np.array(["".join(t) for t in zip(arr(S[12][ev_r - 1]), arr(S[32][ev_r - 1]), arr(S[64][ev_r - 1]), arr(S[128][ev_r - 1]))])
top = pd.Series(src).value_counts().head(8).index
DS["SOURCE_prev_arrows"] = {}
for s_ in top:
    m = np.zeros(n, bool); m[ev_r[src == s_]] = True
    DS["SOURCE_prev_arrows"][s_] = win3(m, A2)
ndn = (np.stack([S[N][ev_r - 1] for N in (12, 32, 64, 128)]) <= -0.05).sum(0)
DS["SOURCE_n_down_prev"] = {}
for k in range(0, 4):
    m = np.zeros(n, bool); m[ev_r[ndn == k]] = True
    DS["SOURCE_n_down_prev"][str(k)] = win3(m, A2)
# development: delayed entry at t+k
run = np.zeros(len(ev_r), np.int32)
for i, r in enumerate(ev_r):
    j = r
    while j < n and tk[j] == tk[r] and ALL4[j] and j - r < 60:
        j += 1
    run[i] = j - r
DS["run_length_bars"] = {"median": float(np.median(run)), "p25": float(np.percentile(run, 25)), "p75": float(np.percentile(run, 75)),
                         "share_ge_5": round(float((run >= 5).mean()), 3)}
DS["DEVELOPMENT"] = {}
for k in (1, 2, 3, 5):
    j = ev_r + k
    okj = (j < n)
    j = np.where(okj, j, 0)
    okj &= (tk[j] == tk[ev_r]) & EL[j]
    held = okj & (run > k)
    lost = okj & (run <= k)
    mh = np.zeros(n, bool); mh[j[held]] = True
    ml = np.zeros(n, bool); ml[j[lost]] = True
    DS["DEVELOPMENT"][f"t+{k}"] = {"still_ALL4": win3(mh, A2), "lost_ALL4": win3(ml, A2)}
for t in ("AMD", "CAR", "NVCT"):
    m = bk.ok & np.isfinite(A2) & HAS & (tk == t)
    DS[f"{t}_reference"] = {w: stats(cooldown(m & TR) & W[w], A2) for w in ("MINE", "VERIFY", "HOLDOUT")}
for k_, v_ in DS.items():
    log("desc", k_, v_)
R["descriptive"] = DS
R["k_pass"] = sum(R[h_]["verdict"] == "SUPPORTED" for h_ in ("H1_TR", "H2_TURN64"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h_: R[h_]["verdict"] for h_ in ("H1_TR", "H2_TURN64")}, "k_pass", R["k_pass"])
