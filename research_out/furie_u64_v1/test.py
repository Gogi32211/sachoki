"""FURIE_U64_V1 — the sealed test (spec.json / SPEC.md). Needs data/u64.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/furie_u64_v1/test.py <seal16>"""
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
F = pd.read_parquet(f"{H}/data/u64.parquet")
row = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.to_numpy())
log("u64 rows", len(F), "on frame", round(float((row >= 0).mean()), 4))
F = F[row >= 0]; row = row[row >= 0]
S = {}; K = {}
for N in (12, 32, 64, 128):
    S[N] = np.full(n, np.nan, np.float32); S[N][row] = F[f"s{N}"].to_numpy()
    K[N] = np.full(n, np.nan, np.float32); K[N][row] = F[f"k{N}"].to_numpy()
del F
HAS = np.isfinite(S[12]) & np.isfinite(S[32]) & np.isfinite(S[64]) & np.isfinite(S[128])
EL = bk.ok & np.isfinite(A2) & HAS & ~np.isin(tk, ["AMD", "CAR", "NVCT"])
log("eligible", int(EL.sum()))
DN64 = S[64] <= -0.05
U64 = DN64 & (K[64] > 0.01); PLAIN = DN64 & (K[64] <= 0.01)
T128 = np.where(np.abs(S[128]) < 0.05, 1, np.where(S[128] > 0, 2, 0)).astype(np.int8)
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}; W["HOLDOUT"] = bk.in_window(idx, *HO); MV = W["MINE"] | W["VERIFY"]
YR = np.array([int(x[:4]) for x in D], np.int16)

# SPY regime (same source and rule as FURIE_PARABOLA_V1)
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


R = {"seal": SEAL, "universe_eligible": int(EL.sum())}
mine_el = EL & W["MINE"]
ratio = float((U64 & mine_el).sum() / max(1, (DN64 & mine_el).sum()))
R["first_test_overlap"] = {"U64_over_DN64_MINE": round(ratio, 3), "STOP_both": bool(ratio > 0.80),
                           "bars_MINE": {"DN64": int((DN64 & mine_el).sum()), "U64": int((U64 & mine_el).sum()), "PLAIN": int((PLAIN & mine_el).sum())}}
log("first test overlap", R["first_test_overlap"])

ev = cooldown(U64 & EL)
TA = same_date_adj(U64 & EL, EL & ~U64, T128)
CA = same_date_adj(U64 & EL, EL & PLAIN)


def arm(name, x, side, trend=None):
    rec = {w: stats(ev & W[w], x) for w in ("MINE", "VERIFY", "HOLDOUT")}
    mm = ev & MV & np.isfinite(x)
    rec["MINE+VERIFY"] = verdict_v2(x[mm], D[mm], tk[mm], ALPHA, mine_sign=np.sign(rec["MINE"].get("mean") or 0), side=side)
    mA = rec["MINE"].get("mean")
    stop = R["first_test_overlap"]["STOP_both"] or mA is None or side * mA < 0.25
    rec["first_test"] = {"MINE_mean": mA, "STOP": bool(stop)}
    v = rec["MINE+VERIFY"]["verdict"]
    if v == "SUPPORTED" and side * (rec["VERIFY"].get("mean") or 0) <= 0:
        v = "NULL"
    if trend is not None:
        rec["TA"] = {w: stats(ev & W[w], trend) for w in ("MINE", "VERIFY", "HOLDOUT")}
        rec["TA"]["MINE+VERIFY"] = stats(ev & MV, trend)
        tok = (side * (rec["TA"]["MINE+VERIFY"].get("mean") or 0) >= 0.25 and side * (rec["TA"]["MINE"].get("mean") or 0) > 0
               and side * (rec["TA"]["VERIFY"].get("mean") or 0) > 0)
        rec["trend_condition"] = bool(tok)
        if v != "NULL" and not tok:
            v = "TREND_ONLY"
    rec["verdict"] = "STOP" if stop else v
    rec["by_year"] = by_year(ev, x)
    rec["by_spy_regime"] = by_regime(ev, x)
    rec["bands"] = {b: stats(ev & MV & (bk.band == k), x) for k, b in enumerate(("<21", "21-89", ">=89"))}
    rec["by_128_arrow"] = {a: stats(ev & MV & (T128 == k), x) for k, a in enumerate(("128↓", "128→", "128↑"))}
    log(name, {w: rec[w] for w in ("MINE", "VERIFY", "HOLDOUT")}, rec["MINE+VERIFY"], "→", rec["verdict"])
    return rec


R["H1_U64"] = arm("H1_U64", A2, +1, trend=TA)
R["H2_BEND_OVER_DOWN"] = arm("H2_BEND_OVER_DOWN", CA, +1)

DS = {}
win3 = lambda m, x: {w: day_mean(m & W[w], x) for w in ("MINE", "VERIFY", "HOLDOUT")}
kq = np.nanquantile(K[64][ev & MV], [1 / 3, 2 / 3])
DS["k64_terciles"] = {"cuts": [round(float(q), 3) for q in kq],
                      "T1": win3(ev & (K[64] <= kq[0]), A2), "T2": win3(ev & (K[64] > kq[0]) & (K[64] <= kq[1]), A2), "T3": win3(ev & (K[64] > kq[1]), A2)}
DS["s64_depth"] = {"-0.05..-0.5": win3(ev & (S[64] > -0.5), A2), "-0.5..-1.5": win3(ev & (S[64] <= -0.5) & (S[64] > -1.5), A2), "< -1.5": win3(ev & (S[64] <= -1.5), A2)}
DS["by_k128"] = {"k128>0": win3(ev & (K[128] > 0.01), A2), "k128<=0": win3(ev & (K[128] <= 0.01), A2)}
up12, up32 = S[12] >= 0.05, S[32] >= 0.05
DS["short_state"] = {"12↑32↑": win3(ev & up12 & up32, A2), "12↓32↓": win3(ev & ~up12 & ~up32, A2), "mixed": win3(ev & (up12 ^ up32), A2)}
turn = np.zeros(n, bool)
for r in np.flatnonzero(ev):
    j1 = min(r + 11, bk.ends_of[r])
    turn[r] = bool(np.any(S[64][r + 1:j1] > 0.05)) and np.all(tk[r + 1:j1] == tk[r])
DS["turns_within_10_NOT_TRADEABLE"] = {"turned": win3(ev & turn, A2), "not": win3(ev & ~turn, A2)}
DS["plain_falling_64"] = win3(cooldown(PLAIN & EL), A2)
DS["all_eligible"] = win3(EL, A2)
for t in ("AMD", "CAR"):
    m = bk.ok & np.isfinite(A2) & HAS & (tk == t)
    DS[f"{t}_reference"] = {w: stats(cooldown(m & U64) & W[w], A2) for w in ("MINE", "VERIFY", "HOLDOUT")}
for k_, v_ in DS.items():
    log("desc", k_, v_)
R["descriptive"] = DS
R["k_pass"] = sum(R[h]["verdict"] == "SUPPORTED" for h in ("H1_U64", "H2_BEND_OVER_DOWN"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h: R[h]["verdict"] for h in ("H1_U64", "H2_BEND_OVER_DOWN")}, "k_pass", R["k_pass"])
