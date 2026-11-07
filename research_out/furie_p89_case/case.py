"""FURIE_ALIGN4_V1 — the sealed test (spec.json / SPEC.md). Reads ../furie_u64_v1/data/u64.parquet (no outcomes).
usage: backend/.venv/bin/python research_out/furie_align4_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = "descriptive"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                              # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{RO}/furie_align4_v1/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2; HO = WIN["HOLDOUT_descriptive"]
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
R = {}





# ── ↑↑↑↑ + P89 on one bar (descriptive, NOT sealed; user 2026-11-07) ─────────────────────────────────────────────
c = pd.Series(bk.c.astype(float)); o = bk.o.astype(float)
newt = np.r_[True, tk[1:] != tk[:-1]]; gid = np.cumsum(newt) - 1
E89 = c.groupby(gid).transform(lambda s: s.ewm(span=89, adjust=False).mean()).to_numpy()
age = np.arange(n) - np.flatnonzero(newt)[gid]
P89 = (age >= 89) & (o < E89) & (bk.c > E89)
J = ALL4 & P89; PO = P89 & ~ALL4; AO = ALL4 & ~P89; JT = TR & P89
log("P89 share that is ↑↑↑↑ (MINE+VERIFY):", round(float((J & EL & MV).sum() / max((P89 & EL & MV).sum(), 1)), 3),
    "| ↑↑↑↑ share that is P89:", round(float((J & EL & MV).sum() / max((ALL4 & EL & MV).sum(), 1)), 4))
for nm, m in (("ALL eligible", EL), ("↑↑↑↑+P89", J), ("P89 without ↑↑↑↑", PO), ("↑↑↑↑ without P89", AO), ("FIRST ↑↑↑↑ bar + P89", JT)):
    print(f"{nm:24s}", {w: v for w, v in win3(m & EL, A2).items()})
# same-date contrast: joint vs P89-only on the same day
adj = same_date_adj(J & EL, PO & EL)
print("\n↑↑↑↑+P89 minus same-day P89-only:", win3(J & EL, adj))
adj2 = same_date_adj(J & EL, AO & EL)
print("↑↑↑↑+P89 minus same-day ↑↑↑↑-only:", win3(J & EL, adj2))
print("\nby year (day-mean A2, joint | P89-only):")
yj = by_year(J & EL, A2); yp = by_year(PO & EL, A2)
for y in sorted(yj):
    print(y, "bear" if yj[y]["bear"] else "    ", yj[y].get("day_mean"), "|", yp.get(y, {}).get("day_mean"), "n", yj[y]["n"])
print("\nby SPY regime (joint):", json.dumps(by_regime(J & EL, A2), ensure_ascii=False))
print("bands (joint):", {b: {w: stats(J & EL & W[w] & (bk.band == k), A2) for w in ("MINE", "VERIFY", "HOLDOUT")} for k, b in enumerate(("<21", "21-89", ">=89"))})
# dynamics: where it came from, how it develops
for k in (1, 2, 3, 5):
    pk, sk = lag(ALL4, k)
    print(f"↑↑↑↑ already {k} bar(s) before:", round(float(pk[J & EL].mean()), 3))
ev = np.flatnonzero(J & EL)
for k in (1, 3, 5):
    f = np.minimum(ev + k, n - 1); same = tk[f] == tk[ev]
    print(f"t+{k}: still ↑↑↑↑ {ALL4[f][same].mean():.2f}  close>EMA89 {(bk.c[f] > E89[f])[same].mean():.2f}")
