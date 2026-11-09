"""EDGE_X_89R_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/edge_x_89r_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
SET = SPEC["setups"]
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; sid = np.repeat(np.arange(len(st)), np.diff(np.r_[st, n])); s0 = st[sid]; s1 = np.r_[st[1:], n][sid]
pos = np.arange(n) - s0
X = pd.read_parquet(f"{RO}/ema34_89_v1/data/ema.parquet")
r = bk.rows_of("ticker", X.ticker.to_numpy(), X.d.astype(str).to_numpy()); k = r >= 0
e34 = np.full(n, np.nan); e89 = np.full(n, np.nan); bn = np.full(n, -1.0)
e34[r[k]] = X.e34.to_numpy()[k]; e89[r[k]] = X.e89.to_numpy()[k]; bn[r[k]] = X.bar_no.to_numpy()[k]; del X
R = (e34 > e89) & (bk.l < e89) & (bk.c > e89) & (bn >= 200)
Rp = np.r_[False, R[:-1]]; Rp[pos == 0] = False
RF = R & ~Rp
cs = np.r_[0, np.cumsum(RF)]; i = np.arange(n)
back = (cs[i + 1] - cs[np.maximum(i - 5, s0)]) > 0
log("frame", n, "reclaim first bars", int(RF.sum()))
F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); F = F[F.setup.isin(SET)]
fr = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.astype(str).str[:10].to_numpy()); F = F.assign(r=fr)[fr >= 0]
log("fires joined", {s: int((F.setup == s).sum()) for s in SET})
EL = bk.ok & np.isfinite(M)
YR = np.array([int(x[:4]) for x in D], np.int16)
win = {w: np.zeros(n, bool) for w in WIN}
ix = np.flatnonzero(EL)
for w, (a, b) in WIN.items():
    win[w][ix[bk.in_window(ix, a, b)]] = True
DES = win["MINE"] | win["VERIFY"]
AQ = np.full(n, -1); AQ[ix] = bk.aq(ix)

# first first-bar reclaim in t+1..t+10 (same chain) for every row
nxt = np.full(n, -1, np.int64); rf_idx = np.flatnonzero(RF)
j = np.searchsorted(rf_idx, i + 1); jj = np.where(j < len(rf_idx), rf_idx[np.minimum(j, len(rf_idx) - 1)], -1)
okn = (jj > i) & (jj <= np.minimum(i + 10, s1 - 1)); nxt[okn] = jj[okn]

S1_ = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1_["d"] = S1_.date.astype(str).str[:10]; S1_ = S1_.groupby("d", as_index=False).close.last()
_a = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
S2_ = _a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); _a.close()
SPYD = pd.concat([S1_, S2_[S2_.d > S1_.d.max()]]).sort_values("d").reset_index(drop=True)
sd = SPYD.d.to_numpy(); sc = SPYD.close.astype(float).reset_index(drop=True)
spu = (sc > sc.ewm(span=200, adjust=False).mean()).to_numpy()
vol = sc.pct_change().rolling(20).std().to_numpy(); vmed = np.nanmedian(vol[(sd >= "2004-01-01") & (sd <= "2021-12-31")])
reg = (np.where(spu, 0, 2) + (vol > vmed).astype(int)).astype(float); reg[:200] = np.nan
REG = pd.Series(reg, index=sd).reindex(D).fillna(-1).to_numpy().astype(np.int8)
RN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def cellkey(s_i, rows):
    return ((s_i * 40 + (YR[rows] - 2000)) * 3 + bk.band[rows]) * 5 + AQ[rows]


# per setup: arm rows, control rows
ARM = {"H1": [], "H2": []}; CTRL = {}
for si, s in enumerate(SET):
    fr_ = np.unique(F.r[F.setup == s].to_numpy()); fr_ = fr_[EL[fr_]]
    b = back[fr_]
    ARM["H1"].append((si, fr_[b], fr_[~b]))
    w_ = nxt[fr_]; w_ = np.unique(w_[w_ >= 0]); w_ = w_[EL[w_]]
    ARM["H2"].append((si, w_, fr_))
    CTRL[s] = {"fires": int(len(fr_)), "H1_share": r3(b.mean()), "H2_converted_share": r3((nxt[fr_] >= 0).mean()),
               "H2_median_wait": r3(float(np.median(nxt[fr_][nxt[fr_] >= 0] - fr_[nxt[fr_] >= 0]))) if (nxt[fr_] >= 0).any() else None}


def deltas(h, mask=None):
    """returns per setup (rows, x) for events inside mask (row mask) with control cell means computed on control rows in mask"""
    out = []
    for si, arm, ctl in ARM[h]:
        if mask is not None:
            arm = arm[mask[arm]]; ctl = ctl[mask[ctl]]
        cm = pd.Series(M[ctl]).groupby(cellkey(si, ctl)).mean()
        mu = cm.reindex(cellkey(si, arm)).to_numpy(); kk = np.isfinite(mu)
        out.append((si, arm[kk], M[arm[kk]] - mu[kk]))
    return out


def pooled(parts, bounds=True):
    parts = [p for p in parts if len(p[1]) >= 20]
    if not parts:
        return {"n": 0}
    K = len(parts); N = sum(len(p[1]) for p in parts)
    rows = np.concatenate([p[1] for p in parts]); xs = np.concatenate([p[2] * N / (K * len(p[2])) for p in parts])
    o = {"n": int(N), "setups": K, "days": int(len(np.unique(D[rows]))), "tickers": int(len(np.unique(tk[rows]))), "delta": r3(xs.mean()),
         "per_setup": {SET[p[0]]: {"n": int(len(p[2])), "delta": r3(p[2].mean()), "arm_raw": r3(bk.R2[p[1]].mean()), "arm_raw_med": r3(np.median(bk.R2[p[1]]))}
                       for p in parts}}
    if bounds:
        o["block_bound"] = r3(block_bound(xs, D[rows], ALPHA, +1)); o["day_bound"] = r3(day_bound(xs, D[rows], ALPHA, +1))
    return o


res = {"spec": f"seal {SEAL}", "coverage": CTRL, "tests": {}}
for h in ("H1", "H2"):
    T = {w: pooled(deltas(h, win[w]), bounds=False) for w in WIN}
    P = pooled(deltas(h, DES)); T["pooled_2004_21"] = P
    pos_m = sum(1 for v in T["MINE"].get("per_setup", {}).values() if (v["delta"] or -9) > 0)
    T["first_test"] = {"MINE_delta": T["MINE"].get("delta"), "setups_pos_MINE": pos_m,
                       "STOP": bool((T["MINE"].get("delta") or -9) < SPEC["first_test_threshold"] or pos_m < 3)}
    pos_all = sum(1 for v in P.get("per_setup", {}).values() if (v["delta"] or -9) > 0)
    ok = ((P.get("delta") or -9) >= 0.19 and (P.get("block_bound") or -9) > 0 and (T["MINE"].get("delta") or -9) > 0
          and (T["VERIFY"].get("delta") or -9) > 0 and pos_all >= 3 and P.get("days", 0) >= 200)
    T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if ok else
                    "WEAK" if (P.get("delta") or -9) >= 0.095 and (P.get("day_bound") or -9) > 0 else "NULL")
    # descriptive
    T["bands"] = {bn_: pooled(deltas(h, DES & (bk.band == b)), bounds=False).get("delta") for b, bn_ in enumerate(("<21", "21-89", ">=89"))}
    T["spy_regime"] = {RN[g]: pooled(deltas(h, DES & (REG == g)), bounds=False).get("delta") for g in RN}
    T["years"] = {y: pooled(deltas(h, YR == y), bounds=False).get("delta") for y in range(2004, 2027)}
    parts = deltas(h, DES); allrows = np.concatenate([p[1] for p in parts]); top = pd.Series(tk[allrows]).value_counts().index[:20]
    T["top20_removed"] = pooled(deltas(h, DES & ~np.isin(tk, top)), bounds=False).get("delta")
    res["tests"][h] = T
    log(h, T["verdict"], json.dumps({w: T[w].get("delta") for w in WIN}), "pooled", json.dumps({k_: P.get(k_) for k_ in ("delta", "block_bound", "day_bound", "days")}),
        json.dumps({s: v["delta"] for s, v in P.get("per_setup", {}).items()}, ensure_ascii=False))
# H2 per-fire policy value (descriptive): converted → M(wait trade) else 0, minus M(immediate)
pol = {}
for si, s in enumerate(SET):
    fr_ = np.unique(F.r[F.setup == s].to_numpy()); fr_ = fr_[EL[fr_] & DES[fr_]]
    wv = np.where(nxt[fr_] >= 0, M[np.maximum(nxt[fr_], 0)], 0.0); wv[~np.isfinite(wv)] = 0.0
    pol[s] = {"immediate_M": r3(M[fr_].mean()), "wait_policy_M_per_fire": r3(wv.mean()), "diff": r3(wv.mean() - M[fr_].mean())}
res["policy_per_fire_2004_21"] = pol
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("coverage", json.dumps(CTRL, ensure_ascii=False)); log("policy", json.dumps(pol, ensure_ascii=False))
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
