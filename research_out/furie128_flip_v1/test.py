"""FURIE128_FLIP_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/furie128_flip_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
log("frame", n)
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); st_of = starts[sid]
pos = np.arange(n) - st_of

# ---- slopes ------------------------------------------------------------------------------------------------------
S = {N: np.full(n, np.nan, np.float32) for N in (64, 128, 192)}
Q = pd.read_parquet(f"{RO}/furie_quiet_v1/data/quiet.parquet", columns=["ticker", "d", "s64", "s128"])
r = bk.rows_of("ticker", Q.ticker.to_numpy(), Q.d.astype(str).to_numpy()); k = r >= 0
S[64][r[k]] = Q.s64.to_numpy()[k]; S[128][r[k]] = Q.s128.to_numpy()[k]; log("quiet join", round(float(k.mean()), 4)); del Q
F = pd.read_parquet(f"{H}/data/s192.parquet")
r = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.astype(str).to_numpy()); k = r >= 0
S[192][r[k]] = F.s192.to_numpy()[k]; log("s192 join", round(float(k.mean()), 4)); del F


def flip_of(s, up_thr=0.05):
    stt = np.where(s >= up_thr, 1, np.where(s <= -up_thr, -1, 0)).astype(float); stt[~np.isfinite(s)] = np.nan
    nz = np.where(stt != 0, stt, np.nan)
    last = pd.Series(nz).groupby(sid).ffill().groupby(sid).shift(1).to_numpy()
    return (stt == 1) & (last == -1), stt


FLIP, STATE = {}, {}
for N in S:
    FLIP[N], STATE[N] = flip_of(S[N])
# EMA slope flips (descriptive): state ↑ if ema rising, ↓ if falling, flip = rising after last non-rising
for span in (20, 34):
    e = pd.Series(bk.c).groupby(sid).transform(lambda x: x.ewm(span=span, adjust=False).mean()).to_numpy()
    de = np.r_[np.nan, np.diff(e)]; de[pos == 0] = np.nan; de[pos < span] = np.nan
    stt = np.where(de > 0, 1.0, -1.0); stt[~np.isfinite(de)] = np.nan
    prev = pd.Series(stt).groupby(sid).shift(1).to_numpy()
    FLIP[f"ema{span}"] = (stt == 1) & (prev == -1)

lo20 = pd.Series(bk.l).groupby(sid).transform(lambda x: x.rolling(20).min()).to_numpy()
RISE = bk.c / lo20 - 1
EL = bk.ok & np.isfinite(M) & np.isfinite(S[128]) & np.isfinite(S[192]) & np.isfinite(RISE)
ix = np.flatnonzero(EL)
log("eligible", len(ix), {str(a): int((FLIP[a] & EL).sum()) for a in FLIP})
rq = np.full(n, -1); rq[ix] = np.minimum((pd.Series(RISE[ix]).groupby(D[ix]).rank(pct=True).to_numpy() * 5).astype(int), 4)
dayi = np.full(n, -1, np.int64); dayi[ix] = np.unique(D[ix], return_inverse=True)[1]
CELL = np.full(n, -1, np.int64); CELL[ix] = ((dayi[ix] * 3 + bk.band[ix]) * 5 + bk.aq(ix)) * 5 + rq[ix]
win = {w: np.zeros(n, bool) for w in WIN}
for w, (lo, hi) in WIN.items():
    win[w][ix[bk.in_window(ix, lo, hi)]] = True
DES = win["MINE"] | win["VERIFY"]

# SPY regime (descriptive) — same construction as furie_quiet_v1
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


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def wstat(ev):
    x = M[ev]
    if len(x) < 20:
        return {"n": int(len(x))}
    dm = pd.Series(x).groupby(D[ev]).mean()
    return {"n": int(len(x)), "days": int(len(dm)), "tickers": int(len(np.unique(tk[ev]))), "M": r3(x.mean()), "M_daymean": r3(dm.mean()),
            "M_median": r3(np.median(x)), "raw": r3(bk.R2[ev].mean()), "raw_median": r3(np.median(bk.R2[ev])), "up": r3((bk.R2[ev] > 0).mean() * 100),
            "A2_matched": r3(np.nanmean(bk.A2[ev]))}


def recent(flag, k=10):
    cs = np.r_[0, np.cumsum(flag)]; i = np.arange(n); lo = np.maximum(i - k, st_of)
    return (cs[i + 1] - cs[lo]) > 0


def control(flag):
    ctrl = EL & ~recent(flag)
    cm = pd.Series(M[ctrl]).groupby(CELL[ctrl]).agg(["mean", "size"])
    return ctrl, cm


def vs_ctrl(ev, cm):
    mu = cm["mean"].reindex(CELL[ev]).to_numpy(); k = np.isfinite(mu)
    return ev[k], M[ev[k]] - mu[k], int((~k).sum())


def full_block(key, decide):
    flag = FLIP[key]; T = {"arm": str(key)}
    ctrl, cm = control(flag)
    ev_all = np.flatnonzero(EL & flag)
    for w in WIN:
        T[w] = wstat(ev_all[win[w][ev_all]])
    ev = ev_all[DES[ev_all]]
    V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, +1, a2=bk.A2[ev]); T["v3_2004_21"] = V
    e2, x2, dr = vs_ctrl(ev, cm)
    T["vs_bounce"] = {"delta": r3(x2.mean()), "dropped_no_ctrl": dr, "block_bound": r3(block_bound(x2, D[e2], ALPHA, +1)),
                      "day_bound": r3(day_bound(x2, D[e2], ALPHA, +1))}
    for w in WIN:
        ew = ev_all[win[w][ev_all]]; _, x3, _ = vs_ctrl(ew, cm); T["vs_bounce"][w] = r3(x3.mean()) if len(x3) else None
    if decide:
        T["first_test"] = {"MINE_M": T["MINE"].get("M"), "STOP": bool((T["MINE"].get("M") or -9) < SPEC["first_test_threshold"])}
        adds = (T["vs_bounce"]["MINE"] or -9) >= 0.10 and (T["vs_bounce"]["VERIFY"] or -9) >= 0.10
        halves = (T["MINE"].get("M") or -9) > 0 and (T["VERIFY"].get("M") or -9) > 0
        bv = V["verdict"].split(" ")[0]
        T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if bv == "SUPPORTED" and halves and adds else
                        "BOUNCE_NOT_CURVE" if bv == "SUPPORTED" and halves else "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
    # descriptive
    T["bands"] = {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    T["years"] = pd.Series(M[ev_all]).groupby(D[ev_all].astype("U4")).mean().round(3).to_dict()
    T["spy_regime"] = {RN[g]: wstat(ev_all[REG[ev_all] == g]) for g in RN}
    top = pd.Series(tk[ev]).value_counts().index[:20]; T["top20_removed"] = wstat(ev[~np.isin(tk[ev], top)])
    if key in (64, 128, 192):
        back = np.array([(STATE[key][i + 1:min(i + 11, st_of[i] + 10**9)][tk[i + 1:i + 11] == tk[i]] == -1).any() for i in ev])
        T["flip_back_10_FUTURE"] = {"share": r3(back.mean() * 100), "held": wstat(ev[~back]), "failed": wstat(ev[back])}
    T["rise20_median_pct"] = r3(np.median(RISE[ev]) * 100); T["rise20_median_all_pct"] = r3(np.median(RISE[ix]) * 100)
    rng = np.random.default_rng(SPEC["seed"])
    cidx = np.flatnonzero(ctrl & DES); o = np.argsort(CELL[cidx], kind="stable"); cidx = cidx[o]; cc = CELL[cidx]
    uc, us, un = np.unique(cc, return_index=True, return_counts=True)
    j = np.searchsorted(uc, CELL[e2]); ok = (j < len(uc)) & (uc[np.minimum(j, len(uc) - 1)] == CELL[e2])
    s_, c_ = us[j[ok]], un[j[ok]]
    P = np.array([M[cidx[s_ + (rng.random(len(s_)) * c_).astype(np.int64)]].mean() for _ in range(200)])
    T["placebo_same_cell"] = {"mean": r3(P.mean()), "p99": r3(np.percentile(P, 99)), "arm_M_same_events": r3(M[e2[ok]].mean()),
                              "share_ge_arm": r3((P >= M[e2[ok]].mean()).mean())}
    log(key, T.get("verdict", "descr"), json.dumps({w: T[w].get("M") for w in WIN}), "vs_bounce", json.dumps(T["vs_bounce"]),
        "bb", V.get("block_bound"), V.get("years_sign"))
    return T


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
res["tests"]["H1"] = full_block(128, True)
res["tests"]["H2"] = full_block(192, True)
for key in (64, "ema20", "ema34"):
    res["descriptive"][str(key)] = full_block(key, False)
e128 = np.flatnonzero(EL & FLIP[128] & DES); res["overlap_128_with_192_t-10..t"] = r3(recent(FLIP[192])[e128].mean())
res["all_eligible"] = {w: wstat(np.flatnonzero(EL & win[w])) for w in WIN}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
