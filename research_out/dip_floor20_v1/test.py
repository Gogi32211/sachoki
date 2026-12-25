"""DIP_FLOOR20_V1 — the sealed test. usage (repo root): backend/.venv/bin/python research_out/dip_floor20_v1/test.py <seal16>
RA_DRY=1 → outcomes replaced by noise (RA_PLANT = pp added to the arm); nothing is written."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); DRY = os.environ.get("RA_DRY") == "1"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import STITCHED, verdict_v3, block_bound, day_bound  # noqa: E402
from traded_price import traded_close  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:4.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; AL = SPEC["tests"]["alpha"]
B = pd.read_parquet(STITCHED, columns=["ticker", "sym", "d", "open", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)   # same order as HBook
F = pd.read_parquet(f"{H}/data/flags.parquet"); r = F.row.to_numpy(); n = len(B)
assert (B.sym.astype(str).to_numpy()[r] == F.sym.to_numpy()).all() and (B.d.astype(str).to_numpy()[r] == F.d.to_numpy()).all(), "row order"
tkall = B.ticker.to_numpy(); st = np.r_[0, np.flatnonzero(tkall[1:] != tkall[:-1]) + 1]; en = np.r_[st[1:], n]; ends = np.repeat(en, en - st)
o, c = B.open.to_numpy(float), B.close.to_numpy(float); px, _ = traded_close(B.sym.to_numpy(), B.d.astype(str).to_numpy(), c, ends, frame_path=STITCHED); px = px[r]
xb = np.minimum(r + 20, ends[r] - 1); R = 100 * (c[xb] / np.where(o[r + 1] > 0, o[r + 1], np.nan) - 1); early = xb < r + 20
arm = F["first"].to_numpy(); state = F.state.to_numpy(); above = F.above.to_numpy(); back = F.back.to_numpy(); d = F.d.to_numpy(); tk = tkall[r]
if DRY: R = np.random.default_rng(1).standard_t(4, len(R)) * 8 + float(os.environ.get("RA_PLANT", 0)) * arm
log("loaded", len(R), "nan", int(np.isnan(R).sum()))
dc, days = pd.factorize(d, sort=True); cell = dc * 5 + F.q.to_numpy(); fin = np.isfinite(R)


def minus(v, key, mask, q=1):
    """v minus the mean v of the mask rows with the same key (>= q of them)."""
    m = mask & np.isfinite(v); k = int(key.max()) + 1; cn = np.bincount(key[m], minlength=k); s = np.bincount(key[m], v[m], k)
    return v - np.where(cn >= q, s / np.maximum(cn, 1), np.nan)[key]


ctl = above & ~state; M = minus(R, dc, fin); X = minus(R, cell, ctl, 5); A = minus(R, cell, fin)
win = {w: (d >= W[w][0]) & (d <= W[w][1]) for w in ("MINE", "VERIFY", "RECENT")}; yr = pd.Series(d).str[:4].to_numpy()


def s(m, v, ci=True):
    m = m & np.isfinite(v); x = v[m]
    if len(x) < 30: return {"n": len(x)}
    q = {"n": len(x), "mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3)}
    if ci: q["CI95_day"] = [round(day_bound(x, dc[m], .025, nb=1000), 3), round(day_bound(x, dc[m], .025, side=-1, nb=1000), 3)]
    return q


OUT = {"seal": SEAL, "arm": int(arm.sum()), "early_exit_events": int((arm & early).sum())}
for h, v in (("H1_DIP_vs_MARKET", M), ("H2_DIP_vs_UPTREND_SAME_VOLATILITY", X)):
    m = arm & np.isfinite(v); q = verdict_v3(R[m], v[m], d[m], tk[m], AL, 1, a2=A[m]); q["windows"] = {w: s(m & win[w], v) for w in win}
    q["yearly"] = pd.Series(v[m]).groupby(yr[m]).mean().round(2).to_dict(); OUT[h] = q; log(h, q["verdict"], q["mkt_mean"], "bb", q["block_bound"], {w: q["windows"][w].get("mean") for w in win})
stop = bool(np.nanmean(M[arm & win["MINE"]]) < 0.10); h1 = OUT["H1_DIP_vs_MARKET"]
OUT["first_test"] = {"MINE_mean": round(float(np.nanmean(M[arm & win["MINE"]])), 3), "STOP": stop}
OUT["final"] = {h: {"verdict": "NULL" if stop else OUT[h]["verdict"]} for h in ("H1_DIP_vs_MARKET", "H2_DIP_vs_UPTREND_SAME_VOLATILITY")}
OUT["tradeable"] = bool(not stop and h1["verdict"].startswith("SUPPORTED") and h1["block_bound"] > 0.30)
up, dn = np.where(fin, 100. * (R >= 10), np.nan), np.where(fin, 100. * (R <= -10), np.nan); lo, hi = np.nanquantile(R, [.01, .99]); Rw = np.clip(R, lo, hi); strict = arm & (F.near_seen.to_numpy() > 20)
top = pd.Series(M[arm & fin]).groupby(tk[arm & fin]).sum().nlargest(20).index; keep = arm & ~np.isin(tk, top); a1, a2 = arm & np.isfinite(M), arm & np.isfinite(X)
sp = pd.read_parquet(f"{H}/data/spy.parquet"); sr = pd.Series(100 * (sp.c.shift(-20) / sp.c - 1).to_numpy() + 1.9 * 20 / 252, index=sp.d.astype(str).str[:10]); spy = pd.Series(d).map(sr).to_numpy(float)
OUT["descriptive"] = {
    "raw": {**s(arm, R), "win_%": round(100 * float((R[arm & fin] > 0).mean()), 1)}, "raw_universe": {**s(fin, R, False), "win_%": round(100 * float((R[fin] > 0).mean()), 1)},
    "raw_uptrend_control": {**s(ctl, R, False), "win_%": round(100 * float((R[ctl & fin] > 0).mean()), 1)}, "uptrend_control_vs_market": s(ctl, M, False),
    "same_day_x_ATR_all_rows": s(arm, A), "dn10_arm_vs_uptrend": {"arm": s(arm, dn, False).get("mean"), "diff": s(arm, minus(dn, cell, ctl, 5))}, "up10_arm_vs_uptrend": {"arm": s(arm, up, False).get("mean"), "diff": s(arm, minus(up, cell, ctl, 5))},
    "strict_no_seen_bar_within_20": {"H1": s(strict, M), "H2": s(strict, X)}, "all_state_days": {"H1": s(state, M), "H2": s(state, X)}, "came_back_above_floor": {"H1": s(back, M), "H2": s(back, X)},
    "winsor_1_99": {"H1": s(arm, minus(Rw, dc, fin)), "H2": s(arm, minus(Rw, cell, ctl, 5))}, "top20_tickers_removed": {"H1": s(keep, M), "H2": s(keep, X)},
    "bands": {nm: {"H1": s(arm & k, M), "H2": s(arm & k, X)} for nm, k in (("$8-21", px < 21), ("$21-89", (px >= 21) & (px < 89)), (">=$89", px >= 89))},
    "block60_bound": {"H1": round(block_bound(M[a1], d[a1], AL, 1, mb=60), 3), "H2": round(block_bound(X[a2], d[a2], AL, 1, mb=60), 3)},
    "arm_minus_SPY_with_dividends": {"gross": s(arm, R - spy), "net_of_0.30": s(arm, R - spy - 0.30), "by_window": {w: s(arm & win[w], R - spy, False) for w in win}}, "universe_minus_SPY": s(fin, R - spy, False)}
if not DRY: json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=None, ensure_ascii=False, default=float)[:2500 if DRY else None]); log("done")
