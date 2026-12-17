"""LEVER_VT_V1 — sealed test. usage: run.py <seal16>  (RA_DRY=1 → SPY returns replaced by seeded noise; RA_DRY_LOOSE=1 opens the first test)
Goal = beat SPY total return (user 2026-12-17). Managed SPY with leverage:
  w[t+1] = min(cap, 16 % / rv20[t−1])   rv20 = annualised std of SPY close→close total returns over the 20 sessions ending t−1
  (known before the close of t; the position is set at the close of t and earns the return of t+1).
  day return = w·r_SPY + (1−w)·rf  when w ≤ 1 (cash earns the 13-week T-bill)
             = w·r_SPY − (w−1)·(rf + 1 %/yr)  when w > 1 (borrowing costs T-bill + 1 %)
             − 2 bp × |w_new − w_drifted|  (rebalancing cost)
  H1 cap 1.5 · H2 cap 2.0. First test (each): MINE excess CAGR vs SPY TR < +1.0 %/yr → STOP.
  SUPPORTED = excess CAGR ≥ +1.0 in MINE and VERIFY, maxDD not worse than SPY TR by > 5 pp in either, and the 2.5 % stationary
  block-bootstrap bound (6-month mean blocks, 5000) of the mean monthly excess over MINE ∪ VERIFY > 0. WEAK = excess > 0 in both.
Controls (descriptive): SPY TR · VOLTGT (cap 1, cash at T-bill) · constant leverage at the H's average weight over MINE ∪ VERIFY ·
shifted-calendar placebo (rv20 series rotated by a random 252..N−252 sessions, 200 draws) · variants (target 12 / 20 %, rv60) · crises."""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd  # noqa: E401
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DRY = os.environ.get("RA_DRY") == "1"; LOOSE = DRY and os.environ.get("RA_DRY_LOOSE") == "1"; SFX = "_DRY" if DRY else ""
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; SEED = SPEC["seed"]
for f_, h_ in SPEC["inputs_sha256"].items():
    assert hashlib.sha256(open(os.path.join(RO, f_), "rb").read()).hexdigest()[:16] == h_, f"input changed after sealing: {f_}"
TBILL = "/Volumes/QUANT_RESEARCH/source_data/treasury/tbill_13w_daily.parquet"
TARGET, BORROW, TC = 0.16, 0.01, 0.0002

sp = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet"); sp["d"] = sp.d.astype(str); sp = sp.set_index("d").sort_index()
dv = pd.read_parquet(f"{RO}/e1_account_v1/data/spy_div.parquet"); dv["d"] = pd.to_datetime(dv.ex_dividend_date).dt.strftime("%Y-%m-%d")
divd = dv.groupby("d").cash_amount.sum().reindex(sp.index).fillna(0.0)
r = ((sp.close + divd) / sp.close.shift(1) - 1).fillna(0.0)
tb = pd.read_parquet(TBILL).set_index("d").y13.reindex(sp.index).ffill()
log("T-bill missing on SPY days after ffill", int(tb.isna().sum()), "first", tb.first_valid_index())
rf = ((1 + tb.fillna(tb.dropna().iloc[0]) / 100) ** (1 / 252) - 1)
if DRY:
    r = pd.Series(np.random.default_rng(SEED).normal(0.0003, 0.012, len(r)), index=r.index)
d = r.index.to_numpy(); rr = r.to_numpy(); rf_ = rf.to_numpy()
def rv(win):
    s = pd.Series(rr).rolling(win).std().to_numpy() * np.sqrt(252)
    out = np.full(len(s), np.nan); out[2:] = s[:-2]              # weight for day i uses rv ending i−2 (known before the close of i−1)
    return out
def run(cap, target=TARGET, vol=None, const=None):
    v = rv(20) if vol is None else vol
    w = np.where(np.isfinite(v), np.minimum(cap, target / v), np.nan) if const is None else np.full(len(rr), const)
    w = np.where(np.isfinite(w), w, 1.0)
    ret = np.empty(len(rr)); prev = 1.0
    for i in range(len(rr)):
        wi = w[i]; drift = prev * (1 + rr[i - 1]) / (1 + (prev * rr[i - 1] + (1 - prev) * rf_[i - 1])) if i else wi
        fin = np.where(wi > 1, -(wi - 1) * (rf_[i] + BORROW / 252), (1 - wi) * rf_[i])
        ret[i] = wi * rr[i] + fin - TC * abs(wi - drift); prev = wi
    return ret, w
def stats(ret, lo, hi):
    m = (d >= lo) & (d <= hi); x = ret[m]; e = np.cumprod(1 + x); yrs = m.sum() / 252
    ex = x - rf_[m]
    return {"cagr": round(100 * (e[-1] ** (1 / yrs) - 1), 2), "vol": round(100 * x.std() * np.sqrt(252), 1),
            "sharpe": round(float(ex.mean() / x.std() * np.sqrt(252)), 2), "maxdd": round(100 * float((e / np.maximum.accumulate(e) - 1).min()), 1)}
def monthly(ret):
    return pd.Series(ret, index=pd.to_datetime(d)).add(1).resample("ME").prod().sub(1)
def block_bound(x, alpha=0.025, mb=6, nb=5000, seed=SEED):
    g = np.random.default_rng(seed); n = len(x); out = np.empty(nb)
    for b in range(nb):
        idx = np.empty(n, np.int64); i = 0
        while i < n:
            st = g.integers(n); L = g.geometric(1 / mb); k = min(L, n - i); idx[i:i + k] = (st + np.arange(k)) % n; i += k
        out[b] = x[idx].mean()
    return float(np.percentile(out, 100 * alpha))
WIN = {"MINE": W["MINE"], "VERIFY": W["VERIFY"], "HOLDOUT": W["HOLDOUT"]}
spy = rr.copy()
RES = {"name": SPEC["name"], "seal": SEAL, "dry": DRY, "SPY_TR": {w: stats(spy, *WIN[w]) for w in WIN}}
vt, wvt = run(1.0); RES["VOLTGT_cap1"] = {w: stats(vt, *WIN[w]) for w in WIN}
log("SPY_TR", RES["SPY_TR"]); log("VOLTGT", RES["VOLTGT_cap1"])
mv = (d >= W["MINE"][0]) & (d <= W["VERIFY"][1])
for hk, cap in (("H1", 1.5), ("H2", 2.0)):
    ret, w = run(cap)
    o = {wn: stats(ret, *WIN[wn]) for wn in WIN}
    for wn in WIN: o[wn]["excess_cagr"] = round(o[wn]["cagr"] - RES["SPY_TR"][wn]["cagr"], 2)
    o["avg_weight"] = {wn: round(float(w[(d >= WIN[wn][0]) & (d <= WIN[wn][1])].mean()), 3) for wn in WIN}
    o["share_days_levered"] = round(float((w[mv] > 1).mean()), 3)
    me = (monthly(ret) - monthly(spy)); me = me[(me.index >= W["MINE"][0]) & (me.index <= W["VERIFY"][1] + "T23")]
    o["monthly_excess_mean_pp"] = round(100 * float(me.mean()), 3); o["bound_monthly_excess_pp"] = round(100 * block_bound(me.to_numpy()), 3)
    cst, _ = run(cap, const=float(w[mv].mean())); o["const_same_avg_weight"] = {wn: stats(cst, *WIN[wn]) for wn in WIN}
    # placebo: rotate the vol series
    g = np.random.default_rng(SEED + (1 if hk == "H1" else 2)); v20 = rv(20); pl = []
    for _ in range(200):
        k = int(g.integers(252, len(v20) - 252)); pr, _ = run(cap, vol=np.roll(v20, k))
        pl.append([stats(pr, *WIN[wn])["cagr"] - RES["SPY_TR"][wn]["cagr"] for wn in ("MINE", "VERIFY")])
    pl = np.array(pl); o["placebo_excess_p50"] = [round(float(x), 2) for x in np.median(pl, 0)]; o["placebo_excess_p90"] = [round(float(x), 2) for x in np.percentile(pl, 90, 0)]
    o["variants"] = {"target12": {wn: stats(run(cap, 0.12)[0], *WIN[wn])["cagr"] for wn in WIN},
                     "target20": {wn: stats(run(cap, 0.20)[0], *WIN[wn])["cagr"] for wn in WIN},
                     "rv60": {wn: stats(run(cap, vol=rv(60))[0], *WIN[wn])["cagr"] for wn in WIN}}
    yr = pd.Series(ret, index=pd.to_datetime(d)).add(1).resample("YE").prod().sub(1); ys = pd.Series(spy, index=pd.to_datetime(d)).add(1).resample("YE").prod().sub(1)
    o["years"] = {str(i.year): [round(100 * a, 1), round(100 * b, 1)] for i, a, b in zip(yr.index, yr, ys) if i.year >= 2004}
    o["first_test_pass"] = bool(o["MINE"]["excess_cagr"] >= 1.0 or LOOSE)
    dd_ok = all(o[wn]["maxdd"] >= RES["SPY_TR"][wn]["maxdd"] - 5 for wn in ("MINE", "VERIFY"))
    sup = all(o[wn]["excess_cagr"] >= 1.0 for wn in ("MINE", "VERIFY")) and dd_ok and o["bound_monthly_excess_pp"] > 0
    weak = all(o[wn]["excess_cagr"] > 0 for wn in ("MINE", "VERIFY"))
    o["verdict"] = "STOP" if not o["first_test_pass"] else ("SUPPORTED" if sup else ("WEAK" if weak else "NULL"))
    RES[hk] = o; log(hk, {k: o[k] for k in ("MINE", "VERIFY", "HOLDOUT", "avg_weight", "bound_monthly_excess_pp", "placebo_excess_p50", "verdict")})
RES["final"] = {"H1": RES["H1"]["verdict"], "H2": RES["H2"]["verdict"]}
json.dump(RES, open(f"{H}/RESULT{SFX}.json", "w"), indent=1, default=float)
log("done", RES["final"])
