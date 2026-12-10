"""WASHOUT_DAY_V1 — sealed test: on mass-Edge-fire days, is the edge in the stocks or in the market? usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/washout_day_v1/test.py <seal16> > research_out/washout_day_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
FH = f"{RO}/contra_setup_v1/data/fires_book21.parquet"; FP = f"{RO}/setup_cold_rank_v1/data/pairs_prod.parquet"
assert sha(FH) == "7d429be3f8c14a95" and sha(FP) == "58fefd406f81b290", "inputs changed"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
FT = SPEC["first_test_threshold"]; BAR = 0.19; ALPHA = SPEC["tests"]["alpha"]
rng = np.random.default_rng(SPEC["seed"])
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk
o, c = np.asarray(bk.o, float), np.asarray(bk.c, float); E_ = bk.ends_of
idx = np.arange(n); e1 = np.minimum(idx + 1, n - 1)
ended = D[E_ - 1] < "2026-10-01"
valid = bk.ok & (idx + 1 < E_) & ((idx + 20 < E_) | ended)
jj = np.minimum(idx + 20, E_ - 1)
h20x = np.where(valid, (c[jj] / o[e1] - 1) * 100, np.nan)
def dmean(x, m):
    s = pd.Series(x[m]).groupby(D[m]).mean(); return s.reindex(D).to_numpy()
DAYM = dmean(h20x, bk.ok & np.isfinite(h20x)); M = h20x - DAYM
R2 = np.where(bk.ok, bk.R2, np.nan); M2 = R2 - dmean(R2, bk.ok & np.isfinite(R2))
dv = c * bk.B.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
st_ = np.r_[np.nan, np.abs(np.diff(np.log(np.where(c > 0, c, np.nan))))]; st_[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
cb = np.r_[0, np.cumsum(np.nan_to_num(st_, nan=0) > 0.35)]
seam = lambda r: (cb[np.minimum(r + 22, n)] - cb[np.maximum(r - 20, 0)]) > 0
log("frame ready | ended-series share of ok rows with a short horizon", round(float((bk.ok & ~(idx + 20 < E_) & ended).sum() / max(bk.ok.sum(), 1) * 1e4), 2), "bp")

# ── SPY ──
sh = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute(
    "SELECT CAST(date AS VARCHAR)[:10] d, any_value(open) o, any_value(close) c FROM bars WHERE ticker='SPY' GROUP BY 1 ORDER BY 1").fetchdf().set_index("d")
import studio.paths as P_
sp = duckdb.connect(P_.ANALYTICS_DB, read_only=True).execute(
    "SELECT CAST(date AS VARCHAR)[:10] d, any_value(open) o, any_value(close) c FROM bars WHERE ticker='SPY' AND universe='index' GROUP BY 1 ORDER BY 1").fetchdf().set_index("d")
ov = sh.index.intersection(sp.index)
log("SPY hist", sh.index.min(), "…", sh.index.max(), "| app", sp.index.min(), "…", sp.index.max(),
    "| overlap", len(ov), "days, max |close ratio − 1|", round(float((sh.loc[ov, "c"] / sp.loc[ov, "c"] - 1).abs().max()), 5))
SPY = pd.concat([sh, sp[sp.index > sh.index.max()]]); SD = SPY.index.to_numpy(); So = SPY.o.to_numpy(float); Sc = SPY.c.to_numpy(float)
spos = {d: i for i, d in enumerate(SD)}
def spy_h20(dates):
    p = np.array([spos.get(d, -1) for d in dates]); ok = (p >= 0) & (p + 20 < len(SD))
    out = np.full(len(dates), np.nan); ex = np.full(len(dates), "9999-12-31", dtype=object)
    out[ok] = (Sc[p[ok] + 20] / So[p[ok] + 1] - 1) * 100; ex[ok] = SD[p[ok] + 20]
    return out, ex
dd20 = pd.Series(Sc / pd.Series(Sc).rolling(20, min_periods=20).max().to_numpy() - 1, index=SD)

def busy_days(rows):
    """count of distinct liquid fire stocks per trading day; BUSY = count ≥ p90 of the previous 250 days."""
    rr = np.unique(rows); rr = rr[bk.liq[rr]]
    cnt = pd.Series(D[rr]).value_counts().reindex(SD, fill_value=0).astype(float)
    thr = cnt.shift(1).rolling(250, min_periods=250).quantile(0.9)
    return cnt, (cnt >= thr) & thr.notna(), thr

def day_table(rows, cnt, busy):
    rr = np.unique(rows); k = bk.ok[rr] & np.isfinite(h20x[rr]) & ~seam(rr); rr = rr[k]
    G = pd.DataFrame({"d": D[rr], "x": h20x[rr], "m": M[rr], "r2": R2[rr], "m2": M2[rr], "band": bk.band[rr], "atrp": bk.atrp[rr]})
    T = G.groupby("d").agg(basket=("x", "mean"), z=("m", "mean"), n=("x", "size"), r2=("r2", "mean"), m2=("m2", "mean"),
                           b0=("band", lambda s: (s == 0).mean()), b2=("band", lambda s: (s == 2).mean()), atrp=("atrp", "mean"))
    T["spy"], T["exit"] = spy_h20(T.index.to_numpy())
    T["x"] = T.basket - T.spy; T["busy"] = busy.reindex(T.index).fillna(False).astype(bool).to_numpy()
    T["count"] = cnt.reindex(T.index).to_numpy(); T["dd20"] = dd20.reindex(T.index).to_numpy()
    allm = pd.Series(DAYM).groupby(D).first(); T["all_ew"] = allm.reindex(T.index).to_numpy()
    lm = pd.Series(np.where(L500 & np.isfinite(h20x), h20x, np.nan)).groupby(D).mean(); T["liq_ew"] = lm.reindex(T.index).to_numpy()
    return T, rr

def in_win(T, w):
    lo, hi = WIN[w]; return (T.index.to_numpy() >= lo) & (T.exit.to_numpy() <= hi) & np.isfinite(T.x.to_numpy())

def h2_bound(z, b, alpha, block=True, B=5000):
    n_ = len(z); out = np.empty(B)
    for i in range(B):
        if block:
            ii = np.empty(n_, np.int64); k = 0
            while k < n_:
                s0 = rng.integers(n_); L = rng.geometric(1 / 20); m = min(L, n_ - k); ii[k:k + m] = (s0 + np.arange(m)) % n_; k += m
        else:
            ii = rng.integers(n_, size=n_)
        zb, bb = z[ii], b[ii]
        out[i] = zb[bb].mean() - zb[~bb].mean() if bb.any() and (~bb).any() else np.nan
    return float(np.nanpercentile(out, 100 * alpha))

def years(vals, dates):
    s = pd.Series(vals).groupby(pd.Series(dates).str[:4].to_numpy()).mean(); return {k: round(float(v), 3) for k, v in s.items()}

def analyse(T, w, bounds=True):
    m = in_win(T, w); Tw = T[m]; B = Tw[Tw.busy]; O = Tw[~Tw.busy]
    out = {"days": int(len(Tw)), "busy_days": int(len(B)), "busy_share": round(float(len(B) / max(len(Tw), 1)), 3)}
    if len(B) < 5: return out
    x = B.x.to_numpy(); out["H1"] = {"mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3), "basket": round(float(B.basket.mean()), 3),
                                    "spy": round(float(B.spy.mean()), 3), "yearly": years(x, B.index.to_numpy())}
    yy = out["H1"]["yearly"]; out["H1"]["years_pos"] = f"{sum(v > 0 for v in yy.values())}/{len(yy)}"
    z = Tw.z.to_numpy(); b = Tw.busy.to_numpy()
    out["H2"] = {"mean": round(float(z[b].mean() - z[~b].mean()), 3), "busy_z": round(float(z[b].mean()), 3), "ordinary_z": round(float(z[~b].mean()), 3)}
    yz = {}
    for y_ in sorted(set(Tw.index.str[:4])):
        k_ = Tw.index.str[:4].to_numpy() == y_
        if (b & k_).any() and (~b & k_).any(): yz[y_] = round(float(z[b & k_].mean() - z[~b & k_].mean()), 3)
    out["H2"]["yearly"] = yz; out["H2"]["years_pos"] = f"{sum(v > 0 for v in yz.values())}/{len(yz)}"
    if bounds:
        out["H1"]["block_bound"] = round(block_bound(x, B.index.to_numpy(), ALPHA), 3); out["H1"]["day_bound"] = round(day_bound(x, B.index.to_numpy(), ALPHA), 3)
        out["H2"]["block_bound"] = round(h2_bound(z, b, ALPHA, True), 3); out["H2"]["day_bound"] = round(h2_bound(z, b, ALPHA, False), 3)
    # controls
    out["controls"] = {"all_ok_EW_minus_SPY (BUSY)": round(float((B.all_ew - B.spy).mean()), 3), "liquid500_EW_minus_SPY (BUSY)": round(float((B.liq_ew - B.spy).mean()), 3),
                       "fires_minus_all_ok_EW (BUSY)": round(float((B.basket - B.all_ew).mean()), 3),
                       "ordinary-day fires basket − SPY": round(float(O.x.mean()), 3), "ordinary all_ok_EW − SPY": round(float((O.all_ew - O.spy).mean()), 3)}
    q = pd.qcut(Tw.dd20, 10, labels=False, duplicates="drop"); acc = []; wts = []
    for bn in sorted(set(q.dropna())):
        kb = (q == bn).to_numpy()
        if (kb & b).any() and (kb & ~b).any():
            acc.append(Tw.x.to_numpy()[kb & b].mean() - Tw.x.to_numpy()[kb & ~b].mean()); wts.append((kb & b).sum())
    out["controls"]["BUSY − non-BUSY at the same SPY dd20 decile (basket − SPY)"] = round(float(np.average(acc, weights=wts)), 3) if acc else None
    out["controls"]["busy days per SPY dd20 decile"] = {int(k_): int(v_) for k_, v_ in pd.Series(q[b]).value_counts().sort_index().items()}
    out["composition"] = {"BUSY": {"<21": round(float((B.b0 * B.n).sum() / B.n.sum()), 3), ">=89": round(float((B.b2 * B.n).sum() / B.n.sum()), 3), "atrp": round(float((B.atrp * B.n).sum() / B.n.sum()), 4), "fires/day": round(float(B.n.mean()), 1)},
                          "ordinary": {"<21": round(float((O.b0 * O.n).sum() / O.n.sum()), 3), ">=89": round(float((O.b2 * O.n).sum() / O.n.sum()), 3), "atrp": round(float((O.atrp * O.n).sum() / O.n.sum()), 4), "fires/day": round(float(O.n.mean()), 1)}}
    out["book_exit"] = {"BUSY basket R2": round(float(B.r2.mean()), 3), "ordinary basket R2": round(float(O.r2.mean()), 3),
                        "BUSY R2 − day mean": round(float(B.m2.mean()), 3), "ordinary R2 − day mean": round(float(O.m2.mean()), 3)}
    bp = np.array([spos[d] for d in B.index]); out["episodes (BUSY runs > 20 sessions apart)"] = int(1 + (np.diff(bp) > 20).sum()) if len(bp) else 0
    return out

res = {"seal": SEAL, "tests": {}, "descriptive": {}}
F = pd.read_parquet(FH, columns=["row", "d"]); rows_h = F.row.to_numpy(np.int64)
cnt, busy, thr = busy_days(rows_h)
log("hist count median", float(cnt[(cnt.index >= "2005-01-03") & (cnt.index <= "2021-09-30")].median()), "| BUSY days 2005-21",
    int(busy[(busy.index >= "2005-01-03") & (busy.index <= "2021-09-30")].sum()))
T, members = day_table(rows_h, cnt, busy)
A = {w: analyse(T, w) for w in ("MINE", "VERIFY")}
for w in A:
    a = A[w]; log(w, "days", a["days"], "BUSY", a["busy_days"], "episodes", a.get("episodes (BUSY runs > 20 sessions apart)"))
    log(" H1", a["H1"]); log(" H2", a["H2"]); log(" controls", a["controls"]); log(" composition", a["composition"], "| book exit", a["book_exit"])
VER = {}
for h in ("H1", "H2"):
    mine = A["MINE"][h]["mean"]; v = A["VERIFY"][h]; yp, yn = (int(s) for s in v["years_pos"].split("/"))
    if mine < FT: verdict = "STOP (first test)"
    elif v["mean"] >= BAR and v["block_bound"] > 0 and A["VERIFY"]["busy_days"] >= 100 and yp >= 2 * yn / 3: verdict = "SUPPORTED"
    elif v["mean"] >= BAR / 2 and v["day_bound"] > 0: verdict = "WEAK"
    else: verdict = "NULL"
    VER[h] = verdict
res["tests"] = {"MINE": A["MINE"], "VERIFY": A["VERIFY"], "verdicts": VER, "STOP": all(v.startswith("STOP") for v in VER.values())}
log("VERDICTS", VER)

# ── account sketch (descriptive) ──
def account(T, members, lo, hi, w_tr=0.10, cap=1.0):
    mem = pd.Series(members).groupby(D[members]).apply(lambda s: s.to_numpy())
    bset = set(T.index[T.busy])
    paths = {}
    for d in bset:
        if d not in mem.index: continue
        rr = mem[d]; e = np.minimum(rr + 1, E_[rr] - 1); base = o[e]
        paths[d] = np.array([np.mean(c[np.minimum(rr + k, E_[rr] - 1)] / base) for k in range(1, 21)])
    p0, p1 = np.searchsorted(SD, lo), np.searchsorted(SD, hi, side="right") - 1
    spy_v, tr, eq = 1.0, [], [1.0]
    for p in range(p0 + 1, p1 + 1):
        Eprev = spy_v + sum(t_[0] for t_ in tr); dprev = SD[p - 1]
        new = None
        if dprev in paths and sum(t_[0] for t_ in tr) + w_tr * Eprev <= cap * Eprev + 1e-12:
            mv = w_tr * Eprev; spy_v -= mv; new = [mv * So[p] / Sc[p - 1] * paths[dprev][0], paths[dprev], 1]
        spy_v *= Sc[p] / Sc[p - 1]
        keep = []
        for t_ in tr:
            t_[0] *= t_[1][t_[2]] / t_[1][t_[2] - 1]; t_[2] += 1
            if t_[2] >= 20: spy_v += t_[0]
            else: keep.append(t_)
        if new is not None: keep.append(new)
        tr = keep; eq.append(spy_v + sum(t_[0] for t_ in tr))
    eq = pd.Series(eq, index=SD[p0:p1 + 1]); return eq.pct_change().dropna()
def stats(r):
    if len(r) < 50: return None
    yrs = len(r) / 252; cum = (1 + r).cumprod()
    return {"cagr": round(float((cum.iloc[-1] ** (1 / yrs) - 1) * 100), 2), "sharpe": round(float(r.mean() / r.std() * np.sqrt(252)), 3),
            "max_dd": round(float(((cum / cum.cummax()) - 1).min() * 100), 1)}
r_spy = pd.Series(Sc, index=SD).pct_change()
w_vt = (0.16 / (r_spy.rolling(20, min_periods=20).std() * np.sqrt(252))).clip(upper=1.0).shift(1); r_vt = w_vt * r_spy
acct = {}
for w in ("MINE", "VERIFY"):
    lo, hi = WIN[w]; ra = account(T, members, lo, hi)
    acct[w] = {"SPY+washout overlay": stats(ra), "SPY": stats(r_spy[(r_spy.index >= lo) & (r_spy.index <= hi)].iloc[1:]),
               "VOLTGT_SPY": stats(r_vt[(r_vt.index >= lo) & (r_vt.index <= hi)].dropna())}
    log("account", w, acct[w])
res["descriptive"]["account sketch (10 % tranche per BUSY day, 20 sessions, cap 100 %)"] = acct

# ── PROD 2022-26 (replay fires, descriptive) ──
Pp = pd.read_parquet(FP, columns=["row"]); rows_p = Pp.row.to_numpy(np.int64)
cntp, busyp, _ = busy_days(rows_p); Tp, _ = day_table(rows_p, cntp, busyp)
res["descriptive"]["PROD 2022-26"] = analyse(Tp, "PROD")
a = res["descriptive"]["PROD 2022-26"]; log("PROD", {k_: a.get(k_) for k_ in ("days", "busy_days")}, "| H1", a.get("H1"), "| H2", a.get("H2"), "| controls", a.get("controls"))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
