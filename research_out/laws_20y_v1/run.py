"""LAWS_20Y_V1 — season / price-zone / ATR-exit / dip-vs-strength laws on the 18 new years 2004-2021. See spec.json.
usage: backend/.venv/bin/python research_out/laws_20y_v1/run.py <seal16>"""
import os, sys, json, hashlib, glob, gzip, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd
from hbook import HBook

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
Bk = HBook(seed=20261108, first="2004-01-02", last="2021-09-30"); n = Bk.n; D = Bk.D
el = np.flatnonzero(Bk.ok); log("eligible", len(el))
RET = np.full(n, np.nan); RET[el] = Bk.ret(el)
ADJ = np.full(n, np.nan); ADJ[el] = RET[el] - Bk.cm.reindex(pd.MultiIndex.from_arrays([D[el], Bk.band[el], Bk.aq(el)])).to_numpy()
log("book ret/adj done")
Y = D.astype("U4"); M = pd.Series(D).str[5:7].astype(int).to_numpy()
YEARS = [str(y) for y in range(2004, 2022)]
R = {"seal": SEAL, "eligible": int(len(el))}

# ── L1 season ──
GOOD, BAD = (4, 5, 6, 9, 10, 11), (12, 1, 2, 3)


def season(mask):
    out = {}
    for y in YEARS:
        m = mask & (Y == y)
        g, b = RET[m & np.isin(M, GOOD)], RET[m & np.isin(M, BAD)]
        if len(g) and len(b): out[y] = round(float(np.nanmean(g) - np.nanmean(b)), 3)
    return out


s_all = season(Bk.ok); s_os = season(Bk.ok & (Bk.rsi < 35))
monthly = {int(mm): round(float(np.nanmean(RET[Bk.ok & (M == mm)])), 3) for mm in range(1, 13)}
pooled = float(np.mean(list(s_all.values()))); pos = sum(v > 0 for v in s_all.values())
R["L1_SEASON"] = {"pooled": round(pooled, 3), "years_pos": f"{pos}/{len(s_all)}", "by_year": s_all, "monthly_mean_ret": monthly,
                  "rsi35_pooled": round(float(np.mean(list(s_os.values()))), 3), "rsi35_years_pos": f"{sum(v > 0 for v in s_os.values())}/{len(s_os)}",
                  "verdict": "PASS" if (pooled >= 1.0 and pos >= 12) else "FAIL"}
log("L1", {k: v for k, v in R["L1_SEASON"].items() if k not in ("by_year", "monthly_mean_ret")})

# ── L2 price zone ──
q = np.full(n, -1); q[el] = Bk.aq(el)
df = pd.DataFrame({"d": D[el], "y": Y[el], "q": q[el], "b": Bk.band[el], "r": RET[el]})
cells = df.groupby(["d", "q", "b"]).r.agg(["mean", "size"]).unstack("b")
cells = cells.dropna(subset=[("mean", 0), ("mean", 1)])
w = np.minimum(cells[("size", 0)], cells[("size", 1)]); dd = cells[("mean", 1)] - cells[("mean", 0)]
cy = cells.index.get_level_values(0).str[:4]
by_y = {y: round(float(np.average(dd[cy == y], weights=w[cy == y])), 3) for y in YEARS if (cy == y).any()}
pooled2 = float(np.average(dd, weights=w)); pos2 = sum(v > 0 for v in by_y.values())
bands = {lab: {"n": int((df.b == b).sum()), "mean": round(float(df.r[df.b == b].mean()), 3), "median": round(float(df.r[df.b == b].median()), 3),
               "win": round(float((df.r[df.b == b] > 0).mean() * 100), 1), "stop_out": round(float((df.r[df.b == b] <= -15).mean() * 100), 1)}
         for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
R["L2_PRICE_ZONE"] = {"pooled_21_89_minus_8_21": round(pooled2, 3), "years_pos": f"{pos2}/{len(by_y)}", "by_year": by_y, "bands": bands,
                      "verdict": "PASS" if (pooled2 >= 0.5 and pos2 >= 12 and bands["$8-21"]["stop_out"] > bands["$21-89"]["stop_out"]) else "FAIL"}
log("L2", {k: v for k, v in R["L2_PRICE_ZONE"].items() if k != "by_year"})

# ── L3 ATR exit ──
def exit_cmp(mask):
    ix = np.flatnonzero(mask); a = RET[ix]; f = Bk.ret_fixed(ix, 0.25); d = a - f
    by = {y: round(float(np.nanmean(d[Y[ix] == y])), 3) for y in YEARS if (Y[ix] == y).any()}
    return float(np.nanmean(d)), by, round(float(np.nanmean(a)), 3), round(float(np.nanmean(f)), 3)


p3, by3, a3, f3 = exit_cmp(Bk.ok & (Bk.rsi < 35)); pos3 = sum(v > 0 for v in by3.values())
pa, bya, aa, fa = exit_cmp(Bk.ok & np.isin(np.arange(n), Bk.ctrl))
R["L3_ATR_EXIT"] = {"rsi35_pooled_diff": round(p3, 3), "years_pos": f"{pos3}/{len(by3)}", "by_year": by3, "rsi35_mean_atr12": a3, "rsi35_mean_trail25": f3,
                    "all_sample_diff": round(pa, 3), "all_sample_years_pos": f"{sum(v > 0 for v in bya.values())}/{len(bya)}",
                    "verdict": "PASS" if (p3 >= 0.3 and pos3 >= 12) else "FAIL"}
log("L3", {k: v for k, v in R["L3_ATR_EXIT"].items() if k != "by_year"})

# ── L4 dip vs strength ──
mm = Bk.ok & np.isfinite(ADJ)
lo = pd.DataFrame({"d": D[mm & (Bk.rsi < 35)], "x": ADJ[mm & (Bk.rsi < 35)]}).groupby("d").x.agg(["mean", "size"])
hi = pd.DataFrame({"d": D[mm & (Bk.rsi >= 65)], "x": ADJ[mm & (Bk.rsi >= 65)]}).groupby("d").x.agg(["mean", "size"])
ci = lo.index.intersection(hi.index); lo, hi = lo.loc[ci], hi.loc[ci]
F = (lo["mean"] - hi["mean"])[(lo["size"] >= 20) & (hi["size"] >= 20)]
alld = pd.Index(sorted(set(D[Bk.ok]))); F = F.reindex(alld)
spy = {}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY": spy[os.path.basename(p)[:10]] = r["c"]; break
spy = pd.Series(spy).sort_index(); ema = spy.ewm(span=200, adjust=False, min_periods=120).mean()
I1 = (spy < ema).where(ema.notna()).reindex(alld)
W = ("2004-01-02", "2016-10-31"); mw = (alld >= W[0]) & (alld <= W[1]) & I1.notna().to_numpy() & np.isfinite(F.to_numpy())
s = np.where(I1.to_numpy()[mw] == 1, 1.0, -1.0); f = F.to_numpy()[mw]; T = s * f
rng = np.random.default_rng(20261108); N = len(T); L = 60
st = rng.integers(0, N, (5000, int(np.ceil(N / L)))); idx = (st[:, :, None] + np.arange(L)[None, None, :]) % N
bb = T[idx.reshape(5000, -1)[:, :N]].mean(1)
runs = np.diff(np.r_[0, (s > 0).astype(int), 0]); ep = np.flatnonzero(runs == -1) - np.flatnonzero(runs == 1)
sep = float(f[s > 0].mean() - f[s < 0].mean())
fy = pd.Series(F.to_numpy(), index=alld.str[:4]).groupby(level=0).mean().round(3).to_dict()
R["L4_DIP_VS_STRENGTH"] = {"F_by_year": fy, "I1": {"window": W, "T": round(float(T.mean()), 3), "lb95": round(float(np.percentile(bb, 5)), 3),
                           "dip_days": int((s > 0).sum()), "dip_episodes_ge5": int((ep >= 5).sum()), "F_in_DIP": round(float(f[s > 0].mean()), 3),
                           "F_in_MOM": round(float(f[s < 0].mean()), 3), "separation": round(sep, 3),
                           "T_by_year": {y: round(float(T[alld.to_numpy()[mw].astype('U4') == y].mean()), 3) for y in sorted(set(alld.to_numpy()[mw].astype('U4')))},
                           "verdict": "PASS" if (T.mean() >= 1.0 and np.percentile(bb, 5) > 0 and sep >= 1.0) else "FAIL"}}
log("L4", {k: v for k, v in R["L4_DIP_VS_STRENGTH"]["I1"].items() if k != "T_by_year"})
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps(R, indent=1, default=str))
