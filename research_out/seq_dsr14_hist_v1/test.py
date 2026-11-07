"""SEQ_DSR14_HIST_V1 — test. usage: backend/.venv/bin/python research_out/seq_dsr14_hist_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound, verdict_v2
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.025; SEED = SPEC["seed"]
assert hashlib.sha256(open(f"{H}/data/seq_rules_v2.frozen.json", "rb").read()).hexdigest().startswith("857223995212a5a7")
bk = Book21(first=WIN["MINE"][0], last="2021-09-30"); log("book", bk.n, int(bk.ok.sum()))
E = pd.read_parquet(f"{H}/data/events.parquet")
E["ix"] = bk.rows_of("sym", E.sym.values, E.d.values)
E = E[E.ix >= 0].copy(); ix = E.ix.to_numpy()
E["A2"] = bk.A2[ix]; E["ok"] = bk.ok[ix] & np.isfinite(E.A2)
E["M"] = bk.in_window(ix, *WIN["MINE"]); E["V"] = bk.in_window(ix, *WIN["VERIFY"])
E = E[E.ok & (E.M | E.V)].copy(); E["tk"] = bk.tk[E.ix.to_numpy()]; E["band"] = bk.band[E.ix.to_numpy()]
E["yr"] = E.d.str[:4]; E["W"] = np.where(E.M, "MINE", "VERIFY")
log("events in windows", E.groupby(["grp", "W"]).size().to_dict())
A, C = E[E.grp == "DSR14"], E[E.grp == "CTRL"]


def summ(x):
    x = np.asarray(x, float); return {"n": int(len(x)), "mean": round(float(x.mean()), 3) if len(x) else None,
                                       "median": round(float(np.median(x)), 3) if len(x) else None}


def p_day(x, d, nb=5000):
    rng = np.random.default_rng(SEED); days, k = np.unique(d, return_inverse=True); s = np.bincount(k, x); w = np.bincount(k).astype(float)
    I = rng.integers(0, len(days), (nb, len(days))); bb = s[I].sum(1) / w[I].sum(1); return float((bb <= 0).mean())


def joint_block(a, da, c, dc, alpha, mb=20, nb=3000):
    """stationary block bootstrap over the union calendar; statistic = mean(a) − mean(c) with day sums."""
    days = np.union1d(np.unique(da), np.unique(dc)); n = len(days)
    ka = np.searchsorted(days, da); kc = np.searchsorted(days, dc)
    sa = np.bincount(ka, a, n); wa = np.bincount(ka, minlength=n).astype(float)
    sc = np.bincount(kc, c, n); wc = np.bincount(kc, minlength=n).astype(float)
    rng = np.random.default_rng(SEED); out = np.empty(nb)
    for b in range(nb):
        idx = np.empty(n, np.int64); i = 0
        while i < n:
            st = rng.integers(n); L = rng.geometric(1 / mb); k = min(L, n - i); idx[i:i + k] = (st + np.arange(k)) % n; i += k
        out[b] = sa[idx].sum() / max(wa[idx].sum(), 1) - sc[idx].sum() / max(wc[idx].sum(), 1)
    return float(np.percentile(out, 100 * alpha)), float((out <= 0).mean())


RES = {"name": SPEC["name"], "seal": SEAL, "universe": {"DSR14_events": int(len(A)), "CTRL_events": int(len(C)),
       "all_eligible_A2_MINE": round(float(np.nanmean(bk.A2[bk.ok & bk.in_window(np.arange(bk.n), *WIN['MINE'])])), 3)}}
# ---------- H1
h1 = {"MINE": summ(A[A.M].A2), "VERIFY": summ(A[A.V].A2)}
h1["first_test_MINE"] = h1["MINE"]["mean"]; h1["STOP"] = bool(h1["MINE"]["mean"] < 0.25)
v = verdict_v2(A.A2.values, A.d.values, A.tk.values, ALPHA, mine_sign=h1["MINE"]["mean"], side=+1)
if v["verdict"] == "SUPPORTED" and not (h1["VERIFY"]["mean"] > 0 and h1["MINE"]["mean"] > 0): v["verdict"] = "NULL"
h1.update(v); h1["delta"] = v["mean"]; h1["median_pooled"] = round(float(A.A2.median()), 3)
h1["yearly"] = A.groupby("yr").A2.agg(["size", "mean", "median"]).round(3).reset_index().to_dict("records")
h1["bands"] = {str(b): summ(g.A2) for b, g in A.groupby("band")}
h1["trim_1_99"] = round(float(A.A2.clip(*np.percentile(A.A2, [1, 99])).mean()), 3)
top20 = A.groupby("tk").A2.sum().sort_values(ascending=False).index[:20]; h1["wo_top20"] = round(float(A[~A.tk.isin(top20)].A2.mean()), 3)
if h1["STOP"]: h1["verdict"] = "NULL (first test STOP)"
RES["H1_DSR14"] = h1; log("H1", h1["MINE"], h1["VERIFY"], h1["verdict"], h1["block_bound"])
# ---------- H2
h2 = {}
for w, m_a, m_c in (("MINE", A.M, C.M), ("VERIFY", A.V, C.V)):
    h2[w] = {"DSR14": summ(A[m_a].A2), "CTRL": summ(C[m_c].A2)}; h2[w]["diff"] = round(h2[w]["DSR14"]["mean"] - h2[w]["CTRL"]["mean"], 3)
h2["first_test_MINE"] = h2["MINE"]["diff"]; h2["STOP"] = bool(h2["MINE"]["diff"] < 0.25)
diff = float(A.A2.mean() - C.A2.mean()); bb, pj = joint_block(A.A2.values, A.d.values, C.A2.values, C.d.values, ALPHA)
ya = A.groupby("yr").A2.mean(); yc = C.groupby("yr").A2.mean(); yd = (ya - yc).dropna()
h2.update({"delta": round(diff, 3), "block_bound": round(bb, 3), "p_block": round(pj, 4), "years_sign": f"{int((yd > 0).sum())}/{len(yd)}",
           "yearly_diff": yd.round(3).to_dict()})
ok2 = diff >= 0.3 and bb > 0 and h2["MINE"]["diff"] > 0 and h2["VERIFY"]["diff"] > 0 and (yd > 0).sum() >= 10
h2["verdict"] = "NULL (first test STOP)" if h2["STOP"] else ("SUPPORTED" if ok2 else "NULL")
RES["H2_DSR14_vs_CTRL"] = h2; log("H2", h2["MINE"]["diff"], h2["VERIFY"]["diff"], h2["verdict"], bb)
# ---------- descriptive
X = A.assign(seq=A.seqs.str.split(r" \| ")).explode("seq")
rows = []
for s, g in X.groupby("seq"):
    rows.append({"seq": s, **summ(g.A2), "MINE": summ(g[g.M].A2)["mean"], "VERIFY": summ(g[g.V].A2)["mean"],
                 "years_pos": f"{int((g.groupby('yr').A2.mean() > 0).sum())}/{g.yr.nunique()}", "days": int(g.d.nunique()),
                 "p_day": round(p_day(g.A2.values, g.d.values), 4)})
R = pd.DataFrame(rows).sort_values("p_day"); m = len(R); R["bh_rank"] = np.arange(1, m + 1)
R["bh_pass_0.05"] = R.p_day <= 0.05 * R.bh_rank / m; R["bh_pass_0.05"] = R["bh_pass_0.05"][::-1].cummax()[::-1]
RES["per_rule"] = R.to_dict("records")
TOP2 = ["-T4L3 Z9L25 -T3L12", "Z1GL46 Z2GL46 -T5L46"]; g = X[X.seq.isin(TOP2)].drop_duplicates(["sym", "d"])
RES["top2_dsr1"] = {"all": summ(g.A2), "MINE": summ(g[g.M].A2), "VERIFY": summ(g[g.V].A2), "years_pos": f"{int((g.groupby('yr').A2.mean() > 0).sum())}/{g.yr.nunique()}"}
C2 = C.assign(depth=C.seqs.str.split(r" \| ").map(lambda s: max(len(x.split()) for x in s)))
RES["ctrl_by_depth"] = {str(k): summ(g.A2) for k, g in C2.groupby("depth")}
RES["ctrl_bands"] = {str(b): summ(g.A2) for b, g in C.groupby("band")}
try:
    import duckdb
    spy = duckdb.sql("select d, close from '/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet' where sym = 'SPY' order by d").df()
    if len(spy) > 500:
        spy["bull"] = spy.close > spy.close.ewm(span=200, adjust=False).mean(); bull = dict(zip(spy.d.astype(str), spy.bull))
        A2_ = A.assign(bull=A.d.map(bull)); RES["spy_regime"] = {str(k): summ(g.A2) for k, g in A2_.groupby("bull")}
    else: RES["spy_regime"] = "SPY not in the stitched frame"
except Exception as e: RES["spy_regime"] = f"n/a: {e}"
nk = sum(1 for t in ("H1_DSR14", "H2_DSR14_vs_CTRL") if RES[t]["verdict"] == "SUPPORTED")
RES["verdict"] = f"{nk}/2"; RES["k"] = 2
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("DONE", RES["verdict"]); print(json.dumps({k: RES[k] for k in ("H1_DSR14", "H2_DSR14_vs_CTRL")}, default=str)[:3000])
print(R[["seq", "n", "mean", "median", "MINE", "VERIFY", "years_pos", "p_day", "bh_pass_0.05"]].to_string())
