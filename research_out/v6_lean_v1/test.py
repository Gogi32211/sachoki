"""V6_LEAN_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/v6_lean_v1/test.py <seal16> > research_out/v6_lean_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
from book2 import block_bound, day_bound  # noqa: E402
from analytics.engine import Store  # noqa: E402
from analytics import paths  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = SPEC["tests"]["alpha"]; WIN = SPEC["windows"]
for v, h16 in (("edge_hist_v1", "0c7f00d490a91e9c"), ("edge_hist_v2", "ab3fa3cc334b2c9c")):
    assert hashlib.sha256(open(f"{RO}/{v}/fires.parquet", "rb").read()).hexdigest()[:16] == h16, v
st = Store.get(); assert st.built == "2026-11-10T09:22:40", st.built
N = st.N; days = st.days; ND = len(days)
day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid); A = np.asarray(st.Akind["book60"], np.float64)
ok = np.asarray(st.elig).astype(bool) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
rs = np.asarray(st.dense_arr("C:rs")); band = np.asarray(st.dense_arr("C:band")).astype(np.int64)
on = rs == 1; cstart = np.r_[True, tid[1:] != tid[:-1]]
start = on & (cstart | ~np.r_[False, on[:-1]])
idx = np.arange(N); last_start = np.maximum.accumulate(np.where(start, idx, 0))
AGE = np.where(on, idx - last_start + 1, 0); RS21 = AGE >= 21
log("lake", st.built, "rows", N, "ok", int(ok.sum()), "RS21 share of ok", round(float(RS21[ok].mean()), 3))

# ---- fires → lake rows on (raw symbol, date)
t = pq.read_table(paths.BARS, columns=["sym"], read_dictionary=["sym"]).column("sym").combine_chunks()
dic = np.array([str(s).split("~")[0].upper() for s in t.dictionary.to_pylist()], dtype=object)
code_of = {}
for i, s in enumerate(dic):
    code_of.setdefault(s, []).append(i)
si = np.asarray(t.indices).astype(np.int64)
nm_code = pd.factorize(dic)[0]                       # name id per dictionary entry (several entries may share a name)
key = nm_code[si] * ND + day
order = np.argsort(key, kind="stable"); ks = key[order]
dup = int((ks[1:] == ks[:-1]).sum())
FI = pd.concat([pd.read_parquet(f"{RO}/{v}/fires.parquet") for v in ("edge_hist_v1", "edge_hist_v2")]).drop_duplicates()
name_id = {s: int(nm_code[ix[0]]) for s, ix in code_of.items()}
fn = FI.ticker.astype(str).str.upper().map(name_id); fd = np.searchsorted(days, FI.d.astype(str).to_numpy())
okj = fn.notna().to_numpy() & (fd < ND) & (days[np.minimum(fd, ND - 1)] == FI.d.astype(str).to_numpy())
fk = np.where(okj, fn.fillna(0).to_numpy(np.int64) * ND + fd, -1)
p = np.searchsorted(ks, fk); p = np.minimum(p, len(ks) - 1); hit = okj & (ks[p] == fk)
FI["row"] = np.where(hit, order[p], -1)
log("fires", len(FI), "joined", round(float(hit.mean()), 4), "dup (name, day) keys", dup)
FI = FI[FI.row >= 0]
CF = np.zeros(N, bool); DR = np.zeros(N, bool); POOL = np.zeros(N, bool)
CF[FI.row[FI.setup == "🧊Coil-Floor"].to_numpy()] = True
DR[FI.row[FI.setup.str.contains("🕐DR", regex=False)].to_numpy()] = True
POOL[FI.row.to_numpy()] = True
V6 = RS21.astype(np.int8) + CF + DR

# ---- windows, cells
wday = np.full(ND, -1, np.int8)
for k, w in enumerate(("MINE", "VERIFY")):
    lo = int(np.searchsorted(days, WIN[w][0])); hi = int(np.searchsorted(days, WIN[w][1], side="right")) - 1
    wday[lo:max(lo, hi - 61) + 1] = k
WD = wday[day]; U = ok & (WD >= 0)
B = pq.read_table(paths.BARS, columns=["close", "atr_14"]).to_pandas(); c = B.close.to_numpy(float); atr = B.atr_14.to_numpy(float); del B
with np.errstate(invalid="ignore", divide="ignore"):
    ap = np.where(c > 0, atr / c, np.nan)
U &= np.isfinite(ap) & (band >= 0)
u = np.flatnonzero(U)
q = pd.Series(ap[u]).groupby(day[u]).rank(pct=True).to_numpy()
YR = np.array([int(x[:4]) for x in days], np.int64)
CELL = np.full(N, -1, np.int64); CELL[u] = ((YR[day[u]] - 2003) * 3 + band[u]) * 5 + np.minimum((q * 5).astype(np.int64), 4)
NC = int(CELL.max()) + 1
Du = days[day[u]]
log("universe rows", len(u), "days", len(np.unique(day[u])), "V6 dist", np.bincount(V6[u], minlength=4).tolist(), "pool rows", int(POOL[u].sum()))


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def h1_x(cf, dr, rows=u):
    v6 = RS21[rows].astype(np.int8) + cf[rows] + dr[rows]
    base = RS21[rows] & ~cf[rows] & ~dr[rows]; arm = v6 >= 2
    cs = np.bincount(CELL[rows][base], A[rows][base], NC); cn = np.bincount(CELL[rows][base], minlength=NC)
    mu = np.where(cn > 0, cs / np.maximum(cn, 1), np.nan)[CELL[rows][arm]]
    k = np.isfinite(mu)
    return rows[arm][k], A[rows][arm][k] - mu[k]


def h2_d(cf, dr, rows=None):
    rows = u[POOL[u]] if rows is None else rows
    v6 = RS21[rows].astype(np.int8) + cf[rows] + dr[rows]; top = v6 >= 2
    dd = day[rows]
    s1 = np.bincount(dd[top], A[rows][top], ND); n1 = np.bincount(dd[top], minlength=ND)
    s0 = np.bincount(dd[~top], A[rows][~top], ND); n0 = np.bincount(dd[~top], minlength=ND)
    both = (n1 > 0) & (n0 > 0)
    return np.flatnonzero(both), s1[both] / n1[both] - s0[both] / n0[both]


def summarise_h1(er, x):
    d = days[day[er]]; w = WD[er]
    out = {"n": int(len(x)), "days": int(len(np.unique(d))), "tickers": int(len(np.unique(tid[er]))), "delta": r3(x.mean()),
           "MINE": r3(x[w == 0].mean()) if (w == 0).any() else None, "VERIFY": r3(x[w == 1].mean()) if (w == 1).any() else None,
           "block_bound": r3(block_bound(x, d, ALPHA, +1)), "day_bound": r3(day_bound(x, d, ALPHA, +1))}
    yr = pd.Series(x).groupby(d.astype("U4")).agg(["mean", "size"])
    out["years"] = yr.round(3).to_dict("index"); yp = yr[yr["size"] >= 10]["mean"]
    out["years_positive"] = f"{int((yp > 0).sum())}/{len(yp)}"
    top = pd.Series(tid[er]).value_counts().index[:20]; k = ~np.isin(tid[er], top); out["top20_removed"] = r3(x[k].mean())
    out["bands"] = {bn: r3(x[band[er] == b].mean()) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    return out


def summarise_h2(dI, diff):
    d = days[dI]; w = wday[dI]
    out = {"paired_days": int(len(diff)), "delta": r3(diff.mean()), "MINE": r3(diff[w == 0].mean()), "VERIFY": r3(diff[w == 1].mean()),
           "block_bound": r3(block_bound(diff, d, ALPHA, +1)), "day_bound": r3(day_bound(diff, d, ALPHA, +1))}
    yr = pd.Series(diff).groupby(d.astype("U4")).agg(["mean", "size"])
    out["years"] = yr.round(3).to_dict("index"); yp = yr[yr["size"] >= 10]["mean"]
    out["years_positive"] = f"{int((yp > 0).sum())}/{len(yp)}"
    return out


res = {"spec": f"seal {SEAL}", "lake": st.built, "tests": {}, "descriptive": {}}
er, x = h1_x(CF, DR); T1 = summarise_h1(er, x)
pr = u[POOL[u]]; top_rows = pr[(RS21[pr].astype(int) + CF[pr] + DR[pr]) >= 2]
T1["arm_tickers"] = int(len(np.unique(tid[er]))); res["tests"]["H1"] = T1
dI, diff = h2_d(CF, DR); T2 = summarise_h2(dI, diff)
T2["top_tickers"] = int(len(np.unique(tid[top_rows]))); T2["top_days"] = int(len(np.unique(day[top_rows]))); res["tests"]["H2"] = T2
v6days = int(len(np.unique(day[u][V6[u] >= 2])))
FT = {"H1_MINE_delta": T1["MINE"], "V6ge2_days": v6days}
FT["STOP"] = bool(T1["MINE"] is None or T1["MINE"] < SPEC["first_test_threshold"] or v6days < 200)
res["first_test"] = FT
log("H1", json.dumps({k: T1[k] for k in ("n", "days", "tickers", "delta", "MINE", "VERIFY", "block_bound", "day_bound", "years_positive", "top20_removed")}))
log("H2", json.dumps({k: T2[k] for k in ("paired_days", "delta", "MINE", "VERIFY", "block_bound", "day_bound", "years_positive", "top_tickers")}))
log("first test", FT)

# ---- placebo: permute CF and DR within day (H1: over the universe; H2: within the day's pool)
rng = np.random.default_rng(SPEC["seed"])


def perm_within(mask, rows):
    """random re-draw of mask[rows] keeping each day's count."""
    dd = day[rows]; r = rng.random(len(rows))
    o = np.lexsort((r, dd)); dso = dd[o]
    first = np.r_[0, np.flatnonzero(dso[1:] != dso[:-1]) + 1]; cnt = np.bincount(dd[mask[rows]], minlength=ND)
    rank = np.arange(len(rows)) - np.repeat(first, np.diff(np.r_[first, len(rows)]))
    sel = rank < cnt[dso]
    out = np.zeros(N, bool); out[rows[o[sel]]] = True
    return out


P1, P2 = [], []
for b_ in range(200):
    c1, d1 = perm_within(CF, u), perm_within(DR, u)
    P1.append(float(h1_x(c1, d1)[1].mean()))
    c2, d2 = perm_within(CF, pr), perm_within(DR, pr)
    P2.append(float(h2_d(c2, d2, pr)[1].mean()))
    if b_ % 50 == 49:
        log("placebo", b_ + 1, "H1 p95", r3(np.percentile(P1, 95)), "H2 p95", r3(np.percentile(P2, 95)))
for h, P, T in (("H1", P1, T1), ("H2", P2, T2)):
    T["placebo"] = {"p50": r3(np.percentile(P, 50)), "p95": r3(np.percentile(P, 95)), "share_ge_real": r3(np.mean(np.array(P) >= (T["delta"] or 0)))}
    days_ok = (T.get("days", 0) >= 200 and T.get("tickers", 0) >= 100) if h == "H1" else (T["paired_days"] >= 200 and T["top_tickers"] >= 100)
    d = T["delta"] or -9
    ok_ = (d >= 0.19 and (T["block_bound"] or -9) > 0 and (T["MINE"] or -9) > 0 and (T["VERIFY"] or -9) > 0
           and d > T["placebo"]["p95"] and days_ok)
    T["verdict"] = ("NULL (first-test STOP)" if FT["STOP"] else "SUPPORTED" if ok_ else
                    "WEAK" if d >= 0.095 and (T["day_bound"] or -9) > 0 else "NULL")

# ---- descriptive
R = pq.read_table(paths.OUTCOMES, columns=["R_book60"]).column(0).to_numpy(zero_copy_only=False).astype(np.float64)


def lev(m):
    r = u[m[u]]
    if len(r) < 20:
        return {"n": int(len(r))}
    return {"n": int(len(r)), "days": int(len(np.unique(day[r]))), "A": r3(A[r].mean()), "A_median": r3(np.median(A[r])),
            "A_MINE": r3(A[r][WD[r] == 0].mean()), "A_VERIFY": r3(A[r][WD[r] == 1].mean()), "raw": r3(np.nanmean(R[r])),
            "raw_median": r3(np.nanmedian(R[r])), "up": r3(np.nanmean(R[r] > 0) * 100)}


res["descriptive"]["V6_levels"] = {str(k): lev(V6 == k) for k in range(4)}
res["descriptive"]["components_alone"] = {"RS21 only": lev(RS21 & ~CF & ~DR), "CF only": lev(CF & ~RS21 & ~DR), "DR only": lev(DR & ~RS21 & ~CF),
                                          "RS21+CF": lev(RS21 & CF), "RS21+DR": lev(RS21 & DR), "CF+DR": lev(CF & DR), "none": lev((V6 == 0))}
res["descriptive"]["pool_by_V6"] = {str(k): lev(POOL & (V6 == k)) for k in range(4)}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("levels", json.dumps({k: (v.get("A"), v.get("n")) for k, v in res["descriptive"]["V6_levels"].items()}))
log("done", {h: (t["delta"], t["block_bound"], t["placebo"]["p95"], t["verdict"]) for h, t in res["tests"].items()})
