"""V4_HIST20_V1 — sealed test. usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/v4_hist20_v1/test.py <seal16> > research_out/v4_hist20_v1/test.out 2>&1"""
import hashlib, json, os, re, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb  # noqa: E401
from scipy import sparse  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3, block_bound, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; BAR = 0.19
HV4 = f"{ROOT}/data/hist/v4_signals_hist.parquet"; PV4 = f"{ROOT}/data/v4_signals.parquet"

bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); n = bk.n; D = bk.D; tk = bk.tk
log("frame", n, bk.protocol)
# ── outcome: h20 raw (and h5 / h10), next-open entry, inside the stitched series ──
ent = bk.o[np.minimum(np.arange(n) + 1, n - 1)].astype(float)


def hz(h_):
    i = np.arange(n); j = i + h_; g = j < bk.ends_of; x = np.full(n, np.nan); x[g] = (bk.c[j[g]] / ent[g] - 1) * 100
    x[~bk.ok] = np.nan; return x


H20, H5, H10 = hz(20), hz(5), hz(10); R60 = np.where(bk.ok, bk.R2, np.nan)
# ── universe ──
dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
# ── V4 join: hist by series (<= 2021-12-31), prod by raw symbol (>= 2022-01-01) ──
con = duckdb.connect(); con.execute("SET memory_limit='5GB'"); con.execute("SET temp_directory='/Volumes/QUANT_RESEARCH/tmp_duckdb_hist'")
V4 = np.full(n, np.nan); EDGE = np.zeros(n, bool)
for f, by, w in ((HV4, "series", "date >= '2004-01-02' and date <= '2021-12-31'"), (PV4, "sym", "date >= '2022-01-01'")):
    V = con.execute(f"select ticker, date, v4_score_build s, contains(' '||coalesce(v4_keys,'')||' ', ' uf_edge_any ') e from '{f}' where {w}").fetchdf()
    r = bk.rows_of(by, V.ticker.to_numpy(), V.date.to_numpy()); g = r >= 0
    log("v4 join", os.path.basename(f), f"{g.mean() * 100:.2f} % of V4 rows matched")
    V4[r[g]] = V.s.to_numpy(float)[g]; EDGE[r[g]] = V.e.to_numpy(bool)[g]; del V
HAS = np.isfinite(V4) & np.isfinite(H20)
U = L500 & HAS; UALL = bk.ok & HAS
log("universe liquid-500 rows", int(U.sum()), "share of L500 with V4", round(float(HAS[L500].mean()), 4), "all-liquid rows", int(UALL.sum()))

# ── helpers ──
dix = np.unique(D, return_inverse=True)[1]; ND = dix.max() + 1
cell = dix.astype(np.int64) * 15 + bk.band.astype(np.int64) * 5 + np.minimum(bk.aq(np.arange(n)), 4).astype(np.int64)


def demean(y, base, key):
    k = base & np.isfinite(y); nb = int(key.max()) + 1
    s = np.bincount(key[k], y[k], nb); w = np.bincount(key[k], minlength=nb).astype(float)
    with np.errstate(invalid="ignore", divide="ignore"):
        mu = s / w
    return y - mu[key]


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def win_mask(w):
    m = np.zeros(n, bool); idx = np.flatnonzero(UALL); m[idx] = bk.in_window(idx, *WIN[w]); return m


WM = {w: win_mask(w) for w in WIN}; HIST = WM["MINE"] | WM["VERIFY"]


def wstat(ev, Mx, A2=None, M60=None):
    rr = np.flatnonzero(ev)
    if len(rr) < 20:
        return {"n": int(len(rr))}
    x = Mx[rr]; dm = pd.Series(x).groupby(D[rr]).mean()
    out = {"n": int(len(rr)), "days": int(len(dm)), "tickers": int(len(np.unique(tk[rr]))), "M": r3(x.mean()), "M_daymean": r3(dm.mean()),
           "M_median": r3(np.median(x)), "raw": r3(H20[rr].mean()), "raw_median": r3(np.median(H20[rr])), "up": r3((H20[rr] > 0).mean() * 100)}
    if A2 is not None:
        out["A2"] = r3(np.nanmean(A2[rr]))
    if M60 is not None:
        out["book60_M"] = r3(np.nanmean(M60[rr]))
    return out


def measure(arm, uni, side=1, full=False):
    """arm vs the same-day mean of universe rows NOT in the arm."""
    base = uni & ~arm; M = demean(H20, base, dix); ev = uni & arm
    res = {"share": r3(ev[HIST].sum() / max(uni[HIST].sum(), 1))}
    A2 = demean(H20, base, cell) if full else None; M60 = demean(R60, base & np.isfinite(R60), dix) if full else None
    for w in WIN:
        res[w] = wstat(ev & WM[w], M, A2, M60)
    res["pooled"] = wstat(ev & HIST, M, A2, M60)
    return res, M, ev


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
ARMS = {"H1": (V4 >= 60, 1), "H2": (V4 >= 90, 1), "H3": (V4 < 0, -1)}
for h, (arm, side) in ARMS.items():
    T, M, ev = measure(arm, U, side, full=True); T["arm"] = SPEC["tests"][h]["arm"]; T["side"] = side
    mi = T["MINE"].get("M"); T["first_test"] = {"MINE_M": mi, "STOP": bool(mi is None or side * mi < FT)}
    pe = np.flatnonzero(ev & HIST)
    v3 = verdict_v3(H20[pe], M[pe], D[pe], tk[pe], ALPHA, side, a2=demean(H20, U & ~arm, cell)[pe])
    T["v3"] = v3; pm = T["pooled"]["M"]; ve = T["VERIFY"].get("M")
    size = T["pooled"]["days"] >= 200 and T["pooled"]["tickers"] >= 100
    T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else
                    "SUPPORTED" if side * pm >= BAR and side * v3["block_bound"] > 0 and ve is not None and side * ve > 0 and size else
                    "WEAK" if side * pm >= BAR / 2 and side * v3["day_bound"] > 0 else "NULL")
    hp = np.flatnonzero(ev & HIST); top = pd.Series(tk[hp]).value_counts().index[:20]
    T["bands"] = {bn: wstat(ev & HIST & (bk.band == b), M) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    T["top20_removed"] = wstat(ev & HIST & ~np.isin(tk, top), M)
    T["years"] = pd.Series(M[hp]).groupby(D[hp].astype("U4")).mean().round(3).to_dict()
    T["raw_h"] = {f"h{h_}": r3(np.nanmean(x[hp])) for h_, x in ((5, H5), (10, H10), (20, H20))}
    res["tests"][h] = T
    log(h, T["arm"], T["verdict"], "MINE", mi, "VERIFY", ve, "pooled", T["pooled"], "bb", v3["block_bound"], "db", v3["day_bound"],
        "eras", [(e["era"], e.get("mkt")) for e in v3["eras"]], "HOLDOUT", T["HOLDOUT"].get("M"))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

# ── descriptive: band table, app green, all-liquid, edge controls ──
DS = res["descriptive"]
BANDS = [("<0", V4 < 0), ("0-10", (V4 >= 0) & (V4 < 10)), ("10-25", (V4 >= 10) & (V4 < 25)), ("25-45", (V4 >= 25) & (V4 < 45)),
         ("45-60", (V4 >= 45) & (V4 < 60)), ("60-90", (V4 >= 60) & (V4 < 90)), ("90-120", (V4 >= 90) & (V4 < 120)), (">=120", V4 >= 120),
         (">45 app green", V4 > 45)]
DS["bands"] = {}
for bn, m in BANDS:
    T, _, _ = measure(m, U); DS["bands"][bn] = {w: T[w].get("M") for w in ("MINE", "VERIFY", "HOLDOUT")} | {"pooled": T["pooled"], "share": T["share"]}
log("bands", {bn: (v["pooled"].get("M"), v["MINE"], v["VERIFY"], v["HOLDOUT"]) for bn, v in DS["bands"].items()})
DS["all_liquid"] = {}
for h, (arm, side) in ARMS.items():
    T, _, _ = measure(arm, UALL); DS["all_liquid"][h] = {w: T[w].get("M") for w in WIN} | {"pooled": T["pooled"]}
log("all-liquid", {h: (v["pooled"].get("M"), v["MINE"], v["VERIFY"], v["HOLDOUT"]) for h, v in DS["all_liquid"].items()})
DS["edge"] = {}
for h, (arm, side) in ARMS.items():
    g = {}
    for nm, m in ((f"{h}∧edge", arm & EDGE), (f"{h}∧¬edge", arm & ~EDGE), (f"¬{h}∧edge", ~arm & EDGE), ("edge (any V4)", EDGE)):
        T, _, _ = measure(m, U); g[nm] = {w: T[w].get("M") for w in WIN} | {"pooled": T["pooled"]}
    DS["edge"][h] = g
log("edge", {h: {k: v["pooled"].get("M") for k, v in g.items()} for h, g in DS["edge"].items()})


# ── rank IC per day (Spearman V4 vs h20) on the primary universe ──
def rank_ic(score, uni):
    m = uni & np.isfinite(score); s = pd.Series(score[m]); y = pd.Series(H20[m]); d = pd.Series(dix[m])
    rs = s.groupby(d.values).rank(); ry = y.groupby(d.values).rank()
    rs = rs - rs.groupby(d.values).transform("mean"); ry = ry - ry.groupby(d.values).transform("mean")
    num = (rs * ry).groupby(d.values).sum(); den = np.sqrt((rs ** 2).groupby(d.values).sum() * (ry ** 2).groupby(d.values).sum())
    ic = (num / den).replace([np.inf, -np.inf], np.nan).dropna(); return ic


ic = rank_ic(V4, U); dd = np.unique(D)[ic.index.to_numpy()]
DS["rank_ic"] = {}
for w, (lo, hi) in WIN.items():
    x = ic[(dd >= lo) & (dd <= hi)]; DS["rank_ic"][w] = {"mean": round(float(x.mean()), 4), "icir": round(float(x.mean() / x.std()), 3), "days": int(len(x)),
                                                        "pos_share": round(float((x > 0).mean()), 3)}
log("rank IC", DS["rank_ic"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)

# ── keys for the primary universe 2004-21: placebo + leave-out ──
W = {m.group(1): int(m.group(2)) for m in re.finditer(r"^\s*([A-Za-z0-9_]+):\s*(-?\d+),", open(f"{ROOT}/frontend/src/lib/v4Weights.js").read(), re.M)}
KEYS = list(W); KI = {k: i for i, k in enumerate(KEYS)}; WV = np.array([W[k] for k in KEYS], float)
UH = np.flatnonzero(U & (D <= "2021-12-31"))
Q = pd.DataFrame({"series": bk.B.series.to_numpy()[UH], "d": D[UH], "row": UH})
con.register("q", Q)
K = con.execute(f"select q.row, v.v4_keys from q join '{HV4}' v on v.ticker = q.series and v.date = q.d").fetchdf()
log("keys fetched", len(K), "of", len(UH))
rows_l, cols_l = [], []
for a in range(0, len(K), 250_000):
    part = K.iloc[a:a + 250_000]; ex = part.v4_keys.fillna("").str.split(" ").explode(); ci = ex.map(KI); g = ci.notna().to_numpy()
    rows_l.append(part.row.to_numpy()[np.repeat(np.arange(len(part)), part.v4_keys.fillna("").str.split(" ").str.len().to_numpy())][g]); cols_l.append(ci.to_numpy()[g].astype(np.int64))
pos = np.full(n, -1, np.int64); pos[K.row.to_numpy()] = np.arange(len(K))
X = sparse.csr_matrix((np.ones(sum(len(c) for c in cols_l), np.float32), (pos[np.concatenate(rows_l)], np.concatenate(cols_l))), shape=(len(K), len(KEYS)))
X.data[:] = 1
chk = X @ WV; log("score rebuild parity", round(float((chk == V4[K.row.to_numpy()]).mean()), 5))
UK = np.zeros(n, bool); UK[K.row.to_numpy()] = True; UKH = UK & HIST


def arm_by_share(score_rows, share, top, seed):
    rng = np.random.default_rng(seed); s = score_rows + rng.random(len(score_rows)) * 1e-3
    q = np.quantile(s, 1 - share) if top else np.quantile(s, share)
    m = np.zeros(n, bool); m[K.row.to_numpy()] = (s >= q) if top else (s <= q); return m


DS["placebo"] = {}
real = {h: res["tests"][h]["pooled"]["M"] for h in ARMS}
shares = {h: float((arm & UKH).sum() / UKH.sum()) for h, (arm, _) in ARMS.items()}
pl = {h: [] for h in ARMS}
rng = np.random.default_rng(SPEC["seed"])
for b in range(20):
    sc = X @ rng.permutation(WV)
    for h, (arm, side) in ARMS.items():
        m = arm_by_share(sc, shares[h], side > 0, SPEC["seed"] + b)
        T, _, _ = measure(m, UK); pl[h].append(T["pooled"].get("M"))
for h, (arm, side) in ARMS.items():
    p = np.array([x for x in pl[h] if x is not None], float)
    DS["placebo"][h] = {"real_M": real[h], "share": round(shares[h], 4), "placebo_mean": r3(p.mean()), "placebo_p95": r3(np.percentile(p, 95 if side > 0 else 5)),
                        "share_placebo_beyond_real": round(float((side * p >= side * real[h]).mean()), 3), "draws": [r3(x) for x in p]}
log("placebo", {h: {k: v for k, v in d.items() if k != "draws"} for h, d in DS["placebo"].items()})
LO = np.array([k.startswith(("x_anat_", "x_turn_echo_")) for k in KEYS]); sc_lo = X @ np.where(LO, 0, WV)
V4LO = np.full(n, np.nan); V4LO[K.row.to_numpy()] = sc_lo
DS["leave_out_anat_turnecho"] = {}
for h, thr in (("H1", lambda v: v >= 60), ("H2", lambda v: v >= 90), ("H3", lambda v: v < 0)):
    T, _, _ = measure(thr(V4LO) & UK, UK); DS["leave_out_anat_turnecho"][h] = {w: T[w].get("M") for w in ("MINE", "VERIFY")} | {"pooled": T["pooled"]}
log("leave-out ▽△/turn-echo", {h: (v["pooled"].get("M"), v["MINE"], v["VERIFY"]) for h, v in DS["leave_out_anat_turnecho"].items()})
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
