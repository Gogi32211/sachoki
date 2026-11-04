"""VARIANT_SWITCH_V1 — the sealed test (spec.json / SPEC.md). Needs data/fam.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/variant_switch_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21                                                          # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261124)
SPEC = json.load(open(f"{H}/spec.json")); FAM = {k: v for k, v in SPEC["families"].items() if k != "note"}
WIN = SPEC["windows"]; ALPHA = 0.05 / 2
bk = Book21(first="2004-01-02", last="2026-10-28")
X = pd.read_parquet(f"{H}/data/fam.parquet")
r = bk.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy())
log("fires", len(X), "on frame", round(float((r >= 0).mean()), 4))
X = X[r >= 0].copy(); X["r"] = r[r >= 0]
X = X[bk.ok[X.r] & np.isfinite(bk.A2[X.r])]; X["a"] = bk.A2[X.r]
X["m"] = X.d.str[:7]
DM = X.groupby(["family", "setup", "d", "m"]).a.mean().reset_index()                      # day-mean per option
MS = DM.groupby(["family", "setup", "m"]).a.agg(["sum", "count"]).reset_index()           # month sum of day-means, days
MONTHS = pd.period_range("2004-01", "2021-09", freq="M").astype(str).tolist()
MI = {m: i for i, m in enumerate(MONTHS)}
log("option-months", len(MS))

# arrays: family → option × month (sum, count)
ARR = {}
for fam, opts in FAM.items():
    S_ = np.zeros((len(opts), len(MONTHS))); C_ = np.zeros((len(opts), len(MONTHS)))
    g = MS[MS.family == fam]
    for _, row in g.iterrows():
        if row.m in MI and row.setup in opts:
            S_[opts.index(row.setup), MI[row.m]] = row["sum"]; C_[opts.index(row.setup), MI[row.m]] = row["count"]
    ARR[fam] = (S_, C_)


def decide(fam, i):
    """scores on training months i-15 .. i-4; returns (eligible option indices, scores)."""
    S_, C_ = ARR[fam]
    lo, hi = i - 15, i - 3                                                                  # python slice end-exclusive: m-15 .. m-4
    if lo < 0:
        return None
    s, c = S_[:, lo:hi].sum(1), C_[:, lo:hi].sum(1)
    sc = np.where(c > 0, s / np.maximum(c, 1), np.nan)
    elig = [j for j in range(len(sc)) if (c[j] >= 20 and np.isfinite(sc[j])) or j == 0]
    return elig, sc


REC = []                                                                                    # one row per family-month
for fam in FAM:
    S_, C_ = ARR[fam]
    for i, m in enumerate(MONTHS):
        if C_[0, i] == 0:
            continue                                                                        # parent did not fire
        dz = decide(fam, i)
        if dz is None:
            continue
        elig, sc = dz
        best = max(elig, key=lambda j: (sc[j] if np.isfinite(sc[j]) else -1e9, j == 0))
        h1 = best if (np.isfinite(sc[best]) and sc[best] > (sc[0] if np.isfinite(sc[0]) else -1e9)) else 0
        h2 = h1 if (np.isfinite(sc[0]) and sc[0] < 0) else 0
        val = np.where(C_[:, i] > 0, S_[:, i] / np.maximum(C_[:, i], 1), np.nan)
        allv = np.nanmean(val[elig]) if np.isfinite(val[elig]).any() else np.nan
        REC.append({"family": fam, "m": m, "i": i, "parent": val[0], "h1": h1, "h2": h2, "v1": val[h1], "v2": val[h2],
                    "eqw": allv, "elig": elig, "vals": val, "parent_score": sc[0], "best_score": sc[h1]})
R_ = pd.DataFrame(REC)
R_["d1"] = R_.v1 - R_.parent; R_["d2"] = R_.v2 - R_.parent
R_["sw1"] = R_.h1 != 0; R_["sw2"] = R_.h2 != 0
log("family-months", len(R_), "H1 switched", int(R_.sw1.sum()), "H2 switched", int(R_.sw2.sum()),
    "dropped (choice did not fire)", int(R_.sw1.sum() - R_[R_.sw1].d1.notna().sum()), int(R_.sw2.sum() - R_[R_.sw2].d2.notna().sum()))


def inwin(m, w):
    a, b = WIN[w]; return (m >= a) & (m <= b)


def block_lo(df, col, a=ALPHA):
    ms = sorted(df.m.unique()); pos = {m: k for k, m in enumerate(ms)}; arr = df.assign(k=df.m.map(pos))
    by = arr.groupby("k")[col].agg(["sum", "count"]); S_ = by["sum"].reindex(range(len(ms))).fillna(0).to_numpy(); C_ = by["count"].reindex(range(len(ms))).fillna(0).to_numpy()
    out = []
    nb = int(np.ceil(len(ms) / 6))
    for _ in range(5000):
        st = rng.integers(0, max(1, len(ms) - 6), nb); ix = np.concatenate([np.arange(s, s + 6) for s in st])[:len(ms)]
        out.append(S_[ix].sum() / max(C_[ix].sum(), 1))
    return float(np.percentile(out, 100 * a))


def placebo(df_all, rule, obs, n=1000):
    """same rule with the choice replaced by a uniformly random eligible option (H1: every family-month; H2: only when it switches)."""
    res = []
    for _ in range(n):
        dd = []
        for _, row in df_all.iterrows():
            if rule == 2 and not row.sw2:
                continue
            j = rng.choice(row.elig)
            v = row.vals[j]
            if np.isfinite(v):
                dd.append(v - row.parent)
        res.append(np.mean(dd) if dd else np.nan)
    res = np.array(res)
    return float(np.mean(res >= obs)), [round(float(np.nanpercentile(res, q)), 3) for q in (5, 50, 95)]


OUT = {"seal": SEAL, "family_months": int(len(R_))}
for name, col, sw in (("H1_ALWAYS_BEST", "d1", None), ("H2_SWITCH_WHEN_BAD", "d2", "sw2")):
    base = R_ if sw is None else R_[R_[sw]]
    base = base[base[col].notna()]
    rec = {}
    for w in ("MINE", "VERIFY"):
        b = base[inwin(base.m, w)]
        rec[w] = {"n": int(len(b)), "delta": round(float(b[col].mean()), 3) if len(b) else None}
    mv = base[inwin(base.m, "MINE") | inwin(base.m, "VERIFY")]
    pooled = float(mv[col].mean())
    lo = block_lo(mv, col)
    yrs = mv.groupby(mv.m.str[:4])[col].mean()
    pv, pq = placebo(R_[inwin(R_.m, "MINE") | inwin(R_.m, "VERIFY")], 1 if sw is None else 2, pooled, n=1000)
    stop = rec["MINE"]["delta"] is None or rec["MINE"]["delta"] < 0.25
    sup = (pooled >= 0.5 and lo > 0 and rec["MINE"]["delta"] > 0 and (rec["VERIFY"]["delta"] or 0) > 0 and (yrs > 0).sum() >= 12 and pv < ALPHA)
    weak = pooled >= 0.3 and lo > 0
    rec.update({"pooled": round(pooled, 3), "block_lo": round(lo, 3), "years_pos": f"{int((yrs > 0).sum())}/{len(yrs)}",
                "years": {k: round(float(v), 2) for k, v in yrs.items()}, "placebo_p": round(pv, 4), "placebo_p5_50_95": pq,
                "same_sign_next_year": round(float(np.mean(np.sign(yrs.to_numpy()[:-1]) == np.sign(yrs.to_numpy()[1:]))), 2),
                "first_test_STOP": bool(stop), "verdict": "STOP" if stop else ("SUPPORTED" if sup else ("WEAK" if weak else "NULL"))})
    if sw is not None:
        allfm = R_[(inwin(R_.m, "MINE") | inwin(R_.m, "VERIFY"))].copy(); allfm[col] = allfm[col].where(allfm[sw], 0.0)
        rec["over_all_family_months"] = round(float(allfm[col].mean()), 3)
        rec["switch_rate"] = round(float(R_[sw].mean()), 3)
    OUT[name] = rec
    log(name, {k: v for k, v in rec.items() if k != "years"})
    log(name, "years", rec["years"])

# ---- descriptive
mv = R_[inwin(R_.m, "MINE") | inwin(R_.m, "VERIFY")]
fam_tab = {}
for fam, g in mv.groupby("family"):
    s2 = g[g.sw2 & g.d2.notna()]
    fam_tab[fam] = {"months": int(len(g)), "H1": round(float(g.d1.mean()), 3), "H2_switched": int(len(s2)),
                    "H2_on_switched": round(float(s2.d2.mean()), 3) if len(s2) else None,
                    "eqw_minus_parent": round(float((g.eqw - g.parent).mean()), 3),
                    "parent_mean": round(float(g.parent.mean()), 3)}
# hindsight ceiling: the best option over the whole MINE+VERIFY span, fixed
hs = {}
for fam, opts in FAM.items():
    S_, C_ = ARR[fam]; ii = [MI[m] for m in MONTHS if inwin(m, "MINE") or inwin(m, "VERIFY")]
    tot = np.where(C_[:, ii].sum(1) >= 20, S_[:, ii].sum(1) / np.maximum(C_[:, ii].sum(1), 1), np.nan)
    j = int(np.nanargmax(tot)); hs[fam] = {"best": opts[j], "best_mean": round(float(tot[j]), 3), "parent_mean": round(float(tot[0]), 3)}
H2s = mv[mv.sw2 & mv.d2.notna()]
cond = H2s[H2s.best_score > 0]
OUT["descriptive"] = {"per_family": fam_tab, "hindsight_ceiling": hs, "eqw_minus_parent_pooled": round(float((mv.eqw - mv.parent).mean()), 3),
                      "H2_switch_only_if_best_positive": {"n": int(len(cond)), "delta": round(float(cond.d2.mean()), 3) if len(cond) else None},
                      "H2_switch_targets": H2s.apply(lambda r_: FAM[r_.family][r_.h2], axis=1).value_counts().head(15).to_dict()}
log("desc", OUT["descriptive"])
OUT["k_pass"] = sum(OUT[h]["verdict"] == "SUPPORTED" for h in ("H1_ALWAYS_BEST", "H2_SWITCH_WHEN_BAD"))
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", OUT["H1_ALWAYS_BEST"]["verdict"], OUT["H2_SWITCH_WHEN_BAD"]["verdict"])
