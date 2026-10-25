"""SEQ_TARGET_MINE_V1 — 2-3 bar code sequences mined on MINE with a DEFINED target (Book.adj + ATR barrier), checked on VERIFY.
See spec.json. Research only.  usage: backend/.venv/bin/python research_out/seq_target_mine_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from numba import njit
from scipy.stats import spearmanr
from common import Book, ci_diff, window, MINE, VERIFY, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

SEED = 20261029; rng = np.random.default_rng(SEED)
Bk = Book(seed=SEED); n = Bk.n; tk = Bk.tk; D = Bk.D
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
X = a.execute(f"""SELECT ticker, t_sig, z_sig, l_sig, vol_bucket, bar_gap_range, bar_body_wick, composite_full_suffix
    FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
assert len(X) == n and (X.ticker.to_numpy() == tk).all()
s = lambda c: X[c].fillna("").astype(str).to_numpy()
t_, z_ = s("t_sig"), s("z_sig")
TOK = {"TZ": np.where(t_ != "", t_, z_), "L": s("l_sig"), "VOL": s("vol_bucket"), "GAP": s("bar_gap_range"),
       "BODY": s("bar_body_wick"), "SFX": s("composite_full_suffix")}
CODE, LABELS = {}, {}
for k, v in TOK.items():
    c, u = pd.factorize(v); CODE[k] = c.astype(np.int64); LABELS[k] = np.asarray(u, dtype=object)
same1 = np.r_[False, tk[1:] == tk[:-1]]; same2 = np.r_[False, False, tk[2:] == tk[:-2]]
lag = lambda x, k: np.r_[np.full(k, -1, np.int64), x[:-k]]

# ── targets ───────────────────────────────────────────────────────────────────
el = np.flatnonzero(Bk.ok); A = np.full(n, np.nan); A[el] = Bk.adj(el); log("book adj done")


@njit(cache=False)
def barrier(o, h, l, atrp, idx, ends_of):
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends_of[b]
        if b + 21 > jend: continue
        e = o[b + 1]; w = 3.0 * atrp[b]
        if not (e > 0) or not (w == w): continue
        up = e * (1 + w); dn = e * (1 - w); r = 0.0
        for q in range(b + 1, b + 21):
            if l[q] <= dn: r = 0.0; break
            if h[q] >= up: r = 100.0; break
        out[k] = r
    return out


BR = np.full(n, np.nan); BR[el] = barrier(Bk.o, Bk.h, Bk.l, Bk.atrp, el.astype(np.int64), Bk.ends_of)
cell = pd.DataFrame({"d": D[el], "b": Bk.band[el], "q": Bk.aq(el), "r": BR[el]})
BA = np.full(n, np.nan); BA[el] = BR[el] - cell.groupby(["d", "b", "q"]).r.transform("mean").to_numpy()
log("barrier done; base hit-rate", round(float(np.nanmean(BR[el])), 2))
inM, inV = window(D, MINE), window(D, VERIFY)


def combine(parts):
    """parts: list of (code array, valid mask) → int64 key, -1 where any part invalid."""
    key = np.zeros(n, np.int64); ok = np.ones(n, bool)
    for c, v in parts:
        key = key * 10000 + np.where(c >= 0, c, 0); ok &= v & (c >= 0)
    return np.where(ok, key, -1)


T0 = CODE["TZ"]; T1 = lag(CODE["TZ"], 1); T2 = lag(CODE["TZ"], 2)
TL0 = CODE["TZ"] * 100 + CODE["L"]; TL1 = lag(TL0, 1)
ALL = np.ones(n, bool)
FAM = {
    "TZ2":      ([(T1, same1), (T0, ALL)],                      [(T0, ALL)]),
    "TZ3":      ([(T2, same2), (T1, same1), (T0, ALL)],         [(T0, ALL)]),
    "TZ2_VOL":  ([(T1, same1), (T0, ALL), (CODE["VOL"], ALL)],  [(T0, ALL), (CODE["VOL"], ALL)]),
    "TZ2_L":    ([(T1, same1), (T0, ALL), (CODE["L"], ALL)],    [(T0, ALL), (CODE["L"], ALL)]),
    "TZL2":     ([(TL1, same1), (TL0, ALL)],                    [(TL0, ALL)]),
    "TZ2_GAP":  ([(T1, same1), (T0, ALL), (CODE["GAP"], ALL)],  [(T0, ALL), (CODE["GAP"], ALL)]),
    "TZ2_BODY": ([(T1, same1), (T0, ALL), (CODE["BODY"], ALL)], [(T0, ALL), (CODE["BODY"], ALL)]),
    "TZ2_SFX":  ([(T1, same1), (T0, ALL), (CODE["SFX"], ALL)],  [(T0, ALL), (CODE["SFX"], ALL)]),
}


def events(key):
    rep = np.zeros(n, bool)
    for k in range(1, 6):
        rep |= (np.r_[np.full(k, -2, np.int64), key[:-k]] == key) & np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
    return (key >= 0) & Bk.ok & ~rep & np.isfinite(A)


def label(fam, i):
    """human label of the sequence at bar i."""
    t = lambda j: LABELS["TZ"][CODE["TZ"][j]]
    L = lambda k, j: LABELS[k][CODE[k][j]]
    return {"TZ2": f"{t(i-1)} > {t(i)}", "TZ3": f"{t(i-2)} > {t(i-1)} > {t(i)}",
            "TZ2_VOL": f"{t(i-1)} > {t(i)} vol={L('VOL', i)}", "TZ2_L": f"{t(i-1)} > {t(i)} {L('L', i)}",
            "TZL2": f"{t(i-1)}{L('L', i-1)} > {t(i)}{L('L', i)}", "TZ2_GAP": f"{t(i-1)} > {t(i)} gap={L('GAP', i)}",
            "TZ2_BODY": f"{t(i-1)} > {t(i)} body={L('BODY', i)}", "TZ2_SFX": f"{t(i-1)} > {t(i)} sfx={L('SFX', i)}"}[fam]


def day_t(keys, x, d):
    df = pd.DataFrame({"k": keys, "d": d, "x": x}).groupby(["k", "d"]).x.agg(["sum", "size"]).reset_index()
    g = df.groupby("k").agg(S=("sum", "sum"), W=("size", "sum"), days=("d", "size"))
    g["mean"] = g.S / g.W
    df = df.join(g["mean"], on="k"); df["r2"] = (df["sum"] - df["mean"] * df["size"]) ** 2
    g["se"] = np.sqrt(df.groupby("k").r2.sum()) / g.W; g["t"] = g["mean"] / g.se
    return g


SEQ = []; EVK = {}; CTRL = {}
for fam, (parts, cparts) in FAM.items():
    key = combine(parts); ev = events(key); ckey = combine(cparts); cev = events(ckey)
    m = ev & inM; g = day_t(key[m], A[m], D[m])
    elig = g[(g.W >= 300) & (g.days >= 100)]
    ix = np.flatnonzero(ev & inV); vk = key[ix]; order = np.argsort(vk, kind="stable"); vk, ix = vk[order], ix[order]
    cut = np.flatnonzero(np.r_[True, vk[1:] != vk[:-1]]); vmap = dict(zip(vk[cut], np.split(ix, cut[1:])))
    cix = np.flatnonzero(cev & inV); cvk = ckey[cix]; o2 = np.argsort(cvk, kind="stable"); cvk, cix = cvk[o2], cix[o2]
    c2 = np.flatnonzero(np.r_[True, cvk[1:] != cvk[:-1]]); cmap = dict(zip(cvk[c2], np.split(cix, c2[1:])))
    first = pd.Series(np.flatnonzero(m), index=key[m]).groupby(level=0).first()
    for k, r in elig.iterrows():
        vi = vmap.get(k, np.empty(0, np.int64)); i0 = int(first[k])
        SEQ.append({"fam": fam, "key": int(k), "label": label(fam, i0), "n_M": int(r.W), "days_M": int(r.days),
                    "mean_M": float(r["mean"]), "t_M": float(r.t), "n_V": int(len(vi)),
                    "mean_V": float(A[vi].mean()) if len(vi) else np.nan, "ctrl": int(ckey[i0])})
        EVK[(fam, int(k))] = vi; CTRL[(fam, int(k))] = cmap.get(int(ckey[i0]), np.empty(0, np.int64))
    log(f"{fam:9s} eligible {len(elig):5d}")
S = pd.DataFrame(SEQ); NE = len(S); kset = max(10, int(round(0.01 * NE)))
S = S.sort_values("t_M", ascending=False).reset_index(drop=True)
top, bot = S.head(kset), S.tail(kset)
log("eligible sequences", NE, "set size", kset)


def pooled(rows):
    ix = np.unique(np.concatenate([EVK[(f, k)] for f, k in zip(rows.fam, rows.key)]))
    return float(A[ix].mean()) if len(ix) else np.nan, int(len(ix))


tv, tn = pooled(top); bv, bn = pooled(bot)
P = np.array([pooled(S.iloc[rng.choice(NE, kset, replace=False)])[0] for _ in range(1000)])
p5, p95 = np.percentile(P, [5, 95])
buy_go = bool(tv > p95 and tv > 0); veto_go = bool(bv < p5 and bv < 0)
log(f"DECIDING top {tv:+.3f} (n {tn}) bottom {bv:+.3f} (n {bn}) placebo p5 {p5:+.3f} p50 {np.median(P):+.3f} p95 {p95:+.3f} → buy {buy_go} veto {veto_go}")

m_ = kset * (buy_go + veto_go); LV = 100 * 0.05 / max(m_, 1)


def boot_bound(x, d, side):
    days, ix = np.unique(d, return_inverse=True); s_ = np.bincount(ix, x); w = np.bincount(ix)
    I = rng.integers(0, len(days), (5000, len(days))); bb = s_[I].sum(1) / w[I].sum(1)
    return float(np.percentile(bb, LV if side == "buy" else 100 - LV))


def judge(rows, side):
    out = []
    for _, r in rows.iterrows():
        vi = EVK[(r.fam, r.key)]; x = A[vi]; d = D[vi]; sg = 1 if side == "buy" else -1
        rec = {"fam": r.fam, "label": r.label, "n_M": r.n_M, "mean_M": round(r.mean_M, 3), "t_M": round(r.t_M, 2),
               "n_V": int(len(vi)), "days_V": int(len(np.unique(d)))}
        if len(vi) < 2:
            rec["verdict"] = "NOT_CONFIRMED"; out.append(rec); continue
        rec["mean_V"] = round(float(x.mean()), 3); rec["bound_V"] = round(boot_bound(x, d, side), 3)
        y4 = d.astype("U4"); rec["years"] = {y: round(float(x[y4 == y].mean()), 3) for y in ("2024", "2025", "2026") if (y4 == y).any()}
        cv = np.setdiff1d(CTRL[(r.fam, r.key)], vi)
        rec["vs_last_bar"] = ci_diff(rng, x, d, A[cv], D[cv], lvl=90) + [int(len(cv))]
        rec["barrier_adj_V"] = round(float(np.nanmean(BA[vi])), 2); rec["barrier_hit_V"] = round(float(np.nanmean(BR[vi])), 1)
        rec["bands_V"] = {lab: round(float(np.nanmean(x[Bk.band[vi] == b])), 3) for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))
                          if (Bk.band[vi] == b).sum() >= 20}
        dlt = rec["vs_last_bar"]
        ok = (rec["n_V"] >= 100 and rec["days_V"] >= 50 and sg * rec["mean_V"] >= 1.0 and sg * rec["bound_V"] > 0
              and sum(sg * v > 0 for v in rec["years"].values()) >= 2
              and sg * dlt[0] >= 0.5 and (dlt[1] > 0 if side == "buy" else dlt[2] < 0) and sg * rec["barrier_adj_V"] > 0)
        rec["verdict"] = "SEQ_CANDIDATE" if ok else "NOT_CONFIRMED"; out.append(rec)
    return out


fam_ic = {}
for fam, g in S.groupby("fam"):
    g = g[g.n_V >= 30]
    if len(g) >= 10:
        fam_ic[fam] = {"n_seq": int(len(g)), "rank_ic": round(float(spearmanr(g.t_M, g.mean_V).correlation), 3)}
gg = S[S.n_V >= 30]
R = {"seal": SEAL, "n_eligible": NE, "set_size": kset, "base_barrier_hit": round(float(np.nanmean(BR[el])), 2),
     "deciding": {"top_V": round(tv, 3), "top_unique_bars": tn, "bottom_V": round(bv, 3), "bottom_unique_bars": bn,
                  "placebo_p5": round(float(p5), 3), "placebo_p50": round(float(np.median(P)), 3), "placebo_p95": round(float(p95), 3),
                  "buy_side": "CONTINUE" if buy_go else "MINING_NULL", "veto_side": "CONTINUE" if veto_go else "MINING_NULL"},
     "rank_ic_all": round(float(spearmanr(gg.t_M, gg.mean_V).correlation), 3), "rank_ic_by_family": fam_ic,
     "buy": judge(top, "buy") if buy_go else [], "veto": judge(bot, "veto") if veto_go else [],
     "top_set_descriptive": top[["fam", "label", "n_M", "mean_M", "t_M", "n_V", "mean_V"]].round(3).to_dict("records"),
     "bottom_set_descriptive": bot[["fam", "label", "n_M", "mean_M", "t_M", "n_V", "mean_V"]].round(3).to_dict("records")}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
S.to_parquet(f"{H}/sequences.parquet")
print(json.dumps({k: R[k] for k in ("n_eligible", "set_size", "deciding", "rank_ic_all", "rank_ic_by_family")}, indent=1))
for side in ("buy", "veto"):
    for r in R[side]:
        print(side, r["verdict"], r["label"], r.get("mean_V"), r.get("bound_V"), r.get("years"), r.get("vs_last_bar"), r.get("barrier_adj_V"))
