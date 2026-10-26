"""SEQ_HIST_V1 — TZL bar-code sequences mined 2004-2012, verified 2013-2021, holdout 2021-26; standalone + inside Edge fires.
See spec.json.  usage: backend/.venv/bin/python research_out/seq_hist_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from numba import njit
from scipy.stats import spearmanr
import logging; logging.disable(logging.WARNING)
from hbook import HBook
from common import Book, ci_diff
from studio.db import UNIVERSE_PRIORITY_SQL as U

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; SEED = 20261117; rng = np.random.default_rng(SEED)
HDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"; PDB = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
COLS = "t_sig, z_sig, l_sig, vol_bucket, bar_gap_range, bar_body_wick, composite_full_suffix"
GROUPS = {"B_REV": ["T1G", "T1", "T4"], "B_REVw": ["T3", "T5"], "B_PAUSE": ["T9", "T10"], "B_CONT+": ["T2G", "T6"], "B_CONT": ["T2"],
          "B_FADE": ["T11", "T12"], "S_REV": ["Z1G", "Z1", "Z4"], "S_REVw": ["Z3", "Z5", "Z12"], "S_PAUSE": ["Z9", "Z10"],
          "S_CONT+": ["Z2G", "Z6"], "S_CONT": ["Z2"], "S_ABSORB": ["Z11", "Z7"]}
G_OF = {c: g for g, cs in GROUPS.items() for c in cs}

HX = duckdb.connect(HDB, read_only=True).execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, {COLS} FROM bars WHERE universe <> 'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
PX = duckdb.connect(PDB, read_only=True).execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, {COLS} FROM bars
    WHERE universe <> 'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
log("tokens hist", len(HX), "prod", len(PX))
nH = len(HX)
J = pd.concat([HX, PX], ignore_index=True); s = lambda c: J[c].fillna("").astype(str).to_numpy()
t_, z_ = s("t_sig"), s("z_sig"); TZs = np.where(t_ != "", t_, z_)
RAW = {"TZ": TZs, "L": s("l_sig"), "VOL": s("vol_bucket"), "GAP": s("bar_gap_range"), "BODY": s("bar_body_wick"),
       "SFX": s("composite_full_suffix"), "GRP": np.array([G_OF.get(x, "?") for x in TZs], dtype=object)}
CODE, LAB = {}, {}
for k, v in RAW.items():
    c, u = pd.factorize(v); CODE[k] = c.astype(np.int64); LAB[k] = np.asarray(u, dtype=object)
TKJ = J.ticker.to_numpy(); del J, RAW, t_, z_, TZs
log("vocab", {k: len(v) for k, v in LAB.items()})


def frame_keys(sl, tk):
    """keys for one frame (slice of the joint arrays): family -> (key, control key)."""
    C = {k: v[sl] for k, v in CODE.items()}; n = len(tk)
    same = {k: np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]] for k in (1, 2, 3, 4)}
    lag = lambda x, k: np.r_[np.full(k, -1, np.int64), x[:-k]]
    ALL = np.ones(n, bool); T0 = C["TZ"]; TL0 = C["TZ"] * 100 + C["L"]; G0 = C["GRP"]

    def comb(parts, base):
        key = np.zeros(n, np.int64); ok = np.ones(n, bool)
        for c, v in parts:
            key = key * base + np.where(c >= 0, c, 0); ok &= v & (c >= 0)
        return np.where(ok, key, -1)
    F = {"TZ2": ([(lag(T0, 1), same[1]), (T0, ALL)], [(T0, ALL)]),
         "TZ3": ([(lag(T0, 2), same[2]), (lag(T0, 1), same[1]), (T0, ALL)], [(T0, ALL)])}
    for nm, d in (("VOL", "VOL"), ("L", "L"), ("GAP", "GAP"), ("BODY", "BODY"), ("SFX", "SFX")):
        F[f"TZ2_{nm}"] = ([(lag(T0, 1), same[1]), (T0, ALL), (C[d], ALL)], [(T0, ALL), (C[d], ALL)])
    F["TZL2"] = ([(lag(TL0, 1), same[1]), (TL0, ALL)], [(TL0, ALL)])
    out = {f: (comb(p, 10000), comb(cp, 10000)) for f, (p, cp) in F.items()}
    g2 = [(lag(G0, 1), same[1]), (G0, ALL)]
    for L_ in (3, 4, 5):
        out[f"G{L_}"] = (comb([(lag(G0, k), same[k]) if k else (G0, ALL) for k in range(L_ - 1, -1, -1)], 100), comb(g2, 100))
    return out


def label(fam, sl, i):
    t = lambda j: LAB["TZ"][CODE["TZ"][sl][j]]; L = lambda k, j: LAB[k][CODE[k][sl][j]]; g = lambda j: LAB["GRP"][CODE["GRP"][sl][j]]
    if fam.startswith("G"):
        return " > ".join(g(i - k) for k in range(int(fam[1]) - 1, -1, -1))
    return {"TZ2": f"{t(i-1)} > {t(i)}", "TZ3": f"{t(i-2)} > {t(i-1)} > {t(i)}", "TZ2_VOL": f"{t(i-1)} > {t(i)} vol={L('VOL', i)}",
            "TZ2_L": f"{t(i-1)} > {t(i)} {L('L', i)}", "TZL2": f"{t(i-1)}{L('L', i-1)} > {t(i)}{L('L', i)}",
            "TZ2_GAP": f"{t(i-1)} > {t(i)} gap={L('GAP', i)}", "TZ2_BODY": f"{t(i-1)} > {t(i)} body={L('BODY', i)}",
            "TZ2_SFX": f"{t(i-1)} > {t(i)} sfx={L('SFX', i)}"}[fam]


def repeat_mask(key, tk):
    rep = np.zeros(len(key), bool)
    for k in range(1, 6):
        rep |= (np.r_[np.full(k, -2, np.int64), key[:-k]] == key) & np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
    return rep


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


# ═════ hist outcomes on the token frame ═════
Bk = HBook(seed=SEED, first=W["MINE"][0], last=W["VERIFY"][1])
el = np.flatnonzero(Bk.ok); A = np.full(Bk.n, np.nan); A[el] = Bk.adj(el)
BR = np.full(Bk.n, np.nan); BR[el] = barrier(Bk.o, Bk.h, Bk.l, Bk.atrp, el.astype(np.int64), Bk.ends_of)
cell = pd.DataFrame({"d": Bk.D[el], "b": Bk.band[el], "q": Bk.aq(el), "r": BR[el]})
BA = np.full(Bk.n, np.nan); BA[el] = BR[el] - cell.groupby(["d", "b", "q"]).r.transform("mean").to_numpy(); del cell
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
hi = pos.reindex(pd.MultiIndex.from_arrays([HX.ticker, HX.d])).to_numpy(); okH = np.isfinite(hi); hi = np.where(okH, hi, 0).astype(np.int64)
xA = np.where(okH, A[hi], np.nan); xBA = np.where(okH, BA[hi], np.nan); band = np.where(okH, Bk.band[hi], -1)
DH = HX.d.to_numpy(); TKH = HX.ticker.to_numpy(); YH = DH.astype("U4")
inM = (DH >= W["MINE"][0]) & (DH <= W["MINE"][1]); inV = (DH >= W["VERIFY"][0]) & (DH <= W["VERIFY"][1])
log("hist outcomes on token rows", int(np.isfinite(xA).sum()), "base barrier", round(float(np.nanmean(BR[el])), 2))
slH = slice(0, nH); KH = frame_keys(slH, TKH); del HX


def day_t(keys, x, d):
    df = pd.DataFrame({"k": keys, "d": d, "x": x}).groupby(["k", "d"]).x.agg(["sum", "size"]).reset_index()
    g = df.groupby("k").agg(S=("sum", "sum"), W=("size", "sum"), days=("d", "size")); g["mean"] = g.S / g.W
    df = df.join(g["mean"], on="k"); df["r2"] = (df["sum"] - df["mean"] * df["size"]) ** 2
    g["se"] = np.sqrt(df.groupby("k").r2.sum()) / g.W; g["t"] = g["mean"] / g.se
    return g


def group_rows(keyarr, rows):
    k = keyarr[rows]; o = np.argsort(k, kind="stable"); k, r = k[o], rows[o]
    cut = np.flatnonzero(np.r_[True, k[1:] != k[:-1]]) if len(k) else np.empty(0, np.int64)
    return dict(zip(k[cut], np.split(r, cut[1:]))) if len(k) else {}


# ═════ PART 1 standalone ═════
SEQ, EVV, CTV, EVROW = [], {}, {}, {}
for fam, (key, ckey) in KH.items():
    ev = (key >= 0) & okH & np.isfinite(xA) & ~repeat_mask(key, TKH)
    cev = (ckey >= 0) & okH & np.isfinite(xA) & ~repeat_mask(ckey, TKH)
    m = ev & inM; g = day_t(key[m], xA[m], DH[m]); elig = g[(g.W >= 700) & (g.days >= 200)]
    vmap = group_rows(key, np.flatnonzero(ev & inV)); cmap = group_rows(ckey, np.flatnonzero(cev & inV))
    first = pd.Series(np.flatnonzero(m), index=key[m]).groupby(level=0).first()
    for k, r in elig.iterrows():
        vi = vmap.get(k, np.empty(0, np.int64)); i0 = int(first[k])
        SEQ.append({"fam": fam, "key": int(k), "label": label(fam, slH, i0), "n_M": int(r.W), "days_M": int(r.days),
                    "mean_M": float(r["mean"]), "t_M": float(r.t), "n_V": int(len(vi)), "mean_V": float(np.mean(xA[vi])) if len(vi) else np.nan})
        EVV[(fam, int(k))] = vi; CTV[(fam, int(k))] = cmap.get(int(ckey[i0]), np.empty(0, np.int64))
    log(f"{fam:9s} eligible {len(elig):5d}")
S = pd.DataFrame(SEQ); NE = len(S); kset = max(10, int(round(0.01 * NE))); S = S.sort_values("t_M", ascending=False).reset_index(drop=True)
top, bot = S.head(kset), S.tail(kset)


def pooled(rows):
    ix = np.unique(np.concatenate([EVV[(f, k)] for f, k in zip(rows.fam, rows.key)]))
    return (float(np.mean(xA[ix])) if len(ix) else np.nan), int(len(ix))


tv, tn = pooled(top); bv, bn = pooled(bot)
P = np.array([pooled(S.iloc[rng.choice(NE, kset, replace=False)])[0] for _ in range(1000)]); p5, p95 = np.percentile(P, [5, 95])
buy_go = bool(tv > p95 and tv > 0); veto_go = bool(bv < p5 and bv < 0)
log(f"PART1 eligible {NE} set {kset} | top {tv:+.3f} bottom {bv:+.3f} | placebo p5 {p5:+.3f} p50 {np.median(P):+.3f} p95 {p95:+.3f} → buy {buy_go} veto {veto_go}")
m1 = kset * (buy_go + veto_go); LV1 = 100 * 0.05 / max(m1, 1)


def boot_bound(x, d, side, lv):
    days, ix = np.unique(d, return_inverse=True); s_ = np.bincount(ix, x); w = np.bincount(ix)
    I = rng.integers(0, len(days), (5000, len(days))); bb = s_[I].sum(1) / w[I].sum(1)
    return float(np.percentile(bb, lv if side == "buy" else 100 - lv))


VY = [str(y) for y in range(2013, 2022)]


def judge1(rows, side):
    out = []; sg = 1 if side == "buy" else -1
    for _, r in rows.iterrows():
        vi = EVV[(r.fam, r.key)]; x = xA[vi]; d = DH[vi]
        rec = {"fam": r.fam, "label": r.label, "n_M": r.n_M, "mean_M": round(r.mean_M, 3), "t_M": round(r.t_M, 2), "n_V": int(len(vi)),
               "days_V": int(len(np.unique(d)))}
        if len(vi) < 30:
            rec["verdict"] = "NOT_CONFIRMED"; out.append(rec); continue
        rec["mean_V"] = round(float(x.mean()), 3); rec["bound_V"] = round(boot_bound(x, d, side, LV1), 3)
        yy = YH[vi]; rec["years"] = {y: round(float(x[yy == y].mean()), 2) for y in VY if (yy == y).sum() >= 10}
        cv = np.setdiff1d(CTV[(r.fam, r.key)], vi); rec["vs_last_bar"] = ci_diff(rng, x, d, xA[cv], DH[cv], lvl=90) + [int(len(cv))]
        rec["barrier_adj_V"] = round(float(np.nanmean(xBA[vi])), 2)
        rec["bands_V"] = {lab: round(float(np.nanmean(x[band[vi] == b])), 3) for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+")) if (band[vi] == b).sum() >= 30}
        dl = rec["vs_last_bar"]; ny = sum(sg * v > 0 for v in rec["years"].values())
        ok = (rec["n_V"] >= 300 and rec["days_V"] >= 100 and sg * rec["mean_V"] >= 0.5 and sg * rec["bound_V"] > 0 and ny >= 7
              and sg * dl[0] >= 0.3 and (dl[1] > 0 if side == "buy" else dl[2] < 0) and sg * rec["barrier_adj_V"] > 0)
        rec["years_claimed"] = f"{ny}/{len(rec['years'])}"; rec["verdict"] = "SEQ_CANDIDATE" if ok else "NOT_CONFIRMED"; out.append(rec)
    return out


ic1 = {}
for fam, g in S.groupby("fam"):
    g = g[g.n_V >= 100]
    if len(g) >= 10: ic1[fam] = {"n": int(len(g)), "rank_ic": round(float(spearmanr(g.t_M, g.mean_V).correlation), 3)}
gg = S[S.n_V >= 100]
R = {"seal": SEAL, "part1": {"n_eligible": NE, "set_size": kset,
     "deciding": {"top_V": round(tv, 3), "top_bars": tn, "bottom_V": round(bv, 3), "bottom_bars": bn, "placebo_p5": round(float(p5), 3),
                  "placebo_p50": round(float(np.median(P)), 3), "placebo_p95": round(float(p95), 3),
                  "buy": "CONTINUE" if buy_go else "MINING_NULL", "veto": "CONTINUE" if veto_go else "MINING_NULL"},
     "rank_ic_all": round(float(spearmanr(gg.t_M, gg.mean_V).correlation), 3), "rank_ic_by_family": ic1,
     "buy": judge1(top, "buy") if buy_go else [], "veto": judge1(bot, "veto") if veto_go else [],
     "top_set": top[["fam", "label", "n_M", "mean_M", "t_M", "n_V", "mean_V"]].round(3).to_dict("records"),
     "bottom_set": bot[["fam", "label", "n_M", "mean_M", "t_M", "n_V", "mean_V"]].round(3).to_dict("records")}}
log("PART1 rank IC", R["part1"]["rank_ic_all"], ic1)
S.to_parquet(f"{H}/part1_keys.parquet"); json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)

# ═════ PART 2 inside Edge fires ═════
FI = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_hist.parquet", columns=["setup", "ticker", "d"])
rowmap = pd.Series(np.arange(nH), index=pd.MultiIndex.from_arrays([TKH, DH]))
FI["row"] = rowmap.reindex(pd.MultiIndex.from_arrays([FI.ticker, FI.d])).to_numpy(); FI = FI[FI.row.notna()].copy(); FI["row"] = FI.row.astype(np.int64)
FI["x"] = xA[FI.row.to_numpy()]; FI = FI[np.isfinite(FI.x)].reset_index(drop=True); FI["d"] = DH[FI.row.to_numpy()]
fM = (FI.d >= W["MINE"][0]) & (FI.d <= W["MINE"][1]); fV = (FI.d >= W["VERIFY"][0]) & (FI.d <= W["VERIFY"][1])
SM = FI[fM].groupby("setup").x.agg(["sum", "size"]); SV = FI[fV].groupby("setup").x.agg(["sum", "size"]); log("edge fires", len(FI))
CELLS = []; CIDX = {}
for fam, (key, _) in KH.items():
    k = key[FI.row.to_numpy()]; v = k >= 0; F2 = FI[v].assign(k=k[v])
    M2 = F2[fM[v].to_numpy()]
    dd = M2.groupby(["setup", "k", "d"]).x.agg(["sum", "size"]).reset_index()
    g = dd.groupby(["setup", "k"]).agg(S=("sum", "sum"), N=("size", "sum"), days=("d", "size"))
    g["mean"] = g.S / g.N; dd = dd.join(g["mean"], on=["setup", "k"]); dd["r2"] = (dd["sum"] - dd["mean"] * dd["size"]) ** 2
    g["se"] = np.sqrt(dd.groupby(["setup", "k"]).r2.sum()) / g.N
    g = g.reset_index(); g["n_out"] = SM.reindex(g.setup)["size"].to_numpy() - g.N
    g["mean_out"] = (SM.reindex(g.setup)["sum"].to_numpy() - g.S) / g.n_out; g["score"] = (g["mean"] - g.mean_out) / g.se
    g = g[(g.N >= 200) & (g.days >= 80) & (g.n_out >= 200)]
    V2 = F2[fV[v].to_numpy()]; vg = V2.groupby(["setup", "k"]).x.agg(["sum", "size"])
    for _, r in g.iterrows():
        kk = (r.setup, int(r.k))
        if kk in vg.index:
            sv, nv = vg.loc[kk]; nout = SV.loc[r.setup, "size"] - nv
            dV = sv / nv - (SV.loc[r.setup, "sum"] - sv) / nout if nout > 0 else np.nan
        else:
            nv, dV = 0, np.nan
        i0 = int(F2.row.to_numpy()[(F2.setup.to_numpy() == r.setup) & (F2.k.to_numpy() == r.k)][0])
        CELLS.append({"fam": fam, "setup": r.setup, "key": int(r.k), "label": label(fam, slH, i0), "n_in_M": int(r.N),
                      "diff_M": float(r["mean"] - r.mean_out), "score": float(r.score), "n_in_V": int(nv), "diff_V": float(dV)})
    log(f"edge {fam:9s} eligible cells {len(g):5d}")
C2 = pd.DataFrame(CELLS).sort_values("score", ascending=False).reset_index(drop=True); NC = len(C2); kc = max(10, int(round(0.01 * NC)))
ct, cb = C2.head(kc), C2.tail(kc); pv = lambda rows: float(np.nanmean(rows.diff_V))
tv2, bv2 = pv(ct), pv(cb); P2 = np.array([pv(C2.iloc[rng.choice(NC, kc, replace=False)]) for _ in range(1000)]); q5, q95 = np.percentile(P2, [5, 95])
b2, v2 = bool(tv2 > q95 and tv2 > 0), bool(bv2 < q5 and bv2 < 0)
log(f"PART2 cells {NC} set {kc} | top {tv2:+.3f} bottom {bv2:+.3f} | placebo p5 {q5:+.3f} p95 {q95:+.3f} → buy {b2} veto {v2}")
m2 = kc * (b2 + v2); LV2 = 0.05 / max(m2, 1)


def judge2(rows, side):
    out = []; sg = 1 if side == "buy" else -1
    for _, r in rows.iterrows():
        key = KH[r.fam][0]; kf = key[FI.row.to_numpy()]; sm = (FI.setup.to_numpy() == r.setup) & fV.to_numpy()
        ii = sm & (kf == r.key); oo = sm & (kf != r.key)
        rec = {"fam": r.fam, "setup": r.setup, "label": r.label, "diff_M": round(r.diff_M, 3), "n_in_V": int(ii.sum())}
        if ii.sum() < 30:
            rec["verdict"] = "NOT_CONFIRMED"; out.append(rec); continue
        xi, di, xo, do = FI.x.to_numpy()[ii], FI.d.to_numpy()[ii], FI.x.to_numpy()[oo], FI.d.to_numpy()[oo]
        dl = ci_diff(rng, xi, di, xo, do, lvl=100 - 200 * LV2); rec["diff_V"] = dl
        yy = di.astype("U4"); yo = do.astype("U4")
        rec["years"] = {y: round(float(xi[yy == y].mean() - xo[yo == y].mean()), 2) for y in VY if (yy == y).sum() >= 10}
        ny = sum(sg * v > 0 for v in rec["years"].values()); rec["years_claimed"] = f"{ny}/{len(rec['years'])}"
        ok = (rec["n_in_V"] >= 100 and len(np.unique(di)) >= 50 and sg * dl[0] >= 0.5 and (dl[1] > 0 if side == "buy" else dl[2] < 0) and ny >= 6)
        rec["verdict"] = "EDGE_SEQ_CANDIDATE" if ok else "NOT_CONFIRMED"; out.append(rec)
    return out


ic2 = {}
for fam, g in C2.groupby("fam"):
    g = g[g.n_in_V >= 50]
    if len(g) >= 10: ic2[fam] = {"n": int(len(g)), "rank_ic": round(float(spearmanr(g.score, g.diff_V).correlation), 3)}
g2 = C2[C2.n_in_V >= 50]
R["part2"] = {"n_cells": NC, "set_size": kc, "deciding": {"top_V": round(tv2, 3), "bottom_V": round(bv2, 3), "placebo_p5": round(float(q5), 3),
              "placebo_p95": round(float(q95), 3), "buy": "CONTINUE" if b2 else "MINING_NULL", "veto": "CONTINUE" if v2 else "MINING_NULL"},
              "rank_ic_all": round(float(spearmanr(g2.score, g2.diff_V).correlation), 3), "rank_ic_by_family": ic2,
              "buy": judge2(ct, "buy") if b2 else [], "veto": judge2(cb, "veto") if v2 else [],
              "top_set": ct.round(3).to_dict("records"), "bottom_set": cb.round(3).to_dict("records")}
log("PART2 rank IC", R["part2"]["rank_ic_all"], ic2)
C2.to_parquet(f"{H}/part2_cells.parquet"); json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
del Bk, FI

# ═════ HOLDOUT 2021-10..2026-07 (production, survivorship-biased, descriptive) ═════
BkP = Book(seed=SEED); slP = slice(nH, nH + len(PX)); TKP = PX.ticker.to_numpy()
assert len(PX) == BkP.n and (TKP == BkP.tk).all() and (PX.d.to_numpy() == BkP.D).all()
elP = np.flatnonzero(BkP.ok); AP = np.full(BkP.n, np.nan); AP[elP] = BkP.adj(elP); KP = frame_keys(slP, TKP)
inH = (BkP.D >= W["HOLDOUT"][0]) & (BkP.D <= W["HOLDOUT"][1])
EVP = {fam: (key >= 0) & np.isfinite(AP) & ~repeat_mask(key, TKP) & inH for fam, (key, _) in KP.items()}


def hold(rows):
    ix = np.unique(np.concatenate([np.flatnonzero(EVP[f] & (KP[f][0] == k)) for f, k in zip(rows.fam, rows.key)]))
    return {"mean": round(float(AP[ix].mean()), 3) if len(ix) else None, "bars": int(len(ix))}


R["holdout"] = {"top_set": hold(top), "bottom_set": hold(bot), "all_eligible_mean": round(float(np.nanmean(AP[inH & BkP.ok])), 3)}
for side in ("buy", "veto"):
    for rec in R["part1"][side]:
        if rec["verdict"] == "SEQ_CANDIDATE":
            row = S[(S.fam == rec["fam"]) & (S.label == rec["label"])].iloc[0]; rec["holdout"] = hold(pd.DataFrame([row]))
log("HOLDOUT", R["holdout"])
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("done")
