"""ROW_SCORE3_RAW — scores A / B / C, points from the stock's OWN RAW outcome by year (user 2026-11-29 "ki, 1 gaakete"; replaces the
own-ticker-excess version whose period mean leaked the future). No market, no SPY, no ticker mean.
Exits: A = close t+20 (no stop) · B = −8 % stop, 20 bars · C = +10 % / −7 %, 20 bars (entry open t+1 + 15 bp, exit − 15 bp).
Token rule (2004-21 only; a year counts when the token has ≥ 30 events in it; ≥ 12 counted years required):
  +2 = raw mean > 0 in ≥ 78 % of counted years (14/18) AND pooled raw ≥ +1.0 % · +1 = > 0 in ≥ 67 % (12/18) AND pooled > 0
  −2 = > 0 in ≤ 22 % (4/18) AND pooled ≤ −1.0 % · −1 = > 0 in ≤ 33 % (6/18) AND pooled < 0 · else 0.
Sequences (2/3/4 bars, exclusive rows, every bar eligible): same rule; counted only when MORE extreme than the last token's tier, same side.
Row vote = longest counted sequence's tier, else Σ token tiers clipped to [−2, +2]. Score = Σ row votes. 2022-26 = check (raw, by year)."""
import json, os, sys, time
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/research_out/protocol_v2")
import numpy as np, pandas as pd
from numba import njit
import logging; logging.disable(logging.WARNING)
from analytics import paths
from analytics.engine import Store
from book2 import Book21
H = os.path.dirname(os.path.abspath(__file__)); S = 0.0015
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
EXCL_PREFIX = ("V4", "V3", "v2", "SCORE", "ULTRA", "UV3", "BUY", "rtb", "β", "Cat", "Pf", "COMPOSITE", "PROFILE", "🧩LS", "CONF",
               "📉CONF", "TOP·58", "TURN·58", "WHISPER", "PRE_PUMP")
st = Store.get(); m = st.meta; names = m["names"]; fam = m["family"]; cov = m["coverage"]; kind = m["kind"]
D_last = pd.read_parquet(paths.BARS, columns=["d"]).d.astype(str).max()
bk = Book21(first="2004-01-02", last=D_last, hist=paths.BARS); assert bk.n == st.N
o, h, l, c = (np.asarray(x, np.float64) for x in (bk.o, bk.h, bk.l, bk.c)); ends = np.asarray(bk.ends_of, np.int64)
E = np.asarray(st.elig); el = np.flatnonzero(E); tid = np.asarray(st.tid); NE = len(el)
pos = np.full(st.N, -1, np.int64); pos[el] = np.arange(NE)

@njit(cache=False)
def sim(o, h, l, c, idx, ends, S, stop, target, hold):
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends[b]
        if b + hold >= jend: continue
        e = o[b + 1] * (1 + S)
        if not (e > 0): continue
        sp = e * (1 - stop) if stop > 0 else -1.0; tp = e * (1 + target) if target > 0 else 1e300; r = np.nan
        for q in range(b + 1, b + hold + 1):
            if q > b + 1 and o[q] <= sp: r = o[q] / e - 1 - S; break
            if q > b + 1 and o[q] >= tp: r = o[q] / e - 1 - S; break
            if l[q] <= sp: r = sp / e - 1 - S; break
            if h[q] >= tp: r = tp / e - 1 - S; break
        if r != r: r = c[b + hold] / e - 1 - S
        out[k] = r * 100
    return out

R = {"A": sim(o, h, l, c, el, ends, S, 0.0, 0.0, 20), "B": sim(o, h, l, c, el, ends, S, 0.08, 0.0, 20), "C": sim(o, h, l, c, el, ends, S, 0.07, 0.10, 20)}
yr = st.year[np.asarray(st.day)[el]].astype(np.int64); Y = yr - 2004; INS = yr <= 2021
def yearly(ix, x):
    ix = ix[INS[ix]]; ok = np.isfinite(x[ix]); yy = Y[ix][ok]; v = x[ix][ok]
    n = np.bincount(yy, minlength=18)[:18]; s_ = np.bincount(yy, v, minlength=18)[:18]
    mu = np.divide(s_, n, out=np.full(18, np.nan), where=n > 0)
    return n, mu, (float(v.mean()) if len(v) else np.nan)
def tier_of(n, mu, pooled):
    cnt = n >= 30; V = int(cnt.sum())
    if V < 12: return 0, V, 0
    p = int((mu[cnt] > 0).sum()); sh = p / V
    t = 2 if sh >= .78 and pooled >= 1.0 else 1 if sh >= .67 and pooled > 0 else -2 if sh <= .22 and pooled <= -1.0 else -1 if sh <= .33 and pooled < 0 else 0
    return t, V, p
base = {s: tier_of(*yearly(np.arange(NE), R[s])) for s in R}
log("ALL bars (years positive / counted):", {s: f"{b[2]}/{b[1]}" for s, b in base.items()})
rows = {}
for i, n in enumerate(names):
    cv = cov.get(n) or {}
    if kind[i] != "mark" or not cv.get("hist"): continue
    f = fam[i] or n
    if f.startswith(EXCL_PREFIX): continue
    rows.setdefault(f, []).append(n)
log("rows", len(rows), "tokens", sum(len(v) for v in rows.values()))
SCORE = {s: np.zeros(NE, np.float32) for s in R}; TIERS = {s: {} for s in R}; SEQS = {s: {} for s in R}; ROWINFO = {}
for f, toks in sorted(rows.items()):
    idxs = []
    for n in toks:
        ix = pos[st.atom_rows(n)]; idxs.append(ix[ix >= 0])
    tot = sum(len(x) for x in idxs); uniq = len(np.unique(np.concatenate(idxs))) if tot else 0
    excl = tot == uniq and len(toks) > 1; ROWINFO[f] = {"tokens": len(toks), "exclusive": excl}
    for s in R:
        x = R[s]; vote = np.zeros(NE, np.int8); tt = {}
        for n, ix in zip(toks, idxs):
            if len(ix) == 0: continue
            nn, mu, pooled = yearly(ix, x); t, V, p = tier_of(nn, mu, pooled)
            tt[n] = {"years_pos": f"{p}/{V}", "pooled": round(pooled, 3), "tier": t}
            if t: vote[ix] += t
        vote = np.clip(vote, -2, 2)
        if excl:
            NT = len(toks); tok = np.full(NE, -1, np.int64)
            for j, ix in enumerate(idxs): tok[ix] = j
            ltier = {j: tt.get(toks[j], {}).get("tier", 0) for j in range(NT)}
            fin = np.isfinite(x) & INS; seqv = np.zeros(NE, np.int8); seqL = np.zeros(NE, np.int8); counted = []
            for L in (2, 3, 4):
                key = np.zeros(NE, np.int64); valid = tok >= 0
                for sh in range(1, L):
                    prev = np.full(NE, -1, np.int64); r_ = el[sh:] - sh
                    ok = (tid[r_] == tid[el[sh:]]) & (pos[r_] >= 0)
                    prev[sh:] = np.where(ok, tok[np.where(pos[r_] >= 0, pos[r_], 0)], -1)
                    valid &= prev >= 0; key = key * (NT + 1) + np.where(prev >= 0, prev, 0)
                key = key * (NT + 1) + np.where(tok >= 0, tok, 0); key = np.where(valid, key, -1)
                df = pd.DataFrame({"k": key, "y": Y, "x": x})[(key >= 0) & fin]
                g = df.groupby(["k", "y"]).x.agg(["mean", "size"])
                tot_n = df.groupby("k").size(); pm = df.groupby("k").x.mean()
                for k in tot_n.index[tot_n.to_numpy() >= 400]:
                    gg = g.loc[k]; nn = np.zeros(18); mu = np.full(18, np.nan)
                    nn[gg.index.to_numpy()] = gg["size"].to_numpy(); mu[gg.index.to_numpy()] = gg["mean"].to_numpy()
                    t, V, p = tier_of(nn, mu, float(pm.loc[k]))
                    lt = ltier[int(k % (NT + 1))]
                    if not t or not ((t > 0 and t > lt) or (t < 0 and t < lt)): continue
                    hit = key == k; seqv[hit] = t; seqL[hit] = L
                    kk = int(k); sq = []
                    for _ in range(L): sq.append(toks[kk % (NT + 1)].split(":", 1)[-1].split("|")[-1]); kk //= NT + 1
                    counted.append({"seq": " → ".join(sq[::-1]), "L": L, "years_pos": f"{p}/{V}", "pooled": round(float(pm.loc[k]), 3), "tier": t, "last_tier": lt})
            vote = np.where(seqL > 0, seqv, vote).astype(np.int8); SEQS[s][f] = counted
        TIERS[s][f] = tt; SCORE[s] += vote
    log(f, ROWINFO[f], {s: (sum(1 for v in TIERS[s][f].values() if v["tier"]), len(SEQS[s].get(f, []))) for s in R})
np.savez_compressed(f"{H}/data_scores_raw.npz", el=el, A=SCORE["A"], B=SCORE["B"], C=SCORE["C"], yr=yr)
json.dump({"base": {s: list(b) for s, b in base.items()}, "rows": ROWINFO, "tiers": TIERS, "seqs": SEQS}, open(f"{H}/tiers_raw.json", "w"), ensure_ascii=False)
res = {}
for s in R:
    sc = SCORE[s].astype(float); res[s] = {}
    for y in (2022, 2023, 2024, 2025, 2026, "2022-26", "2004-21"):
        msk = (yr == y) if isinstance(y, int) else ((yr >= 2022) if y == "2022-26" else INS)
        q = pd.Series(sc[msk]).rank(pct=True).to_numpy(); b = np.minimum((q * 10).astype(int), 9)
        cell = {}
        for z in "ABC":
            v = R[z][msk]
            cell[z] = {"top": round(float(np.nanmean(v[b == 9])), 3), "bot": round(float(np.nanmean(v[b == 0])), 3),
                       "top_win": round(float(np.nanmean(v[b == 9] > 0) * 100), 1), "bot_win": round(float(np.nanmean(v[b == 0] > 0) * 100), 1),
                       "dec": [round(float(np.nanmean(v[b == d])), 3) if (b == d).any() else None for d in range(10)]}
        res[s][str(y)] = cell
        cz = cell[s]; log(s, y, f"top {cz['top']:+.2f} ({cz['top_win']}%) bot {cz['bot']:+.2f} ({cz['bot_win']}%) Δ {cz['top'] - cz['bot']:+.2f}")
json.dump(res, open(f"{H}/check_raw.json", "w"), indent=1); log("end")
