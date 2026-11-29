"""ROW_SCORE3 — three new scores A / B / C (user 2026-11-29: "sami score unda gavaketot axali A, B, C da yvela signali shesabamisi
qulebit sheva … mere shevadarebt"). Descriptive build + 2022-26 check.
Exits (own ticker only, entry open[t+1] + 15 bp, exit − 15 bp): A = close t+20 (no stop) · B = −8 % stop, 20 bars · C = +10 % / −7 %, 20 bars.
Outcome = own-ticker excess = outcome − the same ticker's mean outcome over its eligible bars in that period (2004-12 / 2013-21 / 2022-26).
Rows = lake families with 20-year tokens (coverage hist), EXCLUDING score / meta rows (V4*, V3, v2, SCORE, ULTRA, UV3, BUY, rtb, β, Cat, Pf,
COMPOSITE, PROFILE, 🧩LS*, CONF*, TOP·58, TURN·58, WHISPER, PRE_PUMP) — a new score must not re-count old scores.
Token tier per exit (fixed rule): ±1 = own-excess ≥ 0.25 (≤ −0.25) in BOTH 2004-12 and 2013-21, ±2 = ≥ 0.5 both; n ≥ 200 per period
(2022-26 n not required for tokens). Exclusive rows (≤ 1 token per bar): 2/3/4-bar sequences inside the row (every bar eligible),
same rule + n ≥ 200 in 2004-12 and 2013-21; a sequence counts only if it beats its last token by ≥ 0.25 the same way in both periods.
Row vote on a bar = the longest matching counted sequence's tier, else the sum of its token tiers clipped to [−2, +2].
Score = Σ row votes. Tiers use 2004-21 only → 2022-26 is untouched by the points (the check)."""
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

OUT = {"A": sim(o, h, l, c, el, ends, S, 0.0, 0.0, 20), "B": sim(o, h, l, c, el, ends, S, 0.08, 0.0, 20), "C": sim(o, h, l, c, el, ends, S, 0.07, 0.10, 20)}
yr = st.year[np.asarray(st.day)[el]]; per = np.where(yr <= 2012, 0, np.where(yr <= 2021, 1, 2)).astype(np.int64)
gkey = tid[el].astype(np.int64) * 3 + per
X = {s: (r - pd.Series(r).groupby(gkey).transform("mean").to_numpy()) for s, r in OUT.items()}
log("outcomes", {s: round(float(np.nanmean(r)), 3) for s, r in OUT.items()})
# ── rows ──
rows = {}
for i, n in enumerate(names):
    cv = cov.get(n) or {}
    if kind[i] != "mark" or not cv.get("hist"): continue
    f = fam[i] or n
    if f.startswith(EXCL_PREFIX): continue
    rows.setdefault(f, []).append(n)
log("rows", len(rows), "tokens", sum(len(v) for v in rows.values()))
def tier(a, b):
    return 2 if a >= .5 and b >= .5 else 1 if a >= .25 and b >= .25 else -2 if a <= -.5 and b <= -.5 else -1 if a <= -.25 and b <= -.25 else 0
def per_means(ix, x):
    ok = np.isfinite(x[ix]); p = per[ix][ok]; v = x[ix][ok]
    n = np.bincount(p, minlength=3); s_ = np.bincount(p, v, minlength=3)
    return n, np.divide(s_, n, out=np.full(3, np.nan), where=n > 0)
SCORE = {s: np.zeros(NE, np.float32) for s in OUT}
TIERS = {s: {} for s in OUT}; SEQS = {s: {} for s in OUT}; ROWINFO = {}
for f, toks in sorted(rows.items()):
    idxs = []
    for n in toks:
        ix = pos[st.atom_rows(n)]; idxs.append(ix[ix >= 0])
    tot = sum(len(x) for x in idxs); uniq = len(np.unique(np.concatenate(idxs))) if tot else 0
    excl = tot == uniq and len(toks) > 1
    ROWINFO[f] = {"tokens": len(toks), "exclusive": excl, "events": int(tot)}
    for s in OUT:
        x = X[s]; vote = np.zeros(NE, np.int8); tt = {}
        for n, ix in zip(toks, idxs):
            if len(ix) == 0: continue
            cnt, mu = per_means(ix, x)
            t = tier(mu[0], mu[1]) if cnt[0] >= 200 and cnt[1] >= 200 else 0
            tt[n] = {"n": cnt.tolist(), "own": [round(float(v), 3) for v in mu], "tier": t}
            if t: vote[ix] += t
        vote = np.clip(vote, -2, 2)
        if excl:                                                       # sequences inside the row
            NT = len(toks); tok = np.full(NE, -1, np.int64)
            for j, ix in enumerate(idxs): tok[ix] = j
            last_mu = {j: tt.get(toks[j], {}).get("own", [np.nan] * 3) for j in range(NT)}
            fin = np.isfinite(x); seqv = np.zeros(NE, np.int8); seqL = np.zeros(NE, np.int8); counted = []
            for L in (2, 3, 4):
                key = np.zeros(NE, np.int64); valid = tok >= 0
                for sh in range(1, L):
                    prev = np.full(NE, -1, np.int64); r_ = el[sh:] - sh
                    ok = (tid[r_] == tid[el[sh:]]) & (pos[r_] >= 0)
                    pv = np.where(ok, tok[np.where(pos[r_] >= 0, pos[r_], 0)], -1); prev[sh:] = pv
                    valid &= prev >= 0; key = key * (NT + 1) + np.where(prev >= 0, prev, 0)
                key = key * (NT + 1) + np.where(tok >= 0, tok, 0)
                key = np.where(valid & fin, key, -1)
                df = pd.DataFrame({"k": key, "p": per, "x": x})[key >= 0]
                g = df.groupby(["k", "p"]).x.agg(["mean", "size"]).unstack("p")
                for k, r in g.iterrows():
                    mm, nn = r["mean"], r["size"]
                    if not (nn.get(0, 0) >= 200 and nn.get(1, 0) >= 200): continue
                    t = tier(mm[0], mm[1])
                    if not t: continue
                    lj = int(k % (NT + 1)); la = last_mu[lj]
                    if not ((t > 0 and mm[0] - la[0] >= .25 and mm[1] - la[1] >= .25) or (t < 0 and mm[0] - la[0] <= -.25 and mm[1] - la[1] <= -.25)):
                        continue
                    hit = key == k; seqv[hit] = t; seqL[hit] = L
                    kk = int(k); sq = []
                    for _ in range(L): sq.append(toks[kk % (NT + 1)].split(":", 1)[-1].split("|")[-1]); kk //= NT + 1
                    counted.append({"seq": " → ".join(sq[::-1]), "L": L, "n": [int(nn.get(0, 0)), int(nn.get(1, 0)), int(nn.get(2, 0) if 2 in nn else 0)],
                                    "own": [round(float(mm[0]), 3), round(float(mm[1]), 3), round(float(mm[2]), 3) if 2 in mm and np.isfinite(mm[2]) else None], "tier": t})
            vote = np.where(seqL > 0, seqv, vote).astype(np.int8)
            SEQS[s][f] = counted
        TIERS[s][f] = tt; SCORE[s] += vote
    log(f, ROWINFO[f], {s: (sum(1 for v in TIERS[s][f].values() if v["tier"]), len(SEQS[s].get(f, []))) for s in OUT})
np.savez_compressed(f"{H}/data_scores.npz", el=el, A=SCORE["A"], B=SCORE["B"], C=SCORE["C"], per=per)
json.dump({"rows": ROWINFO, "tiers": TIERS, "seqs": SEQS}, open(f"{H}/tiers.json", "w"), ensure_ascii=False)
# ── check ──
res = {}
for s in OUT:
    sc = SCORE[s].astype(float); res[s] = {}
    for p, pn in ((2, "2022-26"), (None, "2004-21 (in-sample)")):
        m_ = (per == p) if p is not None else (per <= 1)
        q = pd.Series(sc[m_]).rank(pct=True, method="average").to_numpy(); b = np.minimum((q * 10).astype(int), 9)
        tab = {}
        for z in ("A", "B", "C"):
            xo = X[z][m_]; ro = OUT[z][m_]
            tab[z] = [{"dec": int(d), "score_mean": round(float(sc[m_][b == d].mean()), 2), "own": round(float(np.nanmean(xo[b == d])), 3),
                       "raw": round(float(np.nanmean(ro[b == d])), 3), "win": round(float(np.nanmean(ro[b == d] > 0) * 100), 1), "n": int((b == d).sum())} for d in range(10)]
        res[s][pn] = tab
        top, bot = tab[s][9], tab[s][0]
        log(s, pn, "own-exit decile own-excess:", [x["own"] for x in tab[s]], "| top−bottom", round(top["own"] - bot["own"], 2), "| win", bot["win"], "→", top["win"])
json.dump(res, open(f"{H}/check.json", "w"), indent=1); log("end")
