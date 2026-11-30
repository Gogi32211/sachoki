"""N6.1 — 🎚 row scores A / B / C (2026-11-29, user "1 da 2 ertad gaakete … B da C score mainc gvqondes").

Applies the FROZEN points of research_out/row_score3/frozen_points.json — since 2026-11-30 the v3 set (freeze_v2.py --out v3: all 20-year Table rows
incl. the intraday group B, 94 rows; = v2 + 5 tokens; user "iyos axali"; v1 / v2 kept as frozen_points_v1/v2.json) — built once from 2004-21
only; RESULT_RAW.md) to every lake-eligible bar: row vote = the longest matching counted 2/3/4-bar sequence of an exclusive row, else
Σ token tiers clipped to [−2, +2]; score = Σ row votes. Causal: a bar's score uses its own marks and the previous bars' marks only.
Points never change here — a new point set is a new study. Writes analytics_lake/row_score.parquet and <repo>/data/row_score.parquet
(sym, d, A, B, C for sessions ≥ 2018-01-02; the app reads the latter). Parity with the freeze run is asserted in the research dir.
  A = raw close t+20 · B = −8 % stop, 20 bars · C = +10 % / −7 %, 20 bars (the yardsticks the points came from)."""
import json, os, sys, time
import numpy as np, pandas as pd
from . import paths
from .engine import Store

FROZEN = os.path.join(paths.RESEARCH, "row_score3", "frozen_points.json")
APP_OUT = os.path.join(os.path.dirname(paths.RESEARCH), "data", "row_score.parquet")
LAKE_OUT = os.path.join(paths.LAKE, "row_score.parquet")
FIRST = "2018-01-02"


def scores(st=None, log=print, mask=None):
    """mask = the bars that get (and feed) a score; default = lake-eligible (the freeze/parity universe). build() uses the LIQUID mask
    (close ≥ 8, close × avg_vol20 ≥ $3M, ATR known — Book21 liq) WITHOUT the 61-bar forward requirement, so recent bars are scored."""
    st = st or Store.get(); F = json.load(open(FROZEN))
    E = np.asarray(st.elig) if mask is None else mask; el = np.flatnonzero(E); tid = np.asarray(st.tid); NE = len(el)
    pos = np.full(st.N, -1, np.int64); pos[el] = np.arange(NE)
    out = {}
    for s in ("A", "B", "C"):
        P = F["points"][s]; tokp = P["tokens"]; sc = np.zeros(NE, np.float32)
        for f, info in F["rows"].items():
            toks = info["tokens"]; idxs = []
            for n in toks:
                if n in st.idx:
                    ix = pos[st.atom_rows(n)]; idxs.append(ix[ix >= 0])
                else:
                    idxs.append(np.zeros(0, np.int64))
            vote = np.zeros(NE, np.int8)
            for n, ix in zip(toks, idxs):
                t = tokp.get(n, 0)
                if t and len(ix): vote[ix] += t
            vote = np.clip(vote, -2, 2)
            seqs = P["seqs"].get(f)
            if info["exclusive"] and seqs:
                NT = len(toks); tok = np.full(NE, -1, np.int64)
                for j, ix in enumerate(idxs): tok[ix] = j
                seqv = np.zeros(NE, np.int8); seqL = np.zeros(NE, np.int8)
                for L in (2, 3, 4):
                    want = [q for q in seqs if len(q["idx"]) == L]
                    if not want: continue
                    prevs = [tok]; valid = tok >= 0
                    for sh in range(1, L):
                        prev = np.full(NE, -1, np.int64); r_ = el[sh:] - sh
                        ok = (tid[r_] == tid[el[sh:]]) & (pos[r_] >= 0)
                        prev[sh:] = np.where(ok, tok[np.where(pos[r_] >= 0, pos[r_], 0)], -1)
                        valid &= prev >= 0; prevs.append(prev)
                    key = np.zeros(NE, np.int64)
                    for sh in range(L - 1, -1, -1): key = key * (NT + 1) + np.where(prevs[sh] >= 0, prevs[sh], 0)   # oldest … t
                    key = np.where(valid, key, -1)
                    for q in want:
                        k = 0
                        for j in q["idx"]: k = k * (NT + 1) + j
                        hit = key == k; seqv[hit] = q["tier"]; seqL[hit] = L
                vote = np.where(seqL > 0, seqv, vote).astype(np.int8)
            sc += vote
        out[s] = sc
    return el, out


def build(log=print):
    t0 = time.time(); st = Store.get()
    B = pd.read_parquet(paths.BARS, columns=["sym", "d", "close", "avg_vol_20d", "atr_14"]); assert len(B) == st.N
    c = B.close.to_numpy(float); liq = (c >= 8) & (c * B.avg_vol_20d.to_numpy(float) >= 3e6) & np.isfinite(B.atr_14.to_numpy(float))
    el, sc = scores(st, log, mask=liq)
    df = pd.DataFrame({"sym": B.sym.to_numpy()[el], "d": B.d.astype(str).to_numpy()[el],
                       "A": sc["A"].astype(np.int16), "B": sc["B"].astype(np.int16), "C": sc["C"].astype(np.int16)})
    df = df[df.d >= FIRST].reset_index(drop=True)
    for k in ("A", "B", "C"):                                     # same-day decile 1-10 among scored (liquid) bars, ties share a decile
        df[f"{k}_dec"] = np.minimum((df.groupby("d")[k].rank(pct=True, method="average") * 10).apply(np.ceil), 10).astype(np.int8)
    for p in (LAKE_OUT, APP_OUT):
        os.makedirs(os.path.dirname(p), exist_ok=True); tmp = p + ".tmp"; df.to_parquet(tmp, index=False); os.replace(tmp, p)
    log("N6.1 row scores", len(df), "rows", df.d.min(), "→", df.d.max(), f"[{time.time() - t0:.0f}s]")
    return df


if __name__ == "__main__":
    build()


def explain(sym: str, d: str | None = None, st=None) -> dict:
    """Which rows / tokens / sequences make a bar's A / B / C score (same rules as scores(), LIQUID mask)."""
    st = st or Store.get(); F = json.load(open(FROZEN))
    B = pd.read_parquet(paths.BARS, columns=["sym", "d", "close", "avg_vol_20d", "atr_14"])
    rows_ = np.flatnonzero(B.sym.to_numpy() == sym.upper())
    if not len(rows_): return {"error": "no such symbol"}
    ds = B.d.astype(str).to_numpy()[rows_]
    i = int(rows_[-1] if d is None else rows_[np.searchsorted(ds, d, side="right") - 1])
    c = B.close.to_numpy(float); liq = (c >= 8) & (c * B.avg_vol_20d.to_numpy(float) >= 3e6) & np.isfinite(B.atr_14.to_numpy(float))
    tid = np.asarray(st.tid)
    win = [i - k for k in range(3, -1, -1) if i - k >= 0 and tid[i - k] == tid[i] and liq[i - k]]   # oldest … t (liquid chain only)
    out = {"sym": sym.upper(), "d": str(ds[np.searchsorted(rows_, i)]) if False else str(B.d.iat[i])[:10], "scores": {}, "rows": {}}
    has = {}
    for f, info in F["rows"].items():
        present = {}
        for j, n in enumerate(info["tokens"]):
            if n not in st.idx: continue
            r = st.atom_rows(n); hit = [x for x in win if np.searchsorted(r, x) < len(r) and r[np.searchsorted(r, x)] == x]
            for x in hit: present.setdefault(x, []).append(j)
        has[f] = present
    for s in ("A", "B", "C"):
        P = F["points"][s]; tot = 0; parts = []
        for f, info in F["rows"].items():
            toks = info["tokens"]; now = has[f].get(i, [])
            tv = [(toks[j], P["tokens"].get(toks[j], 0)) for j in now]
            vote = int(np.clip(sum(t for _, t in tv), -2, 2)); via = None
            if info["exclusive"] and P["seqs"].get(f) and now:
                last = {x: has[f].get(x, [None])[-1] for x in win}
                for q in sorted(P["seqs"][f], key=lambda q: len(q["idx"])):
                    L = len(q["idx"]); bars = win[-L:]
                    if len(bars) == L and bars[-1] == i and all(last.get(x) == q["idx"][k] for k, x in enumerate(bars)):
                        vote, via = q["tier"], q["seq"]
            if vote or any(t for _, t in tv):
                parts.append({"row": f, "vote": vote, "tokens": [[n.split(":", 1)[-1], t] for n, t in tv if t], "seq": via})
            tot += vote
        out["scores"][s] = tot; out["rows"][s] = sorted(parts, key=lambda p: -abs(p["vote"]))
    return out
