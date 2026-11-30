"""N6.2 — 🎚 row-score breakdown for the Superchart tooltip (2026-11-30, user "🎚 tooltip-ის დაშლა").

For the last WINDOW sessions: which rows make each liquid bar's A / B / C score, with the vote (−2…+2) and why (the 2-4-bar sequence
that set it, else the scored tokens present). Same rules and same frozen points as N6.1 (analytics/n61_rowscore.py, which this module
does NOT modify — n61 is bound by the ROW_SCORE_FWD_V1 seal). Parity is checked: Σ votes must equal the N6.1 score on every bar.
Writes <repo>/data/row_why.parquet (sym, d, A_why, B_why, C_why); a why string = "row␟vote␟detail" items joined by "␞", |vote| desc.
Display only."""
import json, os, time
import numpy as np, pandas as pd
from . import paths
from .engine import Store
from .n61_rowscore import FROZEN, APP_OUT as SCORE_OUT

OUT = os.path.join(os.path.dirname(paths.RESEARCH), "data", "row_why.parquet")
WINDOW = 300          # sessions written
MAXN = 10             # items kept per bar (largest |vote| first)
WARM = 6              # extra sessions in front so 4-bar sequences see their previous bars
US, RS_ = "␟", "␞"


def _labels():
    """readable names for catalogue keys (_gr_g2 → G2, x_seqctx_up → SEQ⤴ booster): the label comments of frontend/src/lib/v4Weights.js"""
    import re
    p = os.path.join(os.path.dirname(paths.RESEARCH), "frontend", "src", "lib", "v4Weights.js"); out = {}
    if os.path.exists(p):
        for m in re.finditer(r"^\s+(\w+):\s*-?\d+,\s*//\s*([^\[\n]+)", open(p, encoding="utf-8").read(), re.M):
            out[m.group(1)] = m.group(2).strip()
    return out


LAB = {}


def _short(n):
    k = n.split("|")[-1] if n.startswith("T|") else n.split(":", 1)[-1]
    if k in LAB: return LAB[k]
    if k.startswith("sig_"): return k[4:].upper()
    return k


def build(log=print):
    t0 = time.time(); st = Store.get(); F = json.load(open(FROZEN)); LAB.update(_labels())
    B = pd.read_parquet(paths.BARS, columns=["sym", "d", "close", "avg_vol_20d", "atr_14"]); assert len(B) == st.N
    c = B.close.to_numpy(float); liq = (c >= 8) & (c * B.avg_vol_20d.to_numpy(float) >= 3e6) & np.isfinite(B.atr_14.to_numpy(float))
    day = np.asarray(st.day); nd = len(st.days); cut = nd - WINDOW
    E = liq & (day >= cut - WARM); el = np.flatnonzero(E); tid = np.asarray(st.tid); NE = len(el)
    pos = np.full(st.N, -1, np.int64); pos[el] = np.arange(NE)
    # token rows once (shared by A / B / C)
    rows_of = {}
    for f, info in F["rows"].items():
        for n in info["tokens"]:
            if n not in rows_of:
                if n in st.idx:
                    ix = pos[st.atom_rows(n)]; rows_of[n] = ix[ix >= 0]
                else:
                    rows_of[n] = np.zeros(0, np.int64)
    log("N6.2 token rows", len(rows_of), f"bars {NE:,}", f"[{time.time()-t0:.0f}s]")
    res = {}
    for s in ("A", "B", "C"):
        P = F["points"][s]; tokp = P["tokens"]; sc = np.zeros(NE, np.int32); recs = []
        for f, info in F["rows"].items():
            toks = info["tokens"]; idxs = [rows_of[n] for n in toks]
            vote = np.zeros(NE, np.int8)
            for n, ix in zip(toks, idxs):
                t = tokp.get(n, 0)
                if t and len(ix): vote[ix] += t
            vote = np.clip(vote, -2, 2)
            seqs = P["seqs"].get(f); seqq = None
            if info["exclusive"] and seqs:                                    # verbatim n61 sequence rule
                NT = len(toks); tok = np.full(NE, -1, np.int64)
                for j, ix in enumerate(idxs): tok[ix] = j
                seqv = np.zeros(NE, np.int8); seqL = np.zeros(NE, np.int8); seqq = np.full(NE, -1, np.int32)
                for L in (2, 3, 4):
                    want = [(qi, q) for qi, q in enumerate(seqs) if len(q["idx"]) == L]
                    if not want: continue
                    prevs = [tok]; valid = tok >= 0
                    for sh in range(1, L):
                        prev = np.full(NE, -1, np.int64); r_ = el[sh:] - sh
                        ok = (tid[r_] == tid[el[sh:]]) & (pos[r_] >= 0)
                        prev[sh:] = np.where(ok, tok[np.where(pos[r_] >= 0, pos[r_], 0)], -1)
                        valid &= prev >= 0; prevs.append(prev)
                    key = np.zeros(NE, np.int64)
                    for sh in range(L - 1, -1, -1): key = key * (NT + 1) + np.where(prevs[sh] >= 0, prevs[sh], 0)
                    key = np.where(valid, key, -1)
                    for qi, q in want:
                        k = 0
                        for j in q["idx"]: k = k * (NT + 1) + j
                        hit = key == k; seqv[hit] = q["tier"]; seqL[hit] = L; seqq[hit] = qi
                vote = np.where(seqL > 0, seqv, vote).astype(np.int8)
            sc += vote
            nz = np.flatnonzero(vote)
            if not len(nz): continue
            isnz = np.zeros(NE, bool); isnz[nz] = True; parts = []
            for n, ix in zip(toks, idxs):                                     # scored tokens present on the voting bars
                t = tokp.get(n, 0)
                if t and len(ix):
                    h = ix[isnz[ix]]
                    if len(h): parts.append(pd.DataFrame({"p": h, "lab": f"{_short(n)} {t:+d}"}))
            det = (pd.concat(parts).groupby("p").lab.agg(", ".join).reindex(nz).fillna("").to_numpy(object) if parts
                   else np.full(len(nz), "", object))
            if seqq is not None:
                sq = seqq[nz]; sstr = np.array([q["seq"] for q in seqs] + [""], object)
                det = np.where(sq >= 0, sstr[np.where(sq >= 0, sq, len(seqs))], det)
            recs.append(pd.DataFrame({"p": nz, "row": f, "vote": vote[nz].astype(np.int8), "det": det}))
        R = pd.concat(recs, ignore_index=True)
        R["a"] = -R.vote.abs(); R = R.sort_values(["p", "a", "row"]).groupby("p").head(MAXN)
        R["item"] = R.row + US + R.vote.map(lambda v: f"{v:+d}") + US + R.det
        res[s] = (sc, R.groupby("p").item.agg(RS_.join))
        log("N6.2", s, f"items {len(R):,}", f"[{time.time()-t0:.0f}s]")
    keep = np.flatnonzero(day[el] >= cut)
    df = pd.DataFrame({"sym": B.sym.to_numpy()[el[keep]], "d": B.d.astype(str).to_numpy()[el[keep]]})
    for s in ("A", "B", "C"):
        df[f"{s}_why"] = res[s][1].reindex(keep).fillna("").to_numpy()
    # parity with N6.1: Σ votes == the published score on every written bar
    S = pd.read_parquet(SCORE_OUT, columns=["sym", "d", "A", "B", "C"], filters=[("d", ">=", df.d.min())])
    m = df[["sym", "d"]].assign(**{f"_{s}": res[s][0][keep] for s in "ABC"}).merge(S, on=["sym", "d"], how="inner")
    par = {s: round(float((m[f"_{s}"] == m[s]).mean()), 5) for s in "ABC"}
    log("N6.2 parity vs N6.1", par, f"bars matched {len(m):,} of {len(df):,}")
    assert min(par.values()) >= 0.999, f"row_why parity {par}"
    tmp = OUT + ".tmp"; df.sort_values(["sym", "d"]).to_parquet(tmp, index=False); os.replace(tmp, OUT)
    log("N6.2 row why", len(df), "rows", df.d.min(), "→", df.d.max(), f"[{time.time()-t0:.0f}s]")
    return {"rows": len(df), "parity": par}


if __name__ == "__main__":
    build()
