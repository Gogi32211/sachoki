"""L4 — the discovery engine (docs/analytics_brain_architecture.html, #l4): combinations found WITHOUT our hypotheses, kept only if
they replicate in time they never saw.

Folds (N4): fold k = 0..6 · DISCOVER = 2004 .. (start of VALIDATE_k − 61 bars) · VALIDATE_k = years 2009+2k .. 2010+2k, fires whose
61-bar horizon ends inside the window · HOLDOUT 2023-26 is never read here (rows after 2022 are masked out on load).
Miners see DISCOVER only. Measurement unit = the N3.1 day-mean (each day once) of Book60 A (cell-excess) or A_idio (factor-free).

Candidate kinds (one per-day series v_t each, paired on days where every part has events):
  level   depth 1: v_t = mean A of the atom's fires that day (A is already the excess over the date × band × ATR cell)
  inter   X ∧ c:   v_t = [m(X∧c) − m(X∧¬c)] − [m(c) − m(¬c)]   (lift of c inside X minus c's lift everywhere, N3.1 interaction)
  order   a → b:   v_t = m(b with a 1..10 bars before) − m(a with b 1..10 bars before)   (does the ORDER add anything?)
Shrinkage I* = I·τ²/(τ²+SE²), τ² = max(var(I) − mean(SE²), 0) over the batch (empirical Bayes).

  N4.1 Miner A  beam over sparse seeds (Superchart marks + hist Edge setups, 300 ≤ fires ≤ 1.5M) extended by sparse atoms (bitmaps)
                and dense bins (P: quintiles, C: band / ATR q / RS / SPY state / junk tier); beam B per fold × side, depth ≤ 4
  N4.2 Miner B  LightGBM on a 2004-22 row sample (A_idio Book60 ~ all sparse atoms + P/C bins), fit per fold on DISCOVER rows;
                every leaf path → a rule (present / absent atoms, dense bin sets) scored as `inter` (last split = c)
  N4.3 Miner C  ordered pairs among the strongest seeds (A→B ≤ 10 bars), scored as `order`
  N4.5 gate     per candidate, first discovered in fold k0, on VALIDATE folds k ≥ k0 (out of sample for that discovery):
                (1) n_oos ≥ 3, same sign in ≥ ⌈0.7·n_oos⌉ folds (= 5/7 when found in fold 0), pooled side·I*(A) ≥ +0.3
                (2) placebo: per-ticker cyclic time shift of the sparse atoms, 200× → p < 0.01   (run last, survivors only)
                (3) pooled side·I(A_idio) ≥ +0.2
                (4) leave-one-out: every sub-combination (one term removed) has a lower side·level than the full one
                (5) multiple testing over every candidate tested out of sample (user 2026-11-05: replaces the per-day DSR,
                    which passed 27 shuffled-noise candidates and failed Coil-Floor): Romano-Wolf step-down FWER p < 0.05 on the
                    studentised pooled OOS mean, one stationary block bootstrap of DAYS shared by all candidates (mean block 20,
                    1,000 draws, keeps their cross-correlation); reported beside it: BH-FDR q (bootstrap p-values), the SPA-type
                    global p (is the best one better than 0?) and the batch PBO (CSCV, 8 blocks, candidates with the full
                    2009-22 OOS only) ≤ 0.3
                (6) ≥ 2 price bands with the same sign (bands with ≥ 100 days)
                (7) same sign on J0 rows only (junk removed) and with outcomes winsorised at 1 / 99 %
Survivors → lake/discovery/<batch>/candidates.parquet + survivors.json; next step is a sealed spec + ONE HOLDOUT read (A6)."""
import os, sys, json, time, math, hashlib, argparse
import numpy as np, pandas as pd
from scipy.stats import norm
from . import paths

A = os.path.join(paths.LAKE, "atoms"); DN = os.path.join(A, "dense"); OUTD = os.path.join(paths.LAKE, "discovery")
HOLD = "2023-01-01"; PURGE = 61; FOLDS = 7
DENSE = ("P:ret5", "P:ret20", "P:ret60", "P:dd60", "P:pos20", "P:volr", "P:atrchg", "P:e20", "P:e50", "P:e200", "P:rsi",
         "C:band", "C:atrq", "C:rs", "C:spy", "C:junk")
NB = {"C:band": 3, "C:rs": 2, "C:spy": 4, "C:junk": 4}


def tkey(t):
    return "|".join(str(x) if not isinstance(x, tuple) else ",".join(map(str, x)) for x in t)


def ckey(terms):
    return " ∧ ".join(sorted(tkey(t) for t in terms))


def tname(t):
    if t[0] == "a":
        return t[1]
    if t[0] == "n":
        return f"¬{t[1]}"
    if t[0] == "d":
        return f"{t[1]}∈{{{','.join(map(str, t[2]))}}}"
    return f"{t[1]} → {t[2]} ≤{t[3]}"


class Lab:
    """everything the miners and the gate read, loaded once (≈ 2.5 GB)."""

    def __init__(self, log=print, shuffle=False, holdout=False):
        from .engine import Store
        self.log = log; st = self.st = Store.get(); t0 = time.time()
        self.N = st.N; self.days = st.days; self.D = len(st.days)
        self.day = np.asarray(st.day).astype(np.int32); self.tid = np.asarray(st.tid)
        yA = np.asarray(st.Akind["book60"], np.float64); yI = np.asarray(st.AI["book60"], np.float64)
        hold = int(np.searchsorted(self.days, HOLD))
        self.ok = np.asarray(st.elig) & np.isfinite(yA) & np.isfinite(yI) & (self.day < hold)
        if holdout:                                       # 🔍 recent-regime layer only (descriptive): matured rows up to today
            M = np.asarray(st.Mkind["book60"])
            self.ok = np.asarray(st.elig) & np.isfinite(yA) & np.isfinite(yI) & (M >= 0) & (M <= self.D - 1)
        if shuffle:                                       # negative control: outcomes permuted across rows WITHIN each day
            rng = np.random.default_rng(20261124); idx = np.flatnonzero(self.ok)
            dd = self.day[idx]; o = np.lexsort((rng.random(len(idx)), dd)); src = idx[o]; dst = idx[np.argsort(dd, kind="stable")]
            yA2, yI2 = yA.copy(), yI.copy(); yA2[dst] = yA[src]; yI2[dst] = yI[src]; yA, yI = yA2, yI2
        self.yA = np.where(self.ok, yA, 0.0); self.yI = np.where(self.ok, yI, 0.0)
        lo, hi = np.percentile(self.yA[self.ok], [1, 99]); self.yAw = np.clip(self.yA, lo, hi)
        lo, hi = np.percentile(self.yI[self.ok], [1, 99]); self.yIw = np.clip(self.yI, lo, hi)
        self.dense = {k: np.load(os.path.join(DN, f"{k}.npy"), mmap_mode="r") for k in DENSE}
        self.meta = st.meta; cov = st.meta.get("coverage") or {}
        self.hist = {n: (n.startswith("EDGE:") or bool((cov.get(n) or {}).get("hist"))) for n in st.meta["names"]}
        first = np.r_[True, self.tid[1:] != self.tid[:-1]]; self.tstart = np.flatnonzero(first)
        self.tlen = np.diff(np.r_[self.tstart, self.N])
        # windows over day index (purged)
        d = np.arange(self.D); self.disc, self.val = [], []
        for k in range(FOLDS):
            v0 = int(np.searchsorted(self.days, f"{2009 + 2 * k}-01-01")); v1 = int(np.searchsorted(self.days, f"{2011 + 2 * k}-01-01")) - 1
            self.disc.append(d + PURGE <= v0 - 1); self.val.append((d >= v0) & (d + PURGE <= v1))
        self.U = self.agg(np.flatnonzero(self.ok))
        self._bits = {}; self._call = {}; self._shift = {}; self.n_eval = 0
        log("Lab loaded", f"[{time.time()-t0:.0f}s]")

    # ── per-day aggregation ──
    def agg(self, r, filt=None, wins=False):
        r = r[self.ok[r]] if filt is None else r[self.ok[r] & filt[r]]
        d = self.day[r]; yA, yI = (self.yAw, self.yIw) if wins else (self.yA, self.yI)
        return (np.bincount(d, minlength=self.D).astype(np.float64), np.bincount(d, yA[r], self.D), np.bincount(d, yI[r], self.D))

    def bits(self, name):
        if name not in self._bits:
            b = np.zeros(self.N, bool); b[self.st.atom_rows(name)] = True; self._bits[name] = np.packbits(b)
        return self._bits[name]

    def has(self, name, r):
        b = self.bits(name); return ((b[r >> 3] >> (7 - (r & 7))) & 1).astype(bool)

    # ── rows of a term list (shift = per-ticker cyclic offsets for the placebo) ──
    def srows(self, name, off=None):
        r = self.st.atom_rows(name)
        if off is None:
            return r
        key = (name, id(off))
        if self._shift.get("off") is not off:              # one cache per placebo draw (parent, full and c share atoms)
            self._shift = {"off": off}
        if key not in self._shift:
            t = self.tid[r]; s = self.tstart[t]
            self._shift[key] = np.sort(s + (r - s + off[t]) % self.tlen[t])
        return self._shift[key]

    def seqrows(self, a, b, w, off=None):
        ra, rb = self.srows(a, off), self.srows(b, off)
        p = np.searchsorted(ra, rb - 1, side="right") - 1; ok = p >= 0
        c = np.where(ok, ra[np.clip(p, 0, None)], -10 ** 9); hit = ok & (rb - c >= 1) & (rb - c <= w)
        hit[hit] = self.tid[c[hit]] == self.tid[rb[hit]]
        return rb[hit]

    def rows(self, terms, off=None):
        pos = [t for t in terms if t[0] in ("a", "s")]
        sets = sorted(((self.srows(t[1], off) if t[0] == "a" else self.seqrows(t[1], t[2], t[3], off)) for t in pos), key=len)
        R = sets[0] if sets else np.flatnonzero(self.ok)
        for s in sets[1:]:
            R = np.intersect1d(R, s, assume_unique=True)
        R = R[self.ok[R]]
        for t in terms:
            if t[0] == "d":
                R = R[np.isin(np.asarray(self.dense[t[1]][R]), np.array(t[2], np.int8))]
            elif t[0] == "n":
                R = R[~(np.isin(R, self.srows(t[1], off), assume_unique=True) if off is not None else self.has(t[1], R))]
        return R

    def call(self, t, filt=None, wins=False, off=None):
        """per-day aggregates of ONE term over the whole universe (c-all of the interaction)."""
        key = (tkey(t), None if filt is None else id(filt), wins, off is not None and t[0] != "d")
        if (off is None or t[0] == "d") and key in self._call:
            return self._call[key]
        if t[0] == "n":
            U = self.Uf(filt, wins)
            a = self.agg(self.srows(t[1], off), filt, wins); out = tuple(u - x for u, x in zip(U, a))
        elif t[0] == "d":
            m = self.ok & np.isin(np.asarray(self.dense[t[1]]), np.array(t[2], np.int8))
            out = self.agg(np.flatnonzero(m), filt, wins)
        else:
            out = self.agg(self.rows([t], off), filt, wins)
        if off is None or t[0] == "d":
            self._call[key] = out
        return out

    def Uf(self, filt=None, wins=False):
        if filt is None and not wins:
            return self.U
        key = ("U", None if filt is None else id(filt), wins)
        if key not in self._call:
            self._call[key] = self.agg(np.flatnonzero(self.ok), filt, wins)
        return self._call[key]

    # ── per-day series of a candidate (A and A_idio) ──
    def series(self, cand, filt=None, wins=False, off=None):
        k = cand["kind"]
        if k == "level":
            n, sA, sI = self.agg(self.rows(cand["terms"], off), filt, wins); v = n > 0
            return _div(sA, n, v), _div(sI, n, v), v
        if k == "order":
            a = self.agg(self.rows(cand["terms"], off), filt, wins); b = self.agg(self.rows(cand["contrast"], off), filt, wins)
            v = (a[0] > 0) & (b[0] > 0)
            return _div(a[1], a[0], v) - _div(b[1], b[0], v), _div(a[2], a[0], v) - _div(b[2], b[0], v), v
        X = self.agg(self.rows(cand["parent"], off), filt, wins); Xc = self.agg(self.rows(cand["terms"], off), filt, wins)
        C = self.call(tuple(cand["c"]), filt, wins, off)
        return _inter(X, Xc, C, self.Uf(filt, wins))


def _div(s, n, v):
    out = np.zeros(len(n)); out[v] = s[v] / n[v]; return out


def _inter(X, Xc, C, U):
    Xn = tuple(x - y for x, y in zip(X, Xc)); Cn = tuple(u - c for u, c in zip(U, C))
    v = (Xc[0] > 0) & (Xn[0] > 0) & (C[0] > 0) & (Cn[0] > 0)
    fa = _div(Xc[1], Xc[0], v) - _div(Xn[1], Xn[0], v) - (_div(C[1], C[0], v) - _div(Cn[1], Cn[0], v))
    fi = _div(Xc[2], Xc[0], v) - _div(Xn[2], Xn[0], v) - (_div(C[2], C[0], v) - _div(Cn[2], Cn[0], v))
    return fa, fi, v


def wstat(x, v, w):
    m = v & w; k = int(m.sum())
    if k < 2:
        return np.nan, np.nan, k
    z = x[m]; return float(z.mean()), float(z.std(ddof=1) / math.sqrt(k)), k


def shrink(I, se):
    I, se = np.asarray(I, float), np.asarray(se, float); ok = np.isfinite(I) & np.isfinite(se)
    if ok.sum() < 3:
        return I
    tau2 = max(float(np.var(I[ok]) - np.mean(se[ok] ** 2)), 0.0)
    return I * tau2 / (tau2 + se ** 2) if tau2 > 0 else I * 0.0


# ───────────────────────────── miners ─────────────────────────────

class Collector:
    """keeps, per (fold, side, depth), the best candidates by DISCOVER I*; every evaluation goes to the trial table."""

    def __init__(self, lab, miner, keep):
        self.lab, self.miner, self.keep = lab, miner, keep; self.trials = []; self.cands = {}

    def stats(self, fi, v, n):
        """DISCOVER-window day-mean and SE per fold (support: ≥ 300 events and ≥ 100 days in the window)."""
        L = self.lab; I = np.full(FOLDS, np.nan); S = np.full(FOLDS, np.nan)
        for k in range(FOLDS):
            if n[L.disc[k]].sum() < 300:
                continue
            m, se, days = wstat(fi, v, L.disc[k])
            if days >= 100:
                I[k], S[k] = m, se
        return I, S

    def score(self, items, depth):
        """items: list of (cand, I[7], S[7]) → per fold I* (shrunk over the batch); every item is a logged trial."""
        L = self.lab; I = np.array([it[1] for it in items]); S = np.array([it[2] for it in items])
        L.n_eval += len(items)
        IS = np.column_stack([shrink(I[:, k], S[:, k]) for k in range(FOLDS)])
        for j, (cand, *_r) in enumerate(items):
            self.trials.append((self.miner, depth, cand["id"], *np.round(I[j], 4), *np.round(S[j], 4)))
        return I, S, IS

    def offer(self, items, IS, depth, beam, I=None, S=None):
        """candidates per fold × side: the best `keep` by I* plus every precise one (DISCOVER t ≥ 3, up to 3·keep) — a small but
        very stable effect (Coil-Floor: +0.13..0.27 A_idio, t ≈ 4) never tops a magnitude ranking; the best `beam` form the frontier."""
        nxt = {}
        for k in range(FOLDS):
            col = IS[:, k]; ok = np.isfinite(col)
            tt = (I[:, k] / S[:, k]) if I is not None else np.full(len(col), np.nan)
            for side in (1, -1):
                o = np.argsort(-side * np.where(ok, col, -side * np.inf))
                o = [j for j in o if ok[j] and side * col[j] > 0]
                extra = [j for j in o[self.keep:] if np.isfinite(tt[j]) and side * tt[j] >= 3][:2 * self.keep]
                for j in o[:self.keep] + extra:
                    c = items[j][0]; e = self.cands.setdefault(c["id"], {**c, "side": side, "folds": {}, "miner": self.miner, "depth": depth})
                    if e["side"] == side:
                        e["folds"][k] = round(float(col[j]), 4)
                for j in o[:beam]:
                    nxt[items[j][0]["id"]] = items[j][0]
        return list(nxt.values())


def miner_a(lab, beam=(60, 40, 25), keep=25, n_ext=250, max_seed_rows=1_500_000, log=print):
    t0 = time.time(); st = lab.st; col = Collector(lab, "A", keep)
    names = [n for n, k in zip(st.meta["names"], st.meta["kind"]) if lab.hist.get(n) and 300 <= st.meta["nrows"][st.idx[n]] <= max_seed_rows]
    items = []; aggs = {}
    for nm in names:
        r = lab.rows([("a", nm)]); a = lab.agg(r); v = a[0] > 0
        c = {"id": ckey([("a", nm)]), "kind": "level", "terms": [("a", nm)]}
        items.append((c, *col.stats(_div(a[2], a[0], v), v, a[0])))
    I, S, IS = col.score(items, 1)
    front = col.offer(items, IS, 1, beam[0], I, S)
    for X in front:
        r = lab.rows(X["terms"]); aggs[X["id"]] = (r, lab.agg(r))
    # extension pool: strongest sparse atoms by max |I*| over folds + every dense bin
    strength = np.nanmax(np.abs(np.nan_to_num(IS, nan=0.0)), axis=1)
    ext_sparse = [items[j][0]["terms"][0][1] for j in np.argsort(-strength)[:n_ext]]
    for nm in ext_sparse:
        lab.bits(nm)
    log(f"N4.1 depth 1: {len(items)} seeds · frontier {len(front)} · ext {len(ext_sparse)} sparse + {len(DENSE)} dense", f"[{time.time()-t0:.0f}s]")
    for depth in (2, 3, 4):
        items = []; done = set()
        for X in front:
            rX, aX = aggs.get(X["id"]) or (lambda r: (r, lab.agg(r)))(lab.rows(X["terms"]))
            used = {t[1] for t in X["terms"]}
            dX = lab.day[rX]; okX = lab.ok[rX]
            for nm in ext_sparse:
                if nm in used:
                    continue
                m = lab.has(nm, rX) & okX; rr = rX[m]
                if len(rr) < 300:
                    continue
                Xc = (np.bincount(dX[m], minlength=lab.D).astype(float), np.bincount(dX[m], lab.yA[rr], lab.D), np.bincount(dX[m], lab.yI[rr], lab.D))
                t = ("a", nm); cid = ckey(X["terms"] + [t])
                if cid in done:
                    continue
                done.add(cid); C = lab.call(t); fa, fi, v = _inter(aX, Xc, C, lab.U)
                c = {"id": cid, "kind": "inter", "terms": X["terms"] + [t], "parent": X["terms"], "c": t}
                items.append((c, *col.stats(fi, v, Xc[0])))
            for var in DENSE:
                if var in used:
                    continue
                nb = NB.get(var, 5); val = np.asarray(lab.dense[var][rX]).astype(np.int64); g = (val >= 0) & okX
                key = dX[g].astype(np.int64) * nb + val[g]
                cnt = np.bincount(key, minlength=lab.D * nb).reshape(lab.D, nb)
                sa = np.bincount(key, lab.yA[rX[g]], lab.D * nb).reshape(lab.D, nb); si = np.bincount(key, lab.yI[rX[g]], lab.D * nb).reshape(lab.D, nb)
                for b in range(nb):
                    if cnt[:, b].sum() < 300:
                        continue
                    t = ("d", var, (b,)); cid = ckey(X["terms"] + [t])
                    if cid in done:
                        continue
                    done.add(cid); C = lab.call(t); Xc = (cnt[:, b].astype(float), sa[:, b], si[:, b])
                    fa, fi, v = _inter(aX, Xc, C, lab.U)
                    c = {"id": cid, "kind": "inter", "terms": X["terms"] + [t], "parent": X["terms"], "c": t}
                    items.append((c, *col.stats(fi, v, Xc[0])))
        if not items:
            break
        I, S, IS = col.score(items, depth)
        front = col.offer(items, IS, depth, beam[min(depth - 1, len(beam) - 1)] if depth < 4 else 0, I, S)
        aggs = {}
        for X in front:                                   # rows of the next frontier
            r = lab.rows(X["terms"]); aggs[X["id"]] = (r, lab.agg(r))
        log(f"N4.1 depth {depth}: {len(items):,} evaluated · frontier {len(front)} · candidates {len(col.cands)}", f"[{time.time()-t0:.0f}s]")
    return col


def miner_c(lab, seeds, keep=25, w=10, log=print):
    t0 = time.time(); col = Collector(lab, "C", keep); items = []
    for i, a in enumerate(seeds):                         # each unordered pair once: side + = a→b beats b→a, side − = the reverse
        for b in seeds[i + 1:]:
            ab = ("s", a, b, w); ba = ("s", b, a, w)
            ra, rb = lab.rows([ab]), lab.rows([ba])
            if len(ra) < 300 or len(rb) < 300:
                continue
            x, y = lab.agg(ra), lab.agg(rb); v = (x[0] > 0) & (y[0] > 0)
            fi = _div(x[2], x[0], v) - _div(y[2], y[0], v)
            c = {"id": ckey([ab]) + " ⇄", "kind": "order", "terms": [ab], "contrast": [ba]}
            items.append((c, *col.stats(fi, v, np.minimum(x[0], y[0]))))
    if items:
        I, S, IS = col.score(items, 2); col.offer(items, IS, 2, 0, I, S)
    log(f"N4.3 sequences: {len(items):,} ordered pairs · candidates {len(col.cands)}", f"[{time.time()-t0:.0f}s]")
    return col


def miner_b(lab, sample=2_000_000, trees=150, keep=25, max_rules=400, log=print):
    """LightGBM leaves → rules. Features: every hist sparse atom with ≥ 300 fires (binary) + the dense bins (as numbers)."""
    import lightgbm as lgb
    from scipy import sparse as sp
    t0 = time.time(); st = lab.st; col = Collector(lab, "B", keep)
    rng = np.random.default_rng(20261124); pool = np.flatnonzero(lab.ok)
    R = np.sort(rng.choice(pool, min(sample, len(pool)), replace=False))
    names = [n for n in st.meta["names"] if lab.hist.get(n) and st.meta["nrows"][st.idx[n]] >= 300]
    cols_i, rows_i = [], []; buf = np.zeros(lab.N, bool)
    for j, nm in enumerate(names):
        ar = st.atom_rows(nm); buf[ar] = True; hit = np.flatnonzero(buf[R]); buf[ar] = False
        rows_i.append(hit); cols_i.append(np.full(len(hit), j, np.int32))
    Xs = sp.csr_matrix((np.ones(sum(map(len, rows_i)), np.float32), (np.concatenate(rows_i), np.concatenate(cols_i))), shape=(len(R), len(names)))
    Xd = np.column_stack([np.asarray(lab.dense[k][R]).astype(np.float32) for k in DENSE]); Xd[Xd < 0] = np.nan
    X = sp.hstack([Xs, sp.csr_matrix(np.nan_to_num(Xd, nan=-1))]).tocsr(); feats = names + list(DENSE)
    y = lab.yI[R]; dR = lab.day[R]
    log(f"N4.2 matrix {X.shape} nnz {X.nnz:,}", f"[{time.time()-t0:.0f}s]")
    rules = {}
    for k in range(FOLDS):
        m = lab.disc[k][dR]
        mdl = lgb.LGBMRegressor(n_estimators=trees, learning_rate=0.05, max_depth=4, num_leaves=15, min_child_samples=500,
                                subsample=0.7, subsample_freq=1, colsample_bytree=0.5, verbose=-1, random_state=7)
        mdl.fit(X[np.flatnonzero(m)], y[m])
        for tr in mdl.booster_.dump_model()["tree_info"]:
            def walk(node, conds):
                if "leaf_value" in node:
                    if node.get("leaf_count", 0) >= 500 and conds:
                        rules.setdefault(tuple(conds), abs(node["leaf_value"]) * math.sqrt(node["leaf_count"]))
                    return
                f = feats[node["split_feature"]]; thr = node["threshold"]
                for child, left in ((node["left_child"], True), (node["right_child"], False)):
                    if f in NB or f.startswith(("P:", "C:")):
                        nb = NB.get(f, 5); bins = tuple(b for b in range(nb) if (b <= thr) == left)
                        cond = ("d", f, bins) if 0 < len(bins) < nb else None
                    else:
                        cond = ("n", f) if left else ("a", f)
                    walk(child, conds + ([cond] if cond else []))
            walk(tr["tree_structure"], [])
        log(f"N4.2 fold {k}: {len(rules):,} leaf rules so far", f"[{time.time()-t0:.0f}s]")
    # merge repeated dense conditions on the same variable (intersection of bin sets), keep the order of the last split
    def norm_rule(conds):
        out = {}
        for c in conds:
            key = (c[0] if c[0] != "n" else "a", c[1])
            if c[0] == "d" and key in out:
                c = ("d", c[1], tuple(sorted(set(out.pop(key)[2]) & set(c[2]))))
                if not c[2]:
                    return None
            out.pop(key, None); out[key] = c
        return list(out.values())
    best = sorted(rules.items(), key=lambda kv: -kv[1])
    items = []; seen = set()
    for conds, _ in best:
        terms = norm_rule(list(conds))
        if not terms or len(terms) < 2 or not any(t[0] == "a" for t in terms) or ckey(terms) in seen:
            continue
        seen.add(ckey(terms))
        nonpos = [t for t in terms if t[0] != "a"]
        c = nonpos[-1] if nonpos else terms[-1]                 # the last context split = c; the parent keeps every present atom
        parent = [t for t in terms if t != c]
        Xr = lab.rows(parent); Xa = lab.agg(Xr); rr = lab.rows(terms); Xc = lab.agg(rr)
        if Xc[0].sum() < 300:
            continue
        fa, fi, v = _inter(Xa, Xc, lab.call(tuple(c)), lab.U)
        cand = {"id": ckey(terms), "kind": "inter", "terms": terms, "parent": parent, "c": c}
        items.append((cand, *col.stats(fi, v, Xc[0])))
        if len(items) >= max_rules:
            break
    if items:
        I, S, IS = col.score(items, 3); col.offer(items, IS, 3, 0, I, S)
    log(f"N4.2 rules evaluated {len(items):,} · candidates {len(col.cands)}", f"[{time.time()-t0:.0f}s]")
    return col


# ───────────────────────────── N4.5 gate ─────────────────────────────

def gate(lab, cands, n_trials, trial_sr, placebo=200, log=print):
    t0 = time.time(); rows = []; series = {}
    band = np.asarray(lab.dense["C:band"]); junk = np.asarray(lab.dense["C:junk"])
    fb = {b: band == b for b in range(3)}; fj0 = junk == 0
    for c in cands:
        fa, fi, v = lab.series(c); side = c["side"]; k0 = min(c["folds"])
        oos = [k for k in range(k0, FOLDS) if wstat(fa, v, lab.val[k])[2] >= 30]
        per = [wstat(fa, v, lab.val[k])[0] for k in oos]
        W = np.zeros(lab.D, bool)
        for k in oos:
            W |= lab.val[k]
        IA, seA, dA = wstat(fa, v, W); II, seI, _ = wstat(fi, v, W)
        r = {"id": c["id"], "miner": c["miner"], "kind": c["kind"], "depth": len(c["terms"]), "side": side, "k0": k0,
             "found_in": len(c["folds"]), "disc_I": float(np.mean(list(c["folds"].values()))), "n_oos": len(oos),
             "agree": int(sum(1 for x in per if np.isfinite(x) and side * x > 0)), "folds_val": [round(x, 3) for x in per],
             "I_A": IA, "se_A": seA, "days": dA, "I_idio": II, "terms": json.dumps(c["terms"], ensure_ascii=False),
             "label": " ∧ ".join(tname(t) for t in c["terms"]) + (f"  ⇄ {tname(c['contrast'][0])}" if c["kind"] == "order" else "")}
        rows.append(r); series[c["id"]] = (side * np.where(v & W, fa, np.nan))
    G = pd.DataFrame(rows)
    if G.empty:
        return G, {}
    G["Istar_A"] = shrink(G.I_A, G.se_A)
    G["g1"] = (G.n_oos >= 3) & (G.agree >= np.ceil(0.7 * G.n_oos)) & (G.side * G.Istar_A >= 0.3)
    G["g3"] = G.side * G.I_idio >= 0.2
    # (5) Romano-Wolf step-down + BH-FDR + SPA-type global p over ALL candidates; batch PBO on the full-OOS ones
    from overfit_stats import pbo_cscv
    rw, info5 = _multiple_testing(lab, G, series)
    for k_, v_ in rw.items():
        G[k_] = v_
    mon = pd.Series(lab.days).str[:7].to_numpy()
    full = G[G.k0 == 0]
    top = full.reindex(full.disc_I.abs().sort_values(ascending=False).index).head(60).id
    Mx = pd.DataFrame({i: pd.Series(series[i]).groupby(mon).mean() for i in top}).loc[lambda d: d.index >= "2009-01"].dropna(how="all")
    Mx = Mx.loc[:, Mx.notna().mean() > 0.8].fillna(0.0)
    pbo = pbo_cscv(Mx.to_numpy(), S=8)["pbo"] if Mx.shape[1] >= 2 else None
    G["g5"] = (G.rw_p < 0.05) & (pbo is not None and pbo <= 0.3)
    # (4) leave-one-out, (6) bands, (7) junk + winsorised — only where (1) and (3) hold (cheap first)
    G["g4"] = False; G["g6"] = False; G["g7"] = False; G["bands"] = None; G["p_placebo"] = np.nan
    G["I_J0"] = np.nan; G["I_wins"] = np.nan; G["placebo_n"] = np.nan
    by = {c["id"]: c for c in cands}
    for i in G.index[G.g1 & G.g3]:
        c = by[G.at[i, "id"]]; side = c["side"]; k0 = min(c["folds"])
        W = np.zeros(lab.D, bool)
        for k in range(k0, FOLDS):
            W |= lab.val[k]
        full = lab.series({"kind": "level", "terms": c["terms"]})
        lv = wstat(full[0], full[2], W)[0]; ok4 = True
        if c["kind"] != "order" and len(c["terms"]) > 1:
            for j in range(len(c["terms"])):
                sub = c["terms"][:j] + c["terms"][j + 1:]
                if not any(t[0] in ("a", "s") for t in sub):
                    continue
                s = lab.series({"kind": "level", "terms": sub}); ls = wstat(s[0], s[2], W)[0]
                if not (np.isfinite(ls) and side * (lv - ls) > 0):
                    ok4 = False; break
        elif c["kind"] == "order":
            a, b = c["terms"][0][1], c["terms"][0][2]
            for nm in (a, b):
                s = lab.series({"kind": "level", "terms": [("a", nm)]}); ls = wstat(s[0], s[2], W)[0]
                ok4 &= bool(np.isfinite(ls) and side * (lv - ls) > 0)
        G.at[i, "g4"] = ok4
        bands = {}
        for b, f in fb.items():
            x = lab.series(c, filt=f); m, se, dd = wstat(x[0], x[2], W)
            if dd >= 100:
                bands[b] = round(m, 3)
        G.at[i, "bands"] = json.dumps(bands); G.at[i, "g6"] = sum(1 for x in bands.values() if side * x > 0) >= 2
        xj = lab.series(c, filt=fj0); xw = lab.series(c, wins=True)
        G.at[i, "g7"] = bool(side * wstat(xj[0], xj[2], W)[0] > 0 and side * wstat(xw[0], xw[2], W)[0] > 0)
        G.at[i, "I_J0"] = wstat(xj[0], xj[2], W)[0]; G.at[i, "I_wins"] = wstat(xw[0], xw[2], W)[0]
    # (2) placebo last, survivors of everything else incl. the per-candidate DSR; sequential: stop as soon as 2 placebo draws reach
    # the observed value — p = (1 + #≥) / (1 + 200) can then no longer be < 0.01
    rng = np.random.default_rng(20261124)
    todo = G.index[G.g1 & G.g3 & G.g4 & G.g6 & G.g7 & (G.rw_p < 0.05)]
    log(f"N4.5 placebo on {len(todo)} candidates", f"[{time.time()-t0:.0f}s]")
    for n_done, i in enumerate(todo):
        if n_done % 10 == 0 and n_done:
            log(f"N4.5 placebo {n_done}/{len(todo)}", f"[{time.time()-t0:.0f}s]")
        c = by[G.at[i, "id"]]; side = c["side"]; obs = side * G.at[i, "I_A"]; k0 = min(c["folds"])
        W = np.zeros(lab.D, bool)
        for k in range(k0, FOLDS):
            W |= lab.val[k]
        null = []; hits = 0
        for _ in range(placebo):
            off = (lab.tlen * rng.uniform(0.1, 0.9, len(lab.tlen))).astype(np.int64)
            x = lab.series(c, off=off); z = side * wstat(x[0], x[2], W)[0]; null.append(z); hits += int(np.isfinite(z) and z >= obs)
            if hits >= 2:
                break
        G.at[i, "p_placebo"] = (1 + hits) / (1 + placebo) if hits < 2 else max((1 + hits) / (1 + len(null)), 0.0099 + 1e-9)
        G.at[i, "placebo_n"] = len(null)
    G["g2"] = G.p_placebo < 0.01
    # #junk rule: an effect that lives in J1-J3 (J0 keeps < ⅓ of it) is labelled junk-only and never goes to the Brain
    G["junk_only"] = (G.side * G.I_J0.astype(float)) < (G.side * G.I_A / 3)
    G["survivor"] = G.g1 & G.g2 & G.g3 & G.g4 & G.g5 & G.g6 & G.g7 & ~G.junk_only.fillna(False)
    G["killed_by"] = [next((g for g in ("g1", "g3", "g4", "g6", "g7", "g2", "g5") if not r[g]), "") for _, r in G.iterrows()]
    log(f"N4.5 multiple testing: Romano-Wolf p<.05 {info5['rw_n']} · BH q<.05 {info5['bh_n']} · SPA global p {info5['spa_p']:.3f}")
    log(f"N4.5 gate: {len(G)} candidates · pass (1) {int(G.g1.sum())} · (1)+(3) {int((G.g1 & G.g3).sum())} · "
        f"+(4)(6)(7) {int((G.g1 & G.g3 & G.g4 & G.g6 & G.g7).sum())} · placebo {int((G.g1 & G.g3 & G.g4 & G.g6 & G.g7 & G.g2).sum())} · "
        f"survivors {int(G.survivor.sum())} · PBO {pbo}", f"[{time.time()-t0:.0f}s]")
    return G, {"pbo": pbo, **info5}


def _multiple_testing(lab, G, series, B=1000, mb=20, seed=20261124):
    """Romano-Wolf step-down (FWER) and BH-FDR on the studentised pooled OOS mean of every candidate (side-adjusted, H0: ≤ 0).
    One stationary block bootstrap of the 2009-22 days, shared by all candidates."""
    days = np.flatnonzero(np.any([lab.val[k] for k in range(FOLDS)], axis=0)); T = len(days)
    X = np.column_stack([np.asarray(series[i])[days] for i in G.id]); ok = np.isfinite(X); S = np.where(ok, X, 0.0)
    n = ok.sum(0); m = S.sum(0) / np.maximum(n, 1)
    sd = np.sqrt(np.maximum((np.where(ok, X - m, 0.0) ** 2).sum(0) / np.maximum(n - 1, 1), 1e-12)); se = sd / np.sqrt(np.maximum(n, 1))
    t = np.where(n >= 30, m / se, -np.inf)
    rng = np.random.default_rng(seed); p_new = 1.0 / mb; Tstar = np.empty((B, len(t)), np.float32)
    for b in range(B):
        idx = np.empty(T, np.int64); j = rng.integers(T)
        for k in range(T):                                   # stationary bootstrap: continue the block or start a new one
            if k and rng.random() > p_new:
                j = (j + 1) % T
            else:
                j = rng.integers(T)
            idx[k] = j
        nb = ok[idx].sum(0); mb_ = S[idx].sum(0) / np.maximum(nb, 1)
        Tstar[b] = np.where(n >= 30, (mb_ - m) / se, -np.inf)
    o = np.argsort(-t); Ts = Tstar[:, o]
    suffix = np.maximum.accumulate(Ts[:, ::-1], axis=1)[:, ::-1]           # max over the candidates ranked at or below j
    p_sd = (suffix >= t[o][None, :]).mean(0); p_sd = np.maximum.accumulate(p_sd)  # step-down adjusted, monotone
    rw = np.empty(len(t)); rw[o] = p_sd
    praw = (Tstar >= t[None, :]).mean(0)
    q = np.empty(len(t)); r = np.argsort(praw); mm = len(t)
    qs = np.minimum.accumulate((praw[r] * mm / np.arange(1, mm + 1))[::-1])[::-1]; q[r] = np.minimum(qs, 1.0)
    spa = float((Tstar.max(1) >= t.max()).mean())
    return ({"t_oos": np.round(t, 2), "p_boot": np.round(praw, 4), "rw_p": np.round(rw, 4), "bh_q": np.round(q, 4)},
            {"spa_p": spa, "rw_n": int((rw < 0.05).sum()), "bh_n": int((q < 0.05).sum())})


# ───────────────────────────── batch ─────────────────────────────

def run(budget="full", shuffle=False, miners="ABC", log=print, out=None):
    t0 = time.time(); lab = Lab(log, shuffle=shuffle)
    B = {"full": dict(beam=(60, 40, 25), keep=25, n_ext=250), "small": dict(beam=(30, 15), keep=15, n_ext=120)}[budget]
    cols = []
    if "A" in miners:
        cols.append(miner_a(lab, log=log, **B))
    if "C" in miners:
        d1 = [c for c in (cols[0].cands.values() if cols else []) if c["depth"] == 1]
        seeds = [c["terms"][0][1] for c in sorted(d1, key=lambda c: -max(abs(x) for x in c["folds"].values()))]
        cols.append(miner_c(lab, seeds[:60], keep=B["keep"], log=log))
    if "B" in miners:
        cols.append(miner_b(lab, keep=B["keep"], log=log))
    cands = {}
    for col in cols:
        for cid, c in col.cands.items():
            cands.setdefault(cid, c)
    trials = pd.DataFrame([t for col in cols for t in col.trials],
                          columns=["miner", "depth", "id", *[f"I{k}" for k in range(FOLDS)], *[f"se{k}" for k in range(FOLDS)]])
    tsr = (trials[[f"I{k}" for k in range(FOLDS)]].to_numpy() / trials[[f"se{k}" for k in range(FOLDS)]].to_numpy()).ravel()
    tsr = tsr[np.isfinite(tsr)]
    # per-day SR of the trials ≈ t / √days — the DSR needs per-observation SRs: use t / √(median days in a fold window)
    trial_sr = tsr / math.sqrt(max(1, int(np.median([w.sum() for w in lab.disc]))))
    G, info = gate(lab, list(cands.values()), n_trials=lab.n_eval, trial_sr=trial_sr, placebo=200, log=log)
    batch = out or time.strftime("%Y%m%d_%H%M") + ("_shuffled" if shuffle else "")
    d = os.path.join(OUTD, batch); os.makedirs(d, exist_ok=True)
    trials.to_parquet(os.path.join(d, "trials.parquet"), index=False); G.to_parquet(os.path.join(d, "candidates.parquet"), index=False)
    summ = {"batch": batch, "built": time.strftime("%FT%T"), "budget": budget, "shuffled": shuffle, "miners": miners,
            "n_eval": int(lab.n_eval), "candidates": int(len(G)), "survivors": int(G.survivor.sum()) if len(G) else 0,
            "pbo": info.get("pbo"), "spa_p": info.get("spa_p"), "rw_n": info.get("rw_n"), "bh_n": info.get("bh_n"), "funnel": {g: int(G[g].sum()) for g in ("g1", "g3", "g4", "g6", "g7", "g2", "g5")} if len(G) else {},
            "by_miner": G.groupby("miner").survivor.agg(["size", "sum"]).astype(int).to_dict("index") if len(G) else {},
            "seconds": round(time.time() - t0)}
    json.dump(summ, open(os.path.join(d, "summary.json"), "w"), indent=1, ensure_ascii=False)
    os.makedirs(os.path.dirname(os.path.join(paths.LAKE, "ledger", "x")), exist_ok=True)
    with open(os.path.join(paths.LAKE, "ledger", "batches.jsonl"), "a") as f:      # batch-level record; trials.jsonl keeps the console schema
        f.write(json.dumps({"who": f"discovery {batch}", "when": time.strftime("%FT%T"), "n_trials": int(lab.n_eval),
                            "candidates": summ["candidates"], "survivors": summ["survivors"]}, ensure_ascii=False) + "\n")
    log("discovery batch", json.dumps(summ, ensure_ascii=False))
    return G, summ


def _cum(G):
    """cumulative funnel in the gate's real order (cheap checks first, placebo after Romano-Wolf, batch PBO last)."""
    m = np.ones(len(G), bool); out = [["კანდიდატი (miner-ებმა იპოვეს)", int(len(G))]]
    for g, lab in (("g1", "1 გამეორდა ახალ წლებში"), ("g3", "3 ფაქტორის გარეშეც"), ("g4", "4 ყოველი ნაწილი საჭიროა"), ("g6", "6 ≥ 2 ფასის ზოლში"),
                   ("g7", "7 junk-ის და კუდის გარეშეც")):
        m &= G[g].fillna(False).to_numpy(bool); out.append([lab, int(m.sum())])
    if "rw_p" in G:
        m &= (G.rw_p < 0.05).fillna(False).to_numpy(bool); out.append(["5 მრავალჯერადი ტესტი (Romano-Wolf)", int(m.sum())])
    m &= G.g2.fillna(False).to_numpy(bool); out.append(["2 placebo (დროის ძვრა)", int(m.sum())])
    m &= G.survivor.fillna(False).to_numpy(bool); out.append(["batch PBO + junk-only → გადარჩა", int(m.sum())])
    return out


def read(batch=None, limit=400):
    """⛏ reader: the batch list (newest first) and one batch's funnel + candidates (survivors first, then by stage reached)."""
    if not os.path.isdir(OUTD):
        return {"batches": []}
    bs = sorted((b for b in os.listdir(OUTD) if os.path.exists(os.path.join(OUTD, b, "summary.json"))),
                key=lambda b: os.path.getmtime(os.path.join(OUTD, b, "summary.json")), reverse=True)
    out = {"batches": [json.load(open(os.path.join(OUTD, b, "summary.json"))) for b in bs]}
    b = batch or next((x for x in bs if "shuffled" not in x and not x.startswith("smoke")), bs[0] if bs else None)
    if b:
        G = pd.read_parquet(os.path.join(OUTD, b, "candidates.parquet"))
        if len(G):
            stage = G[["g1", "g3", "g4", "g6", "g7", "g2", "g5"]].fillna(False).astype(int).cumprod(axis=1).sum(axis=1)
            G = G.assign(stage=stage).sort_values(["survivor", "stage", "Istar_A"], ascending=[False, False, False])
            cols = [c for c in ("id", "label", "miner", "kind", "depth", "side", "k0", "found_in", "disc_I", "n_oos", "agree", "folds_val", "I_A",
                                "Istar_A", "se_A", "days", "I_idio", "I_J0", "I_wins", "bands", "t_oos", "rw_p", "bh_q", "p_placebo", "g1", "g2", "g3", "g4", "g5", "g6",
                                "g7", "junk_only", "placebo_n", "survivor", "killed_by", "stage") if c in G]
            out["batch"] = b; out["rows"] = json.loads(G[cols].head(int(limit)).to_json(orient="records", force_ascii=False))
            out["funnel_cum"] = _cum(G)
            sh = b + "_shuffled"
            if os.path.exists(os.path.join(OUTD, sh, "candidates.parquet")):
                out["funnel_cum_shuffled"] = _cum(pd.read_parquet(os.path.join(OUTD, sh, "candidates.parquet")))
                out["shuffled_summary"] = json.load(open(os.path.join(OUTD, sh, "summary.json")))
    return out


if __name__ == "__main__":
    from analytics.weekly import due
    ap = argparse.ArgumentParser()
    ap.add_argument("--budget", default="full"); ap.add_argument("--shuffle", action="store_true"); ap.add_argument("--miners", default="ABC")
    ap.add_argument("--weekly", action="store_true", help="nightly hook: run only after the last NYSE session of a week")
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    if a.weekly and not due():
        print("discovery: weekly batch runs after the last session of a week — skipped"); sys.exit(0)
    run(a.budget, a.shuffle, a.miners, out=a.out); sys.exit(0)
