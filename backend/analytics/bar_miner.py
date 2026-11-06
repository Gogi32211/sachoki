"""⛏ Bar miner: every mark that fired on one Superchart bar, and every 1-, 2- and 3-mark combination of them, ranked on a SELECTION
window and shown again on a separate CHECK window the ranking never saw. Descriptive. The best of thousands of combinations is
always inflated on the window it was picked on; only the CHECK column says whether anything is left.

How (one request, ~10-30 s, single-flight under heavy_jobs.HEAVY):
  rows    = Book21-eligible lake rows with a matured Book60 outcome inside [selection.lo, check.hi]
  X       = rows × candidates bit matrix (row-packed, ~25 B per row); candidates = the bar's marks + its P:/C: context values
  singles + all pairs: X_wᵀ·diag(A)·X_w and X_wᵀ·X_w per window (float32 GEMM over row chunks)
  triples: grown from the best `SEEDS` pairs (Xᵀ·A on the pair's rows)
  a combination counts only if every term removes ≥ 5 % of the rows of the others (no nested twins)
  final list: exact day-mean ± day-cluster 95 % CI on both windows for the top screen candidates.
Score = A_<horizon> (h5 / h10 / h20 / book60: excess vs the same date × price band × ATR-quintile cell), pp.
Range mode (d0 < d): candidates are the range's marks twice — "on the last bar" and "anywhere in the last n bars" (window term,
built with a per-chain cumulative sum, the same rows the engine's {"window": n-1} selects) — plus the last bar's context."""
import time
import numpy as np
from .engine import Store
from .bar_atoms import bar_atoms, range_atoms, _index
from . import forksafe as FS
FS.install()                                                                   # every subprocess fork in the process waits for a running GEMM chunk
KINDS = ("h5", "h10", "h20", "book60")

MODES = {"20y": (("2004-01-01", "2014-12-31"), ("2015-01-01", None)),        # 20-year marks only
         "2021": (("2021-07-01", "2023-12-31"), ("2024-01-01", None))}       # every mark (most exist only from 2021-07)
MIN_N, MIN_DAYS, NEST, SEEDS, CHUNK, FINAL = 300, 100, 0.95, 40, 100_000, 80


def _day_cell(a, d):
    if len(a) < 2:
        return None
    u, inv = np.unique(d, return_inverse=True); s = np.bincount(inv, a) / np.bincount(inv); n = len(s)
    se = s.std(ddof=1) / np.sqrt(n) if n > 1 else np.nan
    return {"n": int(len(a)), "days": int(n), "day_mean": round(float(s.mean()), 3),
            "ci": [round(float(s.mean() - 1.96 * se), 3), round(float(s.mean() + 1.96 * se), 3)], "win": round(float((a > 0).mean() * 100), 1)}


class Cancelled(Exception):
    pass


def mine(ticker, d, mode="20y", as_of=None, top=15, log=None, stop=None, d0=None, horizon="book60", tol=1):
    """log(pct, msg) reports progress; stop (threading.Event) cancels at the next checkpoint (raises Cancelled)."""
    t0 = time.time()

    def say(pct, msg):
        if stop is not None and stop.is_set():
            raise Cancelled()
        if log:
            log(pct, f"[{time.time() - t0:5.1f}s] {msg}")
    rng = bool(d0) and d0 < d; horizon = horizon if horizon in KINDS else "book60"
    say(1, f"{ticker} {d0 + ' → ' if rng else ''}{d} · რეჟიმი {mode} · ჰორიზონტი {horizon} · მარკების ჩატვირთვა")
    st = Store.get(); info = range_atoms(ticker, d0, d) if rng else bar_atoms(ticker, d)
    if info.get("error"):
        return info
    nb = info["n"] if rng else 1
    (s_lo, s_hi), (c_lo, _) = MODES[mode]
    as_of = as_of or time.strftime("%Y-%m-%d"); as_of_day = int(np.searchsorted(st.days, as_of, side="right") - 1)
    dlo, dmid, dcut = int(np.searchsorted(st.days, s_lo)), int(np.searchsorted(st.days, s_hi, side="right") - 1), int(np.searchsorted(st.days, c_lo))

    # candidates: the bar's marks (20y mode: only marks with 20-year history) + its context values
    al = lambda x: ({"label": f'{x["atom"]} (={len(x["alias"]) + 1})', "alias": x["alias"]} if x.get("alias") else {})
    if not rng:
        cands = [{"atom": x["atom"], **al(x)} for x in info["atoms"] if mode != "20y" or x["hist"]]   # 👯 twins collapsed upstream
        cands += [{"atom": c["atom"], "in": [c["value"]], "label": f'{c["label"]}: {c["text"]}'} for c in info["context"]]
    else:
        # every ● cell of the range grid = (mark, day): the mark fired `lag` bars before the last bar (± tol bars) — the engine's
        # {"atom", "lag", "window"} term; plus "anywhere in the range" for marks seen on more than one day
        cands = []; seen_t = set()
        for x in info["atoms"]:
            if mode == "20y" and not x["hist"]:
                continue
            for b in x["bars"]:
                L = nb - 1 - b; lo_, hi_ = max(0, L - tol), min(nb - 1 + tol, L + tol)
                key = (x["atom"], lo_, hi_ - lo_)
                if key in seen_t:
                    continue
                seen_t.add(key)
                cands.append({"atom": x["atom"], **({"lag": lo_} if lo_ else {}), **({"window": hi_ - lo_} if hi_ > lo_ else {}),
                              "day": b + 1, "tol": tol, **al(x)})
            if len(x["bars"]) > 1:
                cands.append({"atom": x["atom"], "window": nb - 1, "any": True, **al(x)})       # anywhere in the range
        cands += [{"atom": c["atom"], "in": [c["values"][-1]], "label": f'{c["label"]}: {c["text"][-1]}'} for c in info["context"] if c["values"][-1] >= 0]
    K = len(cands)
    if K < 2:
        return {"error": "ამ ბარზე საკმარისი მარკი არ არის ამ რეჟიმისთვის"}
    say(3, f"{K} კანდიდატი ({len(info['context'])} კონტექსტი, 👯 {info.get('twins_merged', 0)} ტყუპი გაერთიანდა) · სამყაროს არჩევა")

    # universe rows
    A = st.Akind[horizon]; M = st.Mkind[horizon]
    E = np.flatnonzero(np.asarray(st.elig)).astype(np.int64)
    dd = np.asarray(st.day[E]); E = E[(dd >= dlo) & (dd <= as_of_day)]
    a = np.asarray(A[E], np.float32); m = np.asarray(M[E]); ok = np.isfinite(a) & (m >= 0) & (m <= as_of_day)
    E, a = E[ok], a[ok]; day = np.asarray(st.day[E]).astype(np.int32); del dd, m, ok
    win = np.full(len(E), -1, np.int8); win[day <= dmid] = 0; win[day >= dcut] = 1
    pos = np.full(st.N, -1, np.int32); pos[E] = np.arange(len(E), dtype=np.int32)
    first = np.sort(np.asarray(_index()[1]["first"])); startE = first[np.searchsorted(first, E, side="right") - 1]

    say(6, f"სამყარო: {len(E):,} ბარი (არჩევა {int((win == 0).sum()):,} · შემოწმება {int((win == 1).sum()):,}) · მატრიცის აწყობა")
    # row-packed bit matrix
    B = (K + 7) // 8; X = np.zeros((len(E), B), np.uint8); cs_atom = [None, None]
    for k, c in enumerate(cands):
        if k % 10 == 0:
            say(6 + int(40 * k / K), f"მატრიცა: {k}/{K} · {c['atom']}")
        if "in" in c:
            hit = np.flatnonzero(np.isin(np.asarray(st.dense_arr(c["atom"])[E]), np.array(c["in"], np.int8)))
        elif c.get("window") or c.get("lag"):
            # fired on any of the bars t-lag-window .. t-lag of the same chain: per-chain count via one cumulative sum (cached per mark)
            if cs_atom[0] != c["atom"]:
                j = st.idx[c["atom"]]; s0 = int(st.indptr[j]); n = int(st.nrows[j])
                x = np.zeros(st.N + 1, np.int32); x[np.asarray(st.rows[s0:s0 + n]).astype(np.int64) + 1] = 1
                cs_atom[:] = [c["atom"], np.cumsum(x, out=x)]
            cs = cs_atom[1]; L, w = c.get("lag", 0), c.get("window", 0)
            top_ = E - L; lo = np.maximum(E - L - w, startE)
            hit = np.flatnonzero((top_ >= startE) & (cs[np.maximum(top_, 0) + 1] - cs[lo] > 0))
        else:
            j = st.idx[c["atom"]]; s0 = int(st.indptr[j]); n = int(st.nrows[j]); hit = []
            for c0 in range(0, n, 5_000_000):
                p = pos[np.asarray(st.rows[s0 + c0:s0 + min(n, c0 + 5_000_000)])]; hit.append(p[p >= 0])
            hit = np.concatenate(hit) if hit else np.zeros(0, np.int32)
        X[hit, k // 8] |= np.uint8(128 >> (k % 8))
    del pos; cs_atom = None; tm = {"build": round(time.time() - t0, 1)}
    CH = max(10_000, min(CHUNK, int(1.5e8 / (K * 4))))                         # unpacked chunk ≤ ~150 MB however many candidates
    say(46, "ერთეულები და წყვილები (ყველა წყვილი ერთი მატრიცული გამრავლებით)")

    def unpack(rows):
        return np.unpackbits(X[rows], axis=1)[:, :K].astype(np.float32)

    # singles + pairs per window
    S = np.zeros((2, K, K), np.float64); N = np.zeros((2, K, K), np.float64)
    nch = sum(-(-int((win == w).sum()) // CH) for w in (0, 1)); ch = 0
    for w in (0, 1):
        idx = np.flatnonzero(win == w)
        for c0 in range(0, len(idx), CH):
            ch += 1
            if ch % 5 == 0:
                say(46 + int(24 * ch / nch), f"წყვილები: ნაწილი {ch}/{nch}")
            r = idx[c0:c0 + CH]; Xc = unpack(r)
            with FS.gemm():                                                    # fork-safe BLAS (forksafe.py)
                S[w] += Xc.T @ (Xc * a[r, None]); N[w] += Xc.T @ Xc
    tm["pairs"] = round(time.time() - t0, 1)
    res = {}                                                                   # key (sorted tuple) → screen stats

    def add(key, n0, s0, n1, s1):
        if n0 >= MIN_N:
            res[key] = (s0 / n0, n0, (s1 / n1) if n1 else None, n1)
    single_n = np.diag(N[0]) + np.diag(N[1])
    for i in range(K):
        add((i,), N[0, i, i], S[0, i, i], N[1, i, i], S[1, i, i])
    NT = N[0] + N[1]; I, J = np.triu_indices(K, 1)
    keep = (N[0][I, J] >= MIN_N) & (NT[I, J] <= NEST * np.minimum(single_n[I], single_n[J]))   # no (almost) nested pairs
    for i, j in zip(I[keep].tolist(), J[keep].tolist()):
        add((i, j), N[0, i, j], S[0, i, j], N[1, i, j], S[1, i, j])
    del I, J, keep, NT
    n_tested = len(res)
    say(70, f"{n_tested:,} ერთეული/წყვილი შემოწმდა · სამეულები {SEEDS} საუკეთესო/უარესი წყვილიდან")

    # triples from the best and worst pairs
    pairs = [k for k in res if len(k) == 2]
    seeds = sorted(pairs, key=lambda k: -res[k][0])[:SEEDS // 2] + sorted(pairs, key=lambda k: res[k][0])[:SEEDS // 2]
    col = lambda k: (X[:, k // 8] & np.uint8(128 >> (k % 8))) != 0
    for si, (i, j) in enumerate(dict.fromkeys(seeds)):
        if si % 4 == 0:
            say(70 + int(15 * si / len(seeds)), f"სამეულები: {si}/{len(seeds)} · {cands[i]['atom']} ∧ {cands[j]['atom']}")
        pij = N[0, i, j] + N[1, i, j]; both = col(i) & col(j); n0, s0, n1, s1 = (np.zeros(K) for _ in range(4))
        for w, nn, ss in ((0, n0, s0), (1, n1, s1)):
            rows = np.flatnonzero(both & (win == w))
            for c0 in range(0, len(rows), CH):
                r = rows[c0:c0 + CH]; Xs = unpack(r); nn += Xs.sum(0)
                with FS.gemm():
                    ss += Xs.T @ a[r]
        del both
        for k in range(K):
            if k in (i, j):
                continue
            key = tuple(sorted((i, j, k)))
            if key in res:
                continue
            nt = n0[k] + n1[k]
            if nt > NEST * min(pij, N[0, i, k] + N[1, i, k], N[0, j, k] + N[1, j, k]):
                continue
            add(key, n0[k], s0[k], n1[k], s1[k]); n_tested += 1

    tm["triples"] = round(time.time() - t0, 1)
    say(85, f"სულ {n_tested:,} კომბინაცია · ლიდერების ზუსტი დათვლა (დღის კლასტერი, ორივე ფანჯარა)")
    # exact day-cluster stats for the screen leaders, both sides
    def exact(key):
        msk = np.ones(len(E), bool)
        for k in key:
            msk &= col(k)
        out = {}
        for w, nm in ((0, "select"), (1, "check")):
            r = np.flatnonzero(msk & (win == w)); out[nm] = _day_cell(a[r].astype(np.float64), day[r])
        out["tickers"] = int(len(np.unique(np.asarray(st.tid[E[np.flatnonzero(msk)]]))))
        return out

    def term(k):
        c = cands[k]; t = {"atom": c["atom"]}
        if "in" in c:
            t["in"] = c["in"]
        if c.get("lag"):
            t["lag"] = c["lag"]
        if c.get("window"):
            t["window"] = c["window"]
        return t
    where = lambda c: ("ctx" if "in" in c else "window" if c.get("any") else {"day": c["day"], "tol": c["tol"]} if "day" in c else "last")

    def other(key):
        """every horizon on the same combination (rows of the chosen horizon's universe, matured per horizon)"""
        msk = np.ones(len(E), bool)
        for k in key:
            msk &= col(k)
        out = {}
        for kd in KINDS:
            ak = np.asarray(st.Akind[kd][E], np.float64); mk = np.asarray(st.Mkind[kd][E]); okk = msk & np.isfinite(ak) & (mk >= 0) & (mk <= as_of_day)
            out[kd] = {nm: _day_cell(ak[okk & (win == w)], day[okk & (win == w)]) for w, nm in ((0, "select"), (1, "check"))}
        return out
    lead = sorted(res, key=lambda k: -res[k][0])[:FINAL] + sorted(res, key=lambda k: res[k][0])[:FINAL]
    rows_out = []; seen = set()
    lead = list(dict.fromkeys(lead))
    for li, key in enumerate(lead):
        if li % 20 == 0:
            say(85 + int(14 * li / len(lead)), f"ზუსტი დათვლა: {li}/{len(lead)}")
        ex = exact(key); s = ex["select"]
        if not s or s["days"] < MIN_DAYS:
            continue
        c = ex["check"]; sig = (s["n"], s["day_mean"], c and c["n"], c and c["day_mean"])
        if sig in seen:
            continue                                                           # same rows as a listed one (twin marks)
        seen.add(sig)
        rows_out.append({"_key": key, "terms": [term(k) for k in key], "labels": [cands[k].get("label", cands[k]["atom"]) for k in key],
                         "where": [where(cands[k]) for k in key],
                         "aliases": [cands[k].get("alias", []) for k in key], "size": len(key),
                         "select": s, "check": c, "tickers": ex["tickers"],
                         "holds": None if not c or c["days"] < 30 else bool(np.sign(c["day_mean"]) == np.sign(s["day_mean"])),
                         "check_ci_clear": None if not c else bool(c["ci"][0] > 0 or c["ci"][1] < 0)})
    best = sorted([r for r in rows_out if r["select"]["day_mean"] > 0], key=lambda r: -r["select"]["day_mean"])[:top]
    worst = sorted([r for r in rows_out if r["select"]["day_mean"] < 0], key=lambda r: r["select"]["day_mean"])[:top]
    say(99, "ყველა ჰორიზონტი ლიდერებზე · სიტუაციის სიტყვა")
    from . import words as WD, situations as SIT
    words = {}
    for r_ in best + worst:
        r_["horizons"] = other(r_["_key"])
        msk = np.ones(len(E), bool)
        for k in r_["_key"]:
            msk &= col(k)
        dsc = WD.describe(E[msk]); r_["words"] = dsc
        h_ = dsc["headline"]; nm_ = (h_["emoji"] + " " + h_["ka"]) if h_ else "❓ უცნობი"; words[nm_] = words.get(nm_, 0) + 1
        if not h_:
            SIT.remember_unknown({"at": time.strftime("%FT%T"), "ticker": info["ticker"], "d": info.get("d1", info.get("d")), "mode": mode,
                                  "terms": [term(k) for k in r_["_key"]], "profile": SIT.profile(st, E[msk]), "words": WD.VERSION})
    for r_ in rows_out:
        r_.pop("_key", None)
    # what actually followed THIS bar (excess per horizon, when already matured)
    row = int(info["row"]) if not rng else None
    if rng:
        from .bar_atoms import _index as _ix
        st_, C_ = _ix(); dl = int(np.searchsorted(st.days, info["d1"]))
        for j in C_["by"].get(info["ticker"], []):
            a_, b_ = C_["first"][j], C_["ends"][j]; k_ = a_ + int(np.searchsorted(np.asarray(st.day[a_:b_]), dl))
            if k_ < b_ and st.day[k_] == dl:
                row = int(k_); break
    actual = None
    if row is not None:
        actual = {kd: (round(float(st.Akind[kd][row]), 2) if np.isfinite(st.Akind[kd][row]) and 0 <= st.Mkind[kd][row] <= as_of_day else None) for kd in KINDS}
    rep = lambda xs: f'{sum(1 for r in xs if r["holds"])}/{sum(1 for r in xs if r["holds"] is not None)}'
    base = {nm: _day_cell(a[win == w].astype(np.float64), day[win == w]) for w, nm in ((0, "select"), (1, "check"))}
    return {"ticker": info["ticker"], "d": info.get("d1", info.get("d")), "d0": info.get("d0") if rng else None, "bars": nb,
            "horizon": horizon, "actual": actual, "mode": mode, "tol": tol if rng else None, "situations": words, "dict_version": WD.VERSION,
            "windows": {"select": [s_lo, s_hi], "check": [c_lo, as_of]}, "candidates": K, "tested": int(n_tested), "twins_merged": info.get("twins_merged", 0),
            "universe": base, "best": best, "worst": worst, "replicate": {"best": rep(best), "worst": rep(worst)},
            "secs": round(time.time() - t0, 1), "timing": tm,
            "label": "descriptive — best-of-N on the selection window is inflated; only the CHECK column is evidence, a verdict needs a sealed study"}
