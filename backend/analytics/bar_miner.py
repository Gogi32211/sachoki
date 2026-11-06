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
Score = A_book60 (excess vs the same date × price band × ATR-quintile cell), pp."""
import time
import numpy as np
from .engine import Store
from .bar_atoms import bar_atoms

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


def mine(ticker, d, mode="20y", as_of=None, top=15, log=None, stop=None):
    """log(pct, msg) reports progress; stop (threading.Event) cancels at the next checkpoint (raises Cancelled)."""
    t0 = time.time()

    def say(pct, msg):
        if stop is not None and stop.is_set():
            raise Cancelled()
        if log:
            log(pct, f"[{time.time() - t0:5.1f}s] {msg}")
    say(1, f"{ticker} {d} · რეჟიმი {mode} · ბარის მარკების ჩატვირთვა")
    st = Store.get(); info = bar_atoms(ticker, d)
    if info.get("error"):
        return info
    (s_lo, s_hi), (c_lo, _) = MODES[mode]
    as_of = as_of or time.strftime("%Y-%m-%d"); as_of_day = int(np.searchsorted(st.days, as_of, side="right") - 1)
    dlo, dmid, dcut = int(np.searchsorted(st.days, s_lo)), int(np.searchsorted(st.days, s_hi, side="right") - 1), int(np.searchsorted(st.days, c_lo))

    # candidates: the bar's marks (20y mode: only marks with 20-year history) + its context values
    cands = [{"atom": x["atom"], **({"label": f'{x["atom"]} (={len(x["alias"]) + 1})', "alias": x["alias"]} if x.get("alias") else {})}
             for x in info["atoms"] if mode != "20y" or x["hist"]]                     # 👯 twins already collapsed by bar_atoms
    cands += [{"atom": c["atom"], "in": [c["value"]], "label": f'{c["label"]}: {c["text"]}'} for c in info["context"]]
    K = len(cands)
    if K < 2:
        return {"error": "ამ ბარზე საკმარისი მარკი არ არის ამ რეჟიმისთვის"}
    say(3, f"{K} კანდიდატი ({len(info['context'])} კონტექსტი, 👯 {info.get('twins_merged', 0)} ტყუპი გაერთიანდა) · სამყაროს არჩევა")

    # universe rows
    A = st.Akind["book60"]; M = st.Mkind["book60"]
    E = np.flatnonzero(np.asarray(st.elig)).astype(np.int64)
    dd = np.asarray(st.day[E]); E = E[(dd >= dlo) & (dd <= as_of_day)]
    a = np.asarray(A[E], np.float32); m = np.asarray(M[E]); ok = np.isfinite(a) & (m >= 0) & (m <= as_of_day)
    E, a = E[ok], a[ok]; day = np.asarray(st.day[E]).astype(np.int32); del dd, m, ok
    win = np.full(len(E), -1, np.int8); win[day <= dmid] = 0; win[day >= dcut] = 1
    pos = np.full(st.N, -1, np.int32); pos[E] = np.arange(len(E), dtype=np.int32)

    say(6, f"სამყარო: {len(E):,} ბარი (არჩევა {int((win == 0).sum()):,} · შემოწმება {int((win == 1).sum()):,}) · მატრიცის აწყობა")
    # row-packed bit matrix
    B = (K + 7) // 8; X = np.zeros((len(E), B), np.uint8)
    for k, c in enumerate(cands):
        if k % 10 == 0:
            say(6 + int(40 * k / K), f"მატრიცა: {k}/{K} · {c['atom']}")
        if "in" in c:
            hit = np.flatnonzero(np.isin(np.asarray(st.dense_arr(c["atom"])[E]), np.array(c["in"], np.int8)))
        else:
            j = st.idx[c["atom"]]; s0 = int(st.indptr[j]); n = int(st.nrows[j]); hit = []
            for c0 in range(0, n, 5_000_000):
                p = pos[np.asarray(st.rows[s0 + c0:s0 + min(n, c0 + 5_000_000)])]; hit.append(p[p >= 0])
            hit = np.concatenate(hit) if hit else np.zeros(0, np.int32)
        X[hit, k // 8] |= np.uint8(128 >> (k % 8))
    del pos; tm = {"build": round(time.time() - t0, 1)}
    say(46, "ერთეულები და წყვილები (ყველა წყვილი ერთი მატრიცული გამრავლებით)")

    def unpack(rows):
        return np.unpackbits(X[rows], axis=1)[:, :K].astype(np.float32)

    # singles + pairs per window
    S = np.zeros((2, K, K), np.float64); N = np.zeros((2, K, K), np.float64)
    nch = sum(-(-int((win == w).sum()) // CHUNK) for w in (0, 1)); ch = 0
    for w in (0, 1):
        idx = np.flatnonzero(win == w)
        for c0 in range(0, len(idx), CHUNK):
            ch += 1
            if ch % 5 == 0:
                say(46 + int(24 * ch / nch), f"წყვილები: ნაწილი {ch}/{nch}")
            r = idx[c0:c0 + CHUNK]; Xc = unpack(r)
            S[w] += Xc.T @ (Xc * a[r, None]); N[w] += Xc.T @ Xc
    tm["pairs"] = round(time.time() - t0, 1)
    res = {}                                                                   # key (sorted tuple) → screen stats

    def add(key, n0, s0, n1, s1):
        if n0 >= MIN_N:
            res[key] = (s0 / n0, n0, (s1 / n1) if n1 else None, n1)
    single_n = np.diag(N[0]) + np.diag(N[1])
    for i in range(K):
        add((i,), N[0, i, i], S[0, i, i], N[1, i, i], S[1, i, i])
    for i in range(K):
        for j in range(i + 1, K):
            nij = N[0, i, j] + N[1, i, j]
            if nij > NEST * min(single_n[i], single_n[j]):
                continue                                                       # one term is (almost) inside the other
            add((i, j), N[0, i, j], S[0, i, j], N[1, i, j], S[1, i, j])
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
            for c0 in range(0, len(rows), CHUNK):
                r = rows[c0:c0 + CHUNK]; Xs = unpack(r); nn += Xs.sum(0); ss += Xs.T @ a[r]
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
        return t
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
        rows_out.append({"terms": [term(k) for k in key], "labels": [cands[k].get("label", cands[k]["atom"]) for k in key],
                         "aliases": [cands[k].get("alias", []) for k in key], "size": len(key),
                         "select": s, "check": c, "tickers": ex["tickers"],
                         "holds": None if not c or c["days"] < 30 else bool(np.sign(c["day_mean"]) == np.sign(s["day_mean"])),
                         "check_ci_clear": None if not c else bool(c["ci"][0] > 0 or c["ci"][1] < 0)})
    best = sorted([r for r in rows_out if r["select"]["day_mean"] > 0], key=lambda r: -r["select"]["day_mean"])[:top]
    worst = sorted([r for r in rows_out if r["select"]["day_mean"] < 0], key=lambda r: r["select"]["day_mean"])[:top]
    rep = lambda xs: f'{sum(1 for r in xs if r["holds"])}/{sum(1 for r in xs if r["holds"] is not None)}'
    base = {nm: _day_cell(a[win == w].astype(np.float64), day[win == w]) for w, nm in ((0, "select"), (1, "check"))}
    return {"ticker": info["ticker"], "d": info["d"], "mode": mode,
            "windows": {"select": [s_lo, s_hi], "check": [c_lo, as_of]}, "candidates": K, "tested": int(n_tested), "twins_merged": info.get("twins_merged", 0),
            "universe": base, "best": best, "worst": worst, "replicate": {"best": rep(best), "worst": rep(worst)},
            "secs": round(time.time() - t0, 1), "timing": tm,
            "label": "descriptive — best-of-N on the selection window is inflated; only the CHECK column is evidence, a verdict needs a sealed study"}
