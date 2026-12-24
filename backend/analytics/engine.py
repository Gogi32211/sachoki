"""N2.2 / N2.3 / N3.1-N3.3 — the combination engine: evaluate ANY combination of Superchart marks, Edge fires, path features
and context, and return one standard report. Memory-mapped (atoms on the SSD); a typical evaluation is well under a second.

Expression (dict / JSON):
  {"terms": [
      {"atom": "sig_t1"},                                     sparse atom on the event bar t
      {"atom": "T|VOL7|vol7_up2", "lag": 1},                  ... on t−1
      {"atom": "sig_wk_up", "lag": 1, "window": 3},           ... on any of t−1 .. t−4
      {"atom": "C:rs", "in": [1]},                            dense atom, value at t ∈ list ("lag" allowed)
      {"atom": "P:ret20", "in": [0, 1], "not": true},         negation works for every term
      {"seq": ["sig_wk_up", "sig_wk_dn", "sig_wk_up"], "within": 1}   ordered: each next one 1..within bars after the previous, last on t
   ],
   "from": "2004-01-01", "to": "2026-12-31", "as_of": "2026-11-05", "who": "user"}
Universe = Book21-eligible bars (close ≥ 8, $vol ≥ 3M, clean 60-bar path or ended series). Outcomes are read only when matured on
as_of (N1.2). The report: per horizon (h5 / h10 / h20 / book60) n, days, tickers, mean, median, win %, day-mean with day-cluster
95 % CI, block-bootstrap CI (book60), date-matched placebo z; years, eras, SPY regime, price band, persistence; components
alone and leave-one-out; per-term interaction I = Δ_inside − Δ_everywhere. Every call is written to the trial ledger."""
import os, json, time, hashlib
import numpy as np, pandas as pd
from . import paths

A = os.path.join(paths.LAKE, "atoms"); DN = os.path.join(A, "dense"); OUT = os.path.join(A, "out")
KINDS = ("h5", "h10", "h20", "book60")
ERAS = (("2004-07", "2004", "2007"), ("2008-14", "2008", "2014"), ("2015-21", "2015", "2021"), ("2022-26", "2022", "2026"))
SPY = {0: "SPY↑ vol low", 1: "SPY↑ vol high", 2: "SPY↓ vol low", 3: "SPY↓ vol high"}
BAND = {0: "<$21", 1: "$21-89", 2: "≥$89"}
LEDGER = os.path.join(paths.LAKE, "ledger", "trials.jsonl")


class Store:
    _inst = None

    @classmethod
    def get(cls):
        meta_p = os.path.join(A, "atoms.json")
        if cls._inst is None or cls._inst.built != json.load(open(meta_p))["built"]:
            cls._inst = Store()
        return cls._inst

    def __init__(self):
        meta = json.load(open(os.path.join(A, "atoms.json")))
        self.built = meta["built"]; self.meta = meta
        self.idx = {n: i for i, n in enumerate(meta["names"])}
        self.nrows = np.array(meta["nrows"], np.int64)
        self.rows = np.load(os.path.join(A, "rows.npy"), mmap_mode="r")
        self.indptr = np.load(os.path.join(A, "indptr.npy"))
        self.tid = np.load(os.path.join(A, "tid.npy"), mmap_mode="r")
        # in RAM (~63 MB), not mapped: a failed page read of a mapped file on the external SSD kills the whole process with SIGBUS
        # (5 backend crashes 2026-12-20..24, all on an int16 scalar read); a plain read raises OSError instead
        self.day = np.load(os.path.join(A, "day.npy")); self.day.flags.writeable = False
        self.days = np.array(json.load(open(os.path.join(A, "days.json"))))
        self.year = np.array([int(d[:4]) for d in self.days], np.int16)
        self.N = len(self.tid)
        _cache(self)
        self.elig = np.load(os.path.join(OUT, "elig.npy"), mmap_mode="r")
        self.Akind = {k: np.load(os.path.join(OUT, f"A_{k}.npy"), mmap_mode="r") for k in KINDS}
        if os.environ.get("PROTOCOL_V3") == "1":                         # v3 re-run switch (research only, never set in the backend)
            self.Akind = _v3_market_excess(self); print("[V3-SWITCH] Store.Akind = R − same-day mean of eligible bars", flush=True)
        self.Mkind = {k: np.load(os.path.join(OUT, f"M_{k}.npy"), mmap_mode="r") for k in KINDS}
        self.dvar = {k: np.load(os.path.join(OUT, f"dayvar_{k}.npy")) for k in KINDS}       # [day, (n, sum, sumsq)]
        self.dense = {}
        self.AI = {k: np.load(os.path.join(OUT, f"AI_{k}.npy"), mmap_mode="r") for k in ("h20", "book60")
                   if os.path.exists(os.path.join(OUT, f"AI_{k}.npy"))}                    # N1.3 factor-free outcome

    def atom_rows(self, name):
        if name.startswith(("P:", "C:")):
            raise KeyError(f"{name} is a dense atom — use 'in'")
        j = self.idx[name]; a = self.indptr[j]
        return np.asarray(self.rows[a:a + self.nrows[j]], dtype=np.int64)

    def dense_arr(self, name):
        if name not in self.dense:
            self.dense[name] = np.load(os.path.join(DN, f"{name}.npy"), mmap_mode="r")
        return self.dense[name]


def _v3_market_excess(st):
    """Protocol v3 re-run: A_k := R_k − same-day mean of eligible bars with a finite R_k (outcomes.parquet)."""
    import pandas as pd
    O = pd.read_parquet(paths.OUTCOMES, columns=[f"R_{k}" for k in KINDS])
    day = np.asarray(st.day).astype(np.int64); el = np.asarray(st.elig); nd = len(st.days); out = {}
    for k in KINDS:
        r = O[f"R_{k}"].to_numpy(np.float64); ok = el & np.isfinite(r)
        n = np.bincount(day[ok], minlength=nd); s_ = np.bincount(day[ok], r[ok], minlength=nd)
        mu = np.divide(s_, n, out=np.full(nd, np.nan), where=n > 0); out[k] = r - mu[day]
    return out


def _cache(st):
    """outcome columns as memory-mapped arrays (built once per N1.1 build)."""
    os.makedirs(OUT, exist_ok=True)
    stamp = os.path.join(OUT, "stamp.txt"); src = str(os.path.getmtime(paths.OUTCOMES))
    if os.path.exists(stamp) and open(stamp).read() == src:
        return
    O = pd.read_parquet(paths.OUTCOMES, columns=["eligible"] + [f"A_{k}" for k in KINDS] + [f"matured_{k}" for k in KINDS])
    np.save(os.path.join(OUT, "elig.npy"), O.eligible.to_numpy(bool))
    dpos = {d: i for i, d in enumerate(st.days)}
    for k in KINDS:
        a = O[f"A_{k}"].to_numpy(np.float32); np.save(os.path.join(OUT, f"A_{k}.npy"), a)
        m = O[f"matured_{k}"].map(dpos).fillna(-1).to_numpy(np.int16); np.save(os.path.join(OUT, f"M_{k}.npy"), m)
        ok = O.eligible.to_numpy(bool) & np.isfinite(a); d = np.asarray(st.day)[ok]; x = a[ok].astype(np.float64)
        dv = np.zeros((len(st.days), 3)); dv[:, 0] = np.bincount(d, minlength=len(st.days)); dv[:, 1] = np.bincount(d, x, len(st.days))
        dv[:, 2] = np.bincount(d, x * x, len(st.days)); np.save(os.path.join(OUT, f"dayvar_{k}.npy"), dv)
    open(stamp, "w").write(src)


# ───────────────────────────── expression → rows ─────────────────────────────

def _shift_ok(st, r, k):
    """rows r shifted forward by k bars on the same chain (an event at t−k → the bar t)."""
    t = r + k; t = t[t < st.N]
    return t[np.asarray(st.tid[t]) == np.asarray(st.tid[t - k])]


def _prev_within(st, targets, prev, w):
    """targets that have a row of `prev` 1..w bars earlier on the same chain."""
    if not len(prev) or not len(targets):
        return targets[:0]
    p = np.searchsorted(prev, targets - 1, side="right") - 1
    ok = p >= 0; cand = np.where(ok, prev[np.clip(p, 0, None)], -10**9)
    hit = ok & (targets - cand <= w) & (targets - cand >= 1)
    hit[hit] = np.asarray(st.tid[cand[hit]]) == np.asarray(st.tid[targets[hit]])
    return targets[hit]


def _term_rows(st, t):
    """set of lake rows t (event bars) satisfying one sparse / seq term (before negation)."""
    if "seq" in t:
        w = int(t.get("within", 1)); seq = t["seq"]
        cur = st.atom_rows(seq[0])
        for nm in seq[1:]:
            cur = _prev_within(st, st.atom_rows(nm), cur, w)
        return _shift_ok(st, cur, int(t.get("lag", 0))) if t.get("lag") else cur
    base = st.atom_rows(t["atom"]); lag = int(t.get("lag", 0)); w = int(t.get("window", 0))
    if lag == 0 and w == 0:
        return base
    parts = [_shift_ok(st, base, k) for k in range(lag, lag + w + 1)]
    return np.unique(np.concatenate(parts)) if len(parts) > 1 else parts[0]


def _dense_ok(st, t, rows):
    arr = st.dense_arr(t["atom"]); lag = int(t.get("lag", 0)); vals = np.array(t["in"], np.int8)
    if lag == 0:
        return np.isin(np.asarray(arr[rows]), vals)
    src = rows - lag; good = src >= 0
    good[good] = np.asarray(st.tid[src[good]]) == np.asarray(st.tid[rows[good]])
    out = np.zeros(len(rows), bool); out[good] = np.isin(np.asarray(arr[src[good]]), vals)
    return out


def rows_for(st, terms, lo="2004-01-01", hi="2099-12-31"):
    dlo, dhi = np.searchsorted(st.days, lo), np.searchsorted(st.days, hi, side="right") - 1
    pos_sparse = [t for t in terms if not t.get("not") and ("seq" in t or not t["atom"].startswith(("P:", "C:")))]
    if pos_sparse:
        sets = sorted((_term_rows(st, t) for t in pos_sparse), key=len)
        R = sets[0]
        for s in sets[1:]:
            R = np.intersect1d(R, s, assume_unique=True)
    else:
        R = np.flatnonzero(np.asarray(st.elig)).astype(np.int64)
    R = R[np.asarray(st.elig[R])]
    dd = np.asarray(st.day[R]); R = R[(dd >= dlo) & (dd <= dhi)]
    for t in terms:
        if t in pos_sparse:
            continue
        if "seq" not in t and t["atom"].startswith(("P:", "C:")):
            ok = _dense_ok(st, t, R)
        else:
            ok = np.isin(R, _term_rows(st, t), assume_unique=False)
        R = R[~ok] if t.get("not") else R[ok]
    return R


# ───────────────────────────── statistics (N3.1-N3.3) ─────────────────────────────

def _cell(x, d):
    """day-mean with day-cluster 95 % CI."""
    if len(x) < 2:
        return None
    s = pd.Series(x).groupby(d).mean(); n = len(s)
    se = s.std(ddof=1) / np.sqrt(n) if n > 1 else np.nan
    return {"n": int(len(x)), "days": int(n), "day_mean": round(float(s.mean()), 3),
            "lo": round(float(s.mean() - 1.96 * se), 3), "hi": round(float(s.mean() + 1.96 * se), 3)}


def _block_ci(x, d, B=500, mb=20, seed=20261124):
    s = pd.Series(x).groupby(d).mean().to_numpy(); n = len(s)
    if n < 30:
        return None
    rng = np.random.default_rng(seed); out = np.empty(B)
    for b in range(B):
        idx = np.empty(n, np.int64); i = 0
        while i < n:
            st_ = rng.integers(n); L = rng.geometric(1 / mb); k = min(L, n - i); idx[i:i + k] = (st_ + np.arange(k)) % n; i += k
        out[b] = s[idx].mean()
    return [round(float(np.percentile(out, 2.5)), 3), round(float(np.percentile(out, 97.5)), 3)]


def _kind_stats(st, R, k, as_of_day, full, arr=None):
    a = np.asarray((st.Akind[k] if arr is None else arr)[R], np.float64); m = np.asarray(st.Mkind[k][R])
    ok = np.isfinite(a) & (m >= 0) & (m <= as_of_day)
    a, Rk = a[ok], R[ok]
    if len(a) < 2:
        return {"n": int(len(a))}
    d = np.asarray(st.day[Rk]); c = _cell(a, d)
    dv = st.dvar[k]; n_d = np.bincount(d, minlength=len(st.days)).astype(float)
    var_d = np.where(dv[:, 0] > 1, (dv[:, 2] - dv[:, 1] ** 2 / np.maximum(dv[:, 0], 1)) / np.maximum(dv[:, 0] - 1, 1), 0.0)
    pse = np.sqrt((n_d * var_d).sum()) / len(a)                                        # date-matched random rows, same counts
    res = {"n": int(len(a)), "days": c["days"], "tickers": int(len(np.unique(np.asarray(st.tid[Rk])))),
           "mean": round(float(a.mean()), 3), "median": round(float(np.median(a)), 3), "win": round(float((a > 0).mean() * 100), 1),
           "day_mean": c["day_mean"], "ci": [c["lo"], c["hi"]],
           "placebo_z": round(float(a.mean() / pse), 2) if (pse > 0 and arr is None) else None}
    if full:
        res["block_ci"] = _block_ci(a, d)
        y = st.year[d]; yrs = {}
        for yy in np.unique(y):
            cc = _cell(a[y == yy], d[y == yy])
            if cc:
                yrs[int(yy)] = cc
        res["years"] = yrs
        v = np.array([yrs[k_]["day_mean"] for k_ in sorted(yrs)])
        res["years_pos"] = f"{int((v > 0).sum())}/{len(v)}"
        res["same_sign_next_year"] = round(float(np.mean(np.sign(v[:-1]) == np.sign(v[1:]))), 2) if len(v) > 2 else None
        res["eras"] = {}
        for nm, a0, a1 in ERAS:
            mm = (y >= int(a0)) & (y <= int(a1)); res["eras"][nm] = _cell(a[mm], d[mm])
        spy = np.asarray(st.dense_arr("C:spy")[Rk]); band = np.asarray(st.dense_arr("C:band")[Rk])
        res["spy"] = {SPY[s]: _cell(a[spy == s], d[spy == s]) for s in SPY}
        res["band"] = {BAND[b]: _cell(a[band == b], d[band == b]) for b in BAND}
    return res


def _quick(st, R, k, as_of_day):
    a = np.asarray(st.Akind[k][R], np.float64); m = np.asarray(st.Mkind[k][R]); ok = np.isfinite(a) & (m >= 0) & (m <= as_of_day)
    if ok.sum() < 2:
        return {"n": int(ok.sum())}
    c = _cell(a[ok], np.asarray(st.day[R[ok]]))
    return {"n": c["n"], "days": c["days"], "day_mean": c["day_mean"], "ci": [c["lo"], c["hi"]], "sum": float(a[ok].sum())}


def evaluate(expr: dict, ledger: bool = True) -> dict:
    t0 = time.time(); st = Store.get()
    terms = expr["terms"]; lo, hi = expr.get("from", "2004-01-01"), expr.get("to", "2099-12-31")
    as_of = expr.get("as_of") or time.strftime("%Y-%m-%d")
    as_of_day = int(np.searchsorted(st.days, as_of, side="right") - 1)
    for t in terms:
        for nm in (t.get("seq") or [t.get("atom")]):
            if nm not in st.idx and not str(nm).startswith(("P:", "C:")):
                raise KeyError(f"unknown atom: {nm}")
    R = rows_for(st, terms, lo, hi)
    rep = {"expr": expr, "as_of": as_of, "events": int(len(R)),
           "kinds": {k: _kind_stats(st, R, k, as_of_day, full=(k in ("book60", "h10"))) for k in KINDS},
           # the same events with the day's factor returns removed (RS, momentum, reversal, drawdown, size, sector — N1.3)
           "idio": {k: _kind_stats(st, R, k, as_of_day, full=(k == "book60"), arr=st.AI[k]) for k in st.AI}}
    if len(terms) >= 2 and expr.get("components", True):
        U = rows_for(st, [], lo, hi); comp = {}
        for i, t in enumerate(terms):
            label = t.get("atom") or "→".join(t["seq"])
            alone = rows_for(st, [t], lo, hi); others = rows_for(st, terms[:i] + terms[i + 1:], lo, hi)
            q_alone, q_loo = _quick(st, alone, "book60", as_of_day), _quick(st, others, "book60", as_of_day)
            # interaction: lift of term i inside the other terms minus its lift over the whole universe (book60, event means)
            def lift(base, with_t):
                qa, qb = _quick(st, with_t, "book60", as_of_day), _quick(st, base, "book60", as_of_day)
                if qa.get("n", 0) < 2 or qb.get("n", 0) - qa.get("n", 0) < 2:
                    return None
                return qa["sum"] / qa["n"] - (qb["sum"] - qa["sum"]) / (qb["n"] - qa["n"])
            inside = lift(others, R); everywhere = lift(U, alone)
            comp[label] = {"alone": {k: v for k, v in q_alone.items() if k != "sum"},
                           "without_it": {k: v for k, v in q_loo.items() if k != "sum"},
                           "lift_inside": None if inside is None else round(inside, 3),
                           "lift_everywhere": None if everywhere is None else round(everywhere, 3),
                           "interaction": None if inside is None or everywhere is None else round(inside - everywhere, 3)}
        rep["components"] = comp
    warn = []; b60 = rep["kinds"]["book60"]
    if b60.get("n", 0) < 300 or b60.get("days", 0) < 100:
        warn.append(f"მცირე ნიმუში: {b60.get('n', 0)} მოვლენა / {b60.get('days', 0)} დღე — CI ფართოა, ეს მხოლოდ ორიენტირია")
    used = [n for t in terms for n in (t.get("seq") or [t.get("atom")])]
    two = [n for n in used if n in st.meta.get("two_era", [])]
    if two:
        warn.append(f"ორ-ეპოქიანი მარკი (hist ≠ prod სიხშირე): {', '.join(two)} — 2004-21 და 2021-26 ცალკე წაიკითხე (ეპოქები)")
    prod_only = [n for n in used if n in st.idx and st.meta["kind"][st.idx[n]] == "mark" and not ((st.meta.get("coverage") or {}).get(n) or {}).get("hist")]
    if prod_only and lo < "2021-07-01":
        warn.append(f"მხოლოდ 2021-07-დან არსებული მარკი: {', '.join(prod_only[:5])} — 20-წლიანი ისტორია მას არ აქვს")
    rep["warnings"] = warn
    rep["secs"] = round(time.time() - t0, 2)
    rep["label"] = "descriptive — not a verdict (N4.5 replication gate + sealed study decide)"
    if ledger:
        os.makedirs(os.path.dirname(LEDGER), exist_ok=True)
        b = rep["kinds"]["book60"]
        rec = {"id": hashlib.sha1(json.dumps(terms, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:12], "at": time.strftime("%FT%T"),
               "who": expr.get("who", "user"), "terms": terms, "from": lo, "to": hi, "as_of": as_of,
               "n": b.get("n"), "days": b.get("days"), "day_mean": b.get("day_mean"), "ci": b.get("ci")}
        with open(LEDGER, "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        rep["trial_id"] = rec["id"]
    return rep


def search_atoms(q: str = "", limit: int = 50):
    st = Store.get(); q = q.lower(); out = []
    for nm in st.meta["dense"]:
        if q in nm.lower():
            out.append({"name": nm, "kind": "dense", "family": nm.split(":")[0], "rows": None})
    for nm, kd, fm, n in zip(st.meta["names"], st.meta["kind"], st.meta["family"], st.meta["nrows"]):
        if q in nm.lower() or q in str(fm).lower():
            cov = (st.meta.get("coverage") or {}).get(nm) or {}
            out.append({"name": nm, "kind": kd, "family": fm, "rows": n, "first": cov.get("first"), "hist": cov.get("hist"),
                        "two_era": nm in st.meta.get("two_era", [])})
        if len(out) >= limit:
            break
    return out
