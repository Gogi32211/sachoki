"""BOX_RETEST_PATH_V1 — features only, NO outcome is read (no R2 / A2 / M2 / forward column is touched).
usage (repo root):  nice -n 10 backend/.venv/bin/python research_out/box_retest_path_v1/features.py

Events = the app's ▭ box UP exits — ai_journal.structure.box_causal (= bases.track_causal, BOX_CFG, causal; the 🧩 STRUCT row's
detector): a close above the box ceiling + tol (½ ATR), drawn exits only (marked: BOX_COOL 20). Source: FAKE_BREAK_V1
data/exits_real.parquet (Book21 rows, liquid-500 exit days, 2004-01 … 2026-09); ONLY its as-of-t columns are read
(row, up, marked, floor, ceil, tol, blen, hpct) — its outcome / forward columns (k, ext, opp*, mfe20, mae20, ret20, A2_*) are never loaded.
Level = the box ceiling (flat). After the exit bar b, bars j = b+1 … b+20 (atr = frame atr_14):
  FAIL    first j with close < ceil − 0.5·atr(j)                                       (before any retest)
  RETEST  first j ≥ b+2 with low ≤ ceil + 0.25·atr(j) and close > ceil                 → r = j
  NONE    neither within 20 bars
Entries / features / marks exactly as TL_RETEST_V1 (line → ceiling); box features added: box_h (height %), box_len (bars).
→ data/events.parquet, data/marks.npz, data/meta.json"""
import os, sys, time, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
from numba import njit  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
FIRST, LAST = "2004-01-02", "2026-10-28"
L_, WIN, COOL = 14, 20, 20
LAKE_A = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"


@njit(cache=False)
def _atr_rma(h, l, c, n):
    m = len(c); out = np.full(m, np.nan)
    if m < n:
        return out
    tr = np.empty(m)
    for i in range(m):
        pc = c[i - 1] if i > 0 else c[0]
        tr[i] = max(h[i] - l[i], max(abs(h[i] - pc), abs(l[i] - pc)))
    out[n - 1] = tr[:n].mean()
    for i in range(n, m):
        out[i] = (out[i - 1] * (n - 1) + tr[i]) / n
    return out


@njit(cache=False)
def _pivot_hi(v, L):
    n = len(v); out = np.zeros(n, np.bool_)
    for p in range(L, n - L):
        w = v[p - L:p + L + 1]
        out[p] = v[p] >= w.max() and v[p] > v[p - L:p].max()
    return out


@njit(cache=False)
def tl_up_breaks(h, l, c, L):
    """upper side of tl_lines: → arrays (t_break, p, v, s)."""
    n = len(c); atr = _atr_rma(h, l, c, L); ph = _pivot_hi(h, L)
    tb = np.empty(n, np.int64); pp = np.empty(n, np.int64); vv = np.empty(n); ss = np.empty(n); k = 0
    act = False; ap = 0; av = 0.0; as_ = 0.0; at0 = 0
    for t in range(n):
        p = t - L
        if p >= L and ph[p] and atr[t] == atr[t]:
            act = True; ap = p; av = h[p]; as_ = atr[t] / L; at0 = t
            continue
        if not act or t <= at0:
            continue
        if c[t] > av - as_ * (t - ap):
            tb[k] = t; pp[k] = ap; vv[k] = av; ss[k] = as_; k += 1; act = False
    return tb[:k], pp[:k], vv[:k], ss[:k]


def main():
    from book2 import Book21
    bk = Book21(first=FIRST, last=LAST); B = bk.B; n = bk.n
    vol = B.volume.to_numpy(float); av20 = B.avg_vol_20d.to_numpy(float); atr = B.atr_14.to_numpy(float)
    o, h, l, c, rsi, tk, D = bk.o, bk.h, bk.l, bk.c, bk.rsi, bk.tk, bk.D
    X = pd.read_parquet(f"{RO}/fake_break_v1/data/exits_real.parquet", columns=["row", "up", "marked", "floor", "ceil", "tol", "blen", "hpct", "tk", "d"])
    X = X[X.up & X.marked].sort_values("row").reset_index(drop=True)
    assert (bk.D[X.row.to_numpy()] == X.d.to_numpy()).all() and (bk.tk[X.row.to_numpy()] == X.tk.to_numpy()).all(), "row mismatch"
    log("box up exits (marked)", len(X), X.d.min(), X.d.max())
    ends = bk.ends_of; rows = []
    for b, ce, fl, bl, hp in zip(X.row.to_numpy(), X.ceil.to_numpy(), X.floor.to_numpy(), X.blen.to_numpy(), X.hpct.to_numpy()):
        e = ends[b]; st, r = "NONE", -1
        for j in range(b + 1, min(b + WIN, e - 1) + 1):
            if c[j] < ce - 0.5 * atr[j]:
                st = "FAIL"; r = j; break
            if j >= b + 2 and l[j] <= ce + 0.25 * atr[j] and c[j] > ce:
                st = "RETEST"; r = j; break
        e3 = e4 = -1
        if st == "RETEST":
            for k in range(r + 1, min(r + 5, e - 1) + 1):
                if c[k] < ce - 0.5 * atr[k]: break
                if c[k] > h[r]: e3 = k; break
            for k in range(r + 1, min(r + 20, e - 1) + 1):
                if c[k] < ce - 0.5 * atr[k]: break
                if c[k] > h[b]: e4 = k; break
        fl_, fp = -1, np.nan
        for j in range(b + 2, min(b + WIN, e - 1) + 1):
            lim = ce + 0.25 * atr[j - 1]
            if l[j] <= lim:
                fl_, fp = j, min(o[j], lim); break
        rec = {"row_b": b, "row_r": r if st == "RETEST" else -1, "row_fail": r if st == "FAIL" else -1, "row_e3": e3, "row_e4": e4,
               "row_lim": fl_, "lim_px": fp, "status": st, "ticker": tk[b], "sym": B.sym.iat[b], "d_b": D[b],
               "d_r": D[r] if st == "RETEST" else None, "ceil": float(ce), "floor": float(fl),
               "box_h": float(hp), "box_len": int(bl),
               "brk_vol": vol[b] / av20[b - 1] if av20[b - 1] > 0 else np.nan,
               "brk_clv": (c[b] - l[b]) / (h[b] - l[b]) if h[b] > l[b] else np.nan,
               "brk_dist": (c[b] - ce) / atr[b], "brk_gap": (o[b] - c[b - 1]) / atr[b], "brk_rsi": rsi[b],
               "pre_dd": c[b] / h[max(b - 249, 0):b + 1].max() - 1}
        if st == "RETEST":
            mx = h[b:r + 1].max()
            rec.update({"pb_bars": r - b, "run_up": (mx - c[b]) / atr[b], "pb_depth": (mx - l[r]) / atr[r],
                        "pb_vol": vol[b + 1:r].mean() / vol[b] if vol[b] > 0 else np.nan,
                        "r_clv": (c[r] - l[r]) / (h[r] - l[r]) if h[r] > l[r] else np.nan,
                        "r_vol": vol[r] / av20[r - 1] if av20[r - 1] > 0 else np.nan,
                        "r_wick": (min(o[r], c[r]) - l[r]) / (h[r] - l[r]) if h[r] > l[r] else np.nan,
                        "r_rsi": rsi[r], "r_pen": (l[r] - ce) / atr[r]})
        rows.append(rec)
    E = pd.DataFrame(rows)
    assert (bk.tk[E.row_b.to_numpy()] == E.ticker.to_numpy()).all()
    log("events", len(E), E.status.value_counts().to_dict(), "tickers", E.ticker.nunique())
    log("by year", E.d_b.str[:4].value_counts().sort_index().to_dict())
    # lake rows for b, r and the pullback bars (ticker, d) → lake row
    import pyarrow.parquet as pq
    sys.path.insert(0, f"{ROOT}/backend")
    from analytics import paths
    LT = pq.read_table(paths.BARS, columns=["ticker", "d"]).to_pandas()
    ltk = LT.ticker.astype("category"); code = ltk.cat.codes.to_numpy(); cats = ltk.cat.categories
    st_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; en_ = np.r_[st_[1:], len(code)]
    rng = {cats[code[a]]: (int(a), int(b_)) for a, b_ in zip(st_, en_)}; ld = LT.d.to_numpy(); del LT
    def lrow(t, d):
        if t not in rng: return -1
        a, b_ = rng[t]; i = a + int(np.searchsorted(ld[a:b_], d))
        return i if i < b_ and ld[i] == d else -1
    E["lk_b"] = [lrow(t, d) for t, d in zip(E.ticker, E.d_b)]
    R = E[E.status == "RETEST"]
    E["lk_r"] = -1; E.loc[R.index, "lk_r"] = [lrow(t, d) for t, d in zip(R.ticker, R.d_r)]
    log("lake match b", round((E.lk_b >= 0).mean(), 4), "r", round((E.loc[R.index, "lk_r"] >= 0).mean(), 4))
    # pullback lake rows = contiguous lake rows between lk_b and lk_r (same ticker block, verified by count)
    ok_pb = (E.lk_b >= 0) & (E.lk_r >= 0) & (E.lk_r - E.lk_b == E.row_r - E.row_b)
    log("pullback contiguous", round(ok_pb[R.index].mean(), 4))
    # context dense atoms at r
    for nm in ("C:rs", "C:spy", "P:e200", "P:ret60", "P:dd60"):
        arr = np.load(f"{LAKE_A}/dense/{nm}.npy", mmap_mode="r"); x = np.full(len(E), -1, np.int16)
        m = E.lk_r.to_numpy() >= 0; x[m] = np.asarray(arr[E.lk_r.to_numpy()[m]]); E[nm] = x
    # sparse marks: presence at B / P / R for retest events
    meta = json.load(open(f"{LAKE_A}/atoms.json")); names = meta["names"]; fam = meta["family"]; cov = meta["coverage"]
    keep = [i for i, nm in enumerate(names) if nm not in meta["dense"] and cov.get(nm, {}).get("hist") and not str(fam[i]).startswith("〰 FURIE")]
    indptr = np.load(f"{LAKE_A}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64); rows_all = np.load(f"{LAKE_A}/rows.npy", mmap_mode="r")
    RI = E.index[(E.status == "RETEST") & ok_pb].to_numpy()
    lb, lr = E.loc[RI, "lk_b"].to_numpy(), E.loc[RI, "lk_r"].to_numpy()
    U = np.unique(np.concatenate([np.arange(a, b_ + 1) for a, b_ in zip(lb, lr)]))
    posB, posR = np.searchsorted(U, lb), np.searchsorted(U, lr)
    pres = {"B": [], "P": [], "R": []}; kept = []
    for j in keep:
        a = indptr[j]; ar = np.asarray(rows_all[a:a + nrows[j]])
        mU = np.isin(U, ar, assume_unique=False)
        if not mU.any():
            continue
        cs = np.r_[0, np.cumsum(mU)]
        pB, pR = mU[posB], mU[posR]
        pP = (cs[posR] - cs[posB + 1]) > 0                       # bars b+1 … r−1
        kept.append(names[j]); pres["B"].append(pB); pres["P"].append(pP); pres["R"].append(pR)
    np.savez_compressed(f"{H}/data/marks.npz", event_index=RI, names=np.array(kept),
                        B=np.array(pres["B"]), P=np.array(pres["P"]), R=np.array(pres["R"]))
    log("marks kept", len(kept), "of", len(keep), "candidate atoms; retest events with marks", len(RI))
    E.to_parquet(f"{H}/data/events.parquet", index=False)
    json.dump({"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "lake_built": meta["built"], "events": int(len(E)),
               "status": E.status.value_counts().to_dict(), "first": FIRST, "last": LAST}, open(f"{H}/data/meta.json", "w"), indent=1)
    log("done")



if __name__ == "__main__":
    main()
