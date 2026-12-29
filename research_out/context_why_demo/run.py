"""CONTEXT_WHY_DEMO — descriptive demo (no seal) of the 'why does a signal work here and not there' engine on ↑↓↑ WICK (WICK_SEQ3_V1 udu).
For every Superchart mark c present on the event bar (keyed COOCCUR_V3 matrix, research_out/rs_rows_v1/data):
  Δ_S(c)   = mean A2(S ∧ c) − mean A2(S ∧ ¬c)          lift of c INSIDE the signal
  Δ_all(c) = mean A2(c) − mean A2(¬c) over all bars        c's own edge
  I(c)     = Δ_S(c) − Δ_all(c)                          what c adds SPECIFICALLY to S (concurrence ≠ confirmation)
  SE       = sd(A2|S)·sqrt(1/n1 + 1/n0) (approx, not day-clustered) ; shrunk I = I · τ² / (τ² + SE²), τ² = max(var(I) − mean(SE²), 0)
Learned on MINE 2021-23, checked on VERIFY 2024-26."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
from scipy import sparse
import logging; logging.disable(logging.WARNING)
from book2 import Book21
bk = Book21(first="2004-01-02", last="2026-10-28"); EL = bk.ok & np.isfinite(bk.A2)
MK = json.load(open(f"{RO}/rs_rows_v1/data/marks.json")); MARKS, FAM = np.array(MK["marks"]), np.array(MK["family"])
Q = pd.read_parquet(f"{RO}/wick_seq3_v1/data/seq.parquet", columns=["ticker", "d", "udu"]); Q = Q[Q.udu & (Q.d.astype(str) >= "2021-07-01")]
rq = bk.rows_of("ticker", Q.ticker.to_numpy(), Q.d.astype(str).to_numpy()); UDU = set(rq[rq >= 0].tolist())
WIN = {"MINE": ("2021-07-02", "2023-12-31"), "VERIFY": ("2024-01-02", "2026-10-28")}
acc = {w: {k: np.zeros(len(MARKS)) for k in ("s1", "n1", "sa1", "na1")} | {"S_sum": 0.0, "S_n": 0, "S_sq": 0.0, "A_sum": 0.0, "A_n": 0} for w in WIN}
for y in range(2021, 2027):
    X = sparse.load_npz(f"{RO}/rs_rows_v1/data/X_{y}.npz").tocsr(); K = pd.read_parquet(f"{RO}/rs_rows_v1/data/keys_{y}.parquet")
    r = bk.rows_of("sym", K.ticker.to_numpy(), K.d.to_numpy()); ok = r >= 0; ok[ok] = EL[r[ok]]
    for w, (lo, hi) in WIN.items():
        m = ok.copy(); m[m] = bk.in_window(r[m], lo, hi)
        ix = np.flatnonzero(m)
        if not len(ix):
            continue
        a = bk.A2[r[ix]]; s = np.fromiter((v in UDU for v in r[ix]), bool, len(ix))
        Xa = X[ix]; A = acc[w]
        A["sa1"] += np.asarray(Xa.T @ a).ravel(); A["na1"] += np.asarray(Xa.sum(0)).ravel()
        A["A_sum"] += a.sum(); A["A_n"] += len(a)
        Xs = Xa[s]; as_ = a[s]
        A["s1"] += np.asarray(Xs.T @ as_).ravel(); A["n1"] += np.asarray(Xs.sum(0)).ravel()
        A["S_sum"] += as_.sum(); A["S_n"] += len(as_); A["S_sq"] += (as_ ** 2).sum()
    print(y, "done", flush=True)
OUT = {}
for w, A in acc.items():
    n1, n0 = A["n1"], A["S_n"] - A["n1"]
    m1 = A["s1"] / np.maximum(n1, 1); m0 = (A["S_sum"] - A["s1"]) / np.maximum(n0, 1); dS = m1 - m0
    a1 = A["sa1"] / np.maximum(A["na1"], 1); a0 = (A["A_sum"] - A["sa1"]) / np.maximum(A["A_n"] - A["na1"], 1); dA = a1 - a0
    sd = np.sqrt(A["S_sq"] / A["S_n"] - (A["S_sum"] / A["S_n"]) ** 2)
    se = sd * np.sqrt(1 / np.maximum(n1, 1) + 1 / np.maximum(n0, 1))
    I = dS - dA; ok = (n1 >= 200) & (n0 >= 200)
    tau2 = max(float(np.var(I[ok]) - np.mean(se[ok] ** 2)), 0.0)
    Ish = I * tau2 / (tau2 + se ** 2)
    OUT[w] = pd.DataFrame({"mark": MARKS, "family": FAM, "n1": n1, "dS": dS, "dAll": dA, "I": I, "I_shrunk": Ish, "se": se, "ok": ok})
    print(w, "S events", A["S_n"], "S mean A2", round(A["S_sum"] / A["S_n"], 3), "tau", round(tau2 ** 0.5, 3), flush=True)
M, V = OUT["MINE"].set_index("mark"), OUT["VERIFY"].set_index("mark")
J = M[M.ok].join(V[["n1", "dS", "I", "I_shrunk"]], rsuffix="_V").dropna()
top = J.sort_values("I_shrunk")
show = pd.concat([top.tail(12), top.head(12)])[["family", "n1", "dS", "dAll", "I_shrunk", "n1_V", "I_V"]].round(2)
print(show.to_string())
for k in (20, 50, 100):
    t = pd.concat([top.tail(k), top.head(k)]); print(f"top/bottom {k}: VERIFY same sign {float((np.sign(t.I_shrunk) == np.sign(t.I_V)).mean()):.2f}")
print("all marks: corr(I_shrunk MINE, I VERIFY) =", round(float(J[["I_shrunk", "I_V"]].corr().iloc[0, 1]), 3), " n marks", len(J))
J.to_csv(f"{H}/udu_contexts.csv")
