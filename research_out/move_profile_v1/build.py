"""MOVE_PROFILE_V1 — DESCRIPTIVE map (no verdict, no k): for every Superchart mark of COOCCUR_V3 (1,332 marks, liquid prod bars
2021-07..2026-10), what happens first within 60 bars of the next open: +15 % (UP), −15 % (DOWN) or neither (FLAT)?
Each rate is reported minus the same date × price band × ATR-quintile cell of the Book21 universe (pp), per era
A 2021-07..2023-12 / B 2024-01..2026-07 (purged), with A2 (Book exit) beside it.
Why: VOL7_SPIKE_VETO_V1 — a one-sided +15 % target read 'calm' as 'bearish'. Two sides + flat separate DIRECTION from MOVEMENT.
Matrix: rebuilt with cooccur_v3/run.py's own registry / loaders (same marks, same order), keeping (ticker, date) per row.
Labels (fixed here, before the numbers): n >= 300 in both eras; dir = UP − DOWN, move = UP + DOWN (= −FLAT);
  ↑ DIRECTION dir >= +2 in A and B · ↓ DIRECTION dir <= −2 in A and B · ⚡ MOVER move >= +3 in A and B · 😴 CALM move <= −3 in A and B;
  a mark can carry one direction and one movement label; else '·'.
usage: backend/.venv/bin/python research_out/move_profile_v1/build.py"""
import glob
import importlib.util as ilu
import json
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from numba import njit  # noqa: E402
from scipy import sparse  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
spec = ilu.spec_from_file_location("cooccur_v3_run", f"{RO}/cooccur_v3/run.py"); C3 = ilu.module_from_spec(spec); spec.loader.exec_module(C3)
V2 = C3.V2
ERA = {"A": ("2021-07-01", "2023-12-31"), "B": ("2024-01-01", "2026-07-31")}
MIN_N = 300


@njit(cache=False)
def first15(o, h, l, idx, ends_of):
    out = np.zeros(len(idx), np.int8)            # 1 up first, -1 down first, 0 neither
    for k in range(len(idx)):
        i = idx[k]; end = min(i + 61, ends_of[i])
        if i + 1 >= end:
            continue
        e = o[i + 1]; dn = 0.85 * e; up = 1.15 * e
        for q in range(i + 1, end):
            if (q > i + 1 and o[q] <= dn) or l[q] <= dn:
                out[k] = -1; break
            if (q > i + 1 and o[q] >= up) or h[q] >= up:
                out[k] = 1; break
    return out


# ── outcome on the Book21 frame ──
bk = Book21(first="2021-07-01", last="2026-10-28")
U = bk.ok & np.isfinite(bk.A2) & (bk.atrp <= 0.10)
el = np.flatnonzero(U)
f = first15(bk.o, bk.h, bk.l, el.astype(np.int64), bk.ends_of)
cell = pd.MultiIndex.from_arrays([bk.D[el], bk.band[el], bk.aq(el)])
Y = {}
for lab, v in (("UP", f == 1), ("DOWN", f == -1), ("FLAT", f == 0)):
    cm = pd.Series(v.astype(float)).groupby(cell).transform("mean").to_numpy()
    a = np.full(bk.n, np.nan); a[el] = (v - cm) * 100; Y[lab] = a
    Y[lab + "_raw"] = np.full(bk.n, np.nan); Y[lab + "_raw"][el] = v
EW = {}
for e, (lo, hi) in ERA.items():
    EW[e] = np.zeros(bk.n, bool); EW[e][el] = bk.in_window(el, lo, hi)
base = {e: {lab: round(float(np.nanmean(Y[lab + "_raw"][EW[e]])), 4) for lab in ("UP", "DOWN", "FLAT")} for e in ERA}
log("outcome", len(el), "base rates", base)

# ── marks matrix (cooccur_v3 registry and loaders) ──
sig, marks, fam = C3.registry(); idx = {m: i for i, m in enumerate(marks)}; M = len(marks)
idx2 = {m: i for m, i in idx.items() if not m.startswith(("v4:", "T|")) and m.split(":")[0] not in C3.EXTRA}
dc = C3._con()
S = {k: np.zeros((2, M)) for k in ("n", "UP", "DOWN", "FLAT", "A2", "A2pos")}
SD = {k: np.zeros((2, M)) for k in ("UP", "DOWN", "FLAT")}           # sums of squares for a rough SE
days = [dict(), dict()]
for y in range(2021, 2027):
    df = V2.load(V2.PROD, y, sig); df = df[(df.d >= C3.FIRST) & (df.d <= C3.LAST)].reset_index(drop=True)
    X2 = V2.to_sparse(df, sig, idx2); X2 = sparse.csr_matrix((X2.data, X2.indices, X2.indptr), shape=(len(df), M))
    key = pd.Series(np.arange(len(df)), index=pd.MultiIndex.from_arrays([df.ticker, df.d]))
    parts = [X2]
    V = dc.execute(f"select ticker, date, v4_keys from '{C3.DATA}/v4_signals.parquet' where date >= '{y}-01-01' and date <= '{y}-12-31'").fetchdf()
    V["i"] = key.reindex(pd.MultiIndex.from_arrays([V.ticker, V.date])).to_numpy(); V = V.dropna(subset=["i"])
    t = V.set_index("i").v4_keys.str.split(" ").explode(); t = t[t.fillna("") != ""]
    k = ("v4:" + t).map(idx).dropna()
    parts.append(sparse.csr_matrix((np.ones(len(k), np.int32), (k.index.to_numpy().astype(np.int64), k.to_numpy().astype(np.int64))), shape=(len(df), M)))
    for name, (path, sql) in C3.EXTRA.items():
        E = dc.execute(f"select ticker, cast(date as varchar) date, token from ({sql.format(p=path)}) where cast(date as varchar) between '{y}-01-01' and '{y}-12-31'").fetchdf()
        E["i"] = key.reindex(pd.MultiIndex.from_arrays([E.ticker, E.date.str[:10]])).to_numpy(); E = E.dropna(subset=["i"])
        kk = (name + ":" + E.token.astype(str)).map(idx); m = kk.notna()
        parts.append(sparse.csr_matrix((np.ones(int(m.sum()), np.int32), (E.i[m].to_numpy().astype(np.int64), kk[m].to_numpy().astype(np.int64))), shape=(len(df), M)))
    if glob.glob(C3.TABLE):
        E = dc.execute(f"select ticker, date, \"row\", token from '{C3.TABLE}' where date between '{y}-01-01' and '{y}-12-31'").fetchdf()
        E["i"] = key.reindex(pd.MultiIndex.from_arrays([E.ticker, E.date.str[:10]])).to_numpy(); E = E.dropna(subset=["i"])
        kk = ("T|" + E["row"] + "|" + E.token.astype(str)).map(idx); m = kk.notna()
        parts.append(sparse.csr_matrix((np.ones(int(m.sum()), np.int32), (E.i[m].to_numpy().astype(np.int64), kk[m].to_numpy().astype(np.int64))), shape=(len(df), M)))
    X = sum(parts).tocsr(); X.data[:] = 1
    r = bk.rows_of("sym", df.ticker.to_numpy(), df.d.to_numpy())
    for ei, e in enumerate(ERA):
        ok = (r >= 0); ok[ok] = EW[e][r[ok]]
        rows = np.flatnonzero(ok); rr = r[rows]; Xe = X[rows].T.tocsr()
        S["n"][ei] += np.asarray(Xe.sum(1)).ravel()
        for lab in ("UP", "DOWN", "FLAT"):
            v = Y[lab][rr]; S[lab][ei] += Xe @ v; SD[lab][ei] += Xe @ (v * v)
        a2 = bk.A2[rr]; S["A2"][ei] += Xe @ a2; S["A2pos"][ei] += Xe @ (a2 > 0).astype(float)
    log(y, f"bars {len(df):,}", f"nnz/bar {X.nnz / max(len(df), 1):.1f}")

# ── table ──
rows = []
for j in range(M):
    rec = {"mark": marks[j], "family": fam[j]}
    for ei, e in enumerate(ERA):
        n = S["n"][ei, j]; rec[f"n_{e}"] = int(n)
        for lab in ("UP", "DOWN", "FLAT"):
            mu = S[lab][ei, j] / n if n else np.nan
            rec[f"{lab}_{e}"] = mu
            rec[f"{lab}_se_{e}"] = np.sqrt(max(SD[lab][ei, j] / n - mu * mu, 0) / n) if n > 1 else np.nan
        rec[f"A2_{e}"] = S["A2"][ei, j] / n if n else np.nan
        rec[f"dir_{e}"] = rec[f"UP_{e}"] - rec[f"DOWN_{e}"]; rec[f"move_{e}"] = rec[f"UP_{e}"] + rec[f"DOWN_{e}"]
    rows.append(rec)
T = pd.DataFrame(rows)
ok = (T.n_A >= MIN_N) & (T.n_B >= MIN_N)
T["direction"] = np.where(ok & (T.dir_A >= 2) & (T.dir_B >= 2), "↑", np.where(ok & (T.dir_A <= -2) & (T.dir_B <= -2), "↓", "·"))
T["movement"] = np.where(ok & (T.move_A >= 3) & (T.move_B >= 3), "⚡", np.where(ok & (T.move_A <= -3) & (T.move_B <= -3), "😴", "·"))
T["eligible"] = ok
for c in T.columns:
    if T[c].dtype.kind == "f":
        T[c] = T[c].round(2)
T.to_parquet(f"{H}/data/profile.parquet", index=False)
T.to_csv(f"{H}/profile.csv", index=False)
json.dump({"base_rates": base, "marks": M, "eligible": int(ok.sum()),
           "labels": {f"{d}{m}": int(((T.direction == d) & (T.movement == m) & ok).sum()) for d in ("↑", "↓", "·") for m in ("⚡", "😴", "·")}},
          open(f"{H}/SUMMARY.json", "w"), ensure_ascii=False, indent=1)
log("done", "eligible", int(ok.sum()), "of", M)
