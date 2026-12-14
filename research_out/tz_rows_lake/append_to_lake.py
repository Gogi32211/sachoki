"""Append the TZ rows (tzrows_*.parquet table parts) to the lake's N0.3 mark store WITHOUT a full rebuild: new marks are appended to
the frozen registry order and every X_<era>_<year>.npz gets the new columns (exactly what analytics/n03_marks._year would add for
these parts: one 1 per (ticker, d, mark)). A full N0.3 rebuild of the 23 year files takes hours; this takes minutes. The nightly
N0.3 rebuilds the current prod year from the same parts, so both paths give the same columns.
Refuses to run when a mark is already registered, unless --replace: then the TZ block (which must be the TAIL of the registry — the
marks of rows 'TZ …' and nothing after them) is cut off every year file and rebuilt from the current parts; tokens that are new are
appended after it. registry.json is backed up first.
usage (repo root): backend/.venv/bin/python research_out/tz_rows_lake/append_to_lake.py [--dry] [--replace]"""
import os, sys, json, glob, shutil, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, duckdb
from scipy import sparse
from analytics import paths
DRY = "--dry" in sys.argv; REPLACE = "--replace" in sys.argv
P = {"hist": f"{ROOT}/research_out/cooccur_v3/data_extra/table_parts_hist/tzrows_*.parquet", "prod": f"{ROOT}/research_out/cooccur_v3/data_extra/table_parts/tzrows_*.parquet"}
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
reg_path = os.path.join(paths.MARKS_DIR, "registry.json"); reg = json.load(open(reg_path))
con = duckdb.connect()
toks = set()
for era, g in P.items():
    toks |= {f"T|{r}|{t}" for r, t in con.execute(f"select distinct \"row\", token from '{g}'").fetchall()}
known = set(reg["marks"])
if REPLACE:
    isz = [m.startswith("T|TZ ") for m in reg["marks"]]; M0 = isz.index(True)
    assert all(isz[M0:]), "the TZ marks are not the tail of the registry any more — a full N0.3 rebuild is needed instead"
    old_tz = reg["marks"][M0:]; new = old_tz + sorted(m for m in toks if m not in known)                      # registered order kept, new tokens appended
    reg["marks"] = reg["marks"][:M0]; reg["family"] = reg["family"][:M0]
    for v_ in reg["counts"].values(): v_["per_mark"] = list(v_["per_mark"])[:M0]
    log("REPLACE: TZ block of", len(old_tz), "marks cut at column", M0, "| tokens not seen before", len(new) - len(old_tz))
else:
    new = sorted(toks)
    dup = [m for m in new if m in known]
    assert not dup, f"already registered: {dup[:5]} … ({len(dup)})"
M_old = len(reg["marks"]); n_new = len(new); col = {m: j for j, m in enumerate(new)}
log("registry marks", M_old, "+ new", n_new, "| year files", len(reg["counts"]))
if not DRY:
    shutil.copy2(reg_path, reg_path + (".pre_tzrows_replace" if REPLACE else ".pre_tzrows_2026-12-14"))
tot = np.zeros(n_new, np.int64)
for key in sorted(reg["counts"]):
    era, y = key.split("_"); y = int(y)
    fx = os.path.join(paths.MARKS_DIR, f"X_{era}_{y}.npz"); fk = os.path.join(paths.MARKS_DIR, f"keys_{era}_{y}.parquet")
    if not (os.path.exists(fx) and os.path.exists(fk)):
        log("skip (no file)", key); continue
    K = pd.read_parquet(fk); X = sparse.load_npz(fx).tocsr(); n = X.shape[0]; assert n == len(K), key
    if REPLACE and X.shape[1] > M_old: X = X[:, :M_old].tocsr()
    krow = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([K.ticker, K.d]))
    E = con.execute(f"select ticker, date, \"row\", token from '{P[era]}' where date between '{y}-01-01' and '{y}-12-31'").fetchdf()
    i = krow.reindex(pd.MultiIndex.from_arrays([E.ticker, E.date.str[:10]])).to_numpy(); ok = np.isfinite(i)
    j = ("T|" + E["row"] + "|" + E.token.astype(str)).map(col).to_numpy()
    B = sparse.csr_matrix((np.ones(int(ok.sum()), X.dtype), (i[ok].astype(np.int64), j[ok].astype(np.int64))), shape=(n, n_new)); B.data[:] = 1
    pad = M_old - X.shape[1]; assert pad >= 0, (key, X.shape, M_old)
    Xn = sparse.hstack([X] + ([sparse.csr_matrix((n, pad), dtype=X.dtype)] if pad else []) + [B], format="csr")
    assert Xn.shape == (n, M_old + n_new)
    cnt = np.asarray(B.sum(0)).ravel().astype(np.int64); tot += cnt
    pm = list(reg["counts"][key]["per_mark"]); pm += [0] * (M_old - len(pm)); pm += cnt.tolist(); reg["counts"][key]["per_mark"] = pm
    if not DRY:
        sparse.save_npz(fx + ".tmp.npz", Xn); os.replace(fx + ".tmp.npz", fx)
    log(key, f"rows {n:,}", f"part rows {len(E):,}", f"matched {100 * ok.mean():.1f} %", f"new marks firing {int((cnt > 0).sum())}", f"fires {int(cnt.sum()):,}")
reg["marks"] += new; reg["family"] += [m.split("|")[1] for m in new]
cov = {}
for jx, m in enumerate(reg["marks"]):
    yrs = sorted(k for k, v in reg["counts"].items() if jx < len(v["per_mark"]) and v["per_mark"][jx] > 0)
    cov[m] = {"first": yrs[0] if yrs else None, "last": yrs[-1] if yrs else None, "n_years": len(yrs), "hist": any(k.startswith("hist") for k in yrs)}
reg["coverage"] = cov
if not DRY:
    json.dump(reg, open(reg_path + ".tmp", "w")); os.replace(reg_path + ".tmp", reg_path)
log("DRY — nothing written" if DRY else "written", "| marks now", len(reg["marks"]), "| new marks with 20-year history", sum(1 for m in new if cov[m]["hist"]),
    "| fires by row", pd.Series(tot, index=[m.split("|")[1] for m in new]).groupby(level=0).sum().to_dict())
