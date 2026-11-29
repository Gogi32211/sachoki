"""N0.3 — the keyed Superchart mark store: every row/token the Superchart shows, one sparse column per mark, one row per
(ticker, d) of the liquid universe (close ≥ 8, close·avg_vol20 ≥ $3M, atr > 0), rows ALWAYS in (ticker, d) order with an explicit
key file (the old COOCCUR_V3 matrices had no stable row order).

Sources (the COOCCUR_V3 registry and code path, research_out/cooccur_v3/run.py — same mark definitions):
  prod  2021-07-02 → today : engine marks (app DB bars) + V4 catalogue keys + extra rows + Superchart table rows
  hist  2004-01-01 → 2021-07-01 : engine marks + the extra rows that live in the hist DB bars (U/DN, GOG, CTX)
Output: lake/marks/X_<era>_<year>.npz + keys_<era>_<year>.parquet (ticker, d) + registry.json (mark, family, coverage per year).
Nightly: only the current year is rebuilt (~10 min). Read-only on both DBs."""
import os, sys, json, glob, time, importlib.util as _u
import numpy as np, pandas as pd, duckdb
from scipy import sparse
from . import paths

_V3D = os.path.join(paths.RESEARCH, "cooccur_v3")
HIST_END = "2021-07-01"
# 20-year Superchart build (2026-11-27): V4 catalogue keys and the Superchart TABLE rows now exist for 2003-21 too —
# data/hist/v4_signals_hist.parquet (v4_history_build.py --hist) and cooccur_v3/data_extra/table_parts_hist (build_table_marks.py
# --hist). Used for the hist era when present; marks keep their names, so a mark now carries both eras.
HIST_V4 = os.path.join(os.path.dirname(paths.RESEARCH), "data", "hist", "v4_signals_hist.parquet")
HIST_TABLE = os.path.join(_V3D, "data_extra", "table_parts_hist", "*.parquet")


def _v3():
    cwd = os.getcwd(); os.chdir(_V3D); sys.path.insert(0, _V3D)
    s = _u.spec_from_file_location("v3run", os.path.join(_V3D, "run.py")); m = _u.module_from_spec(s); s.loader.exec_module(m)
    os.chdir(cwd)
    return m


def _hist_con():
    c = duckdb.connect(); c.execute(f"ATTACH '{paths.HIST_DB}' AS p (READ_ONLY)"); return c


def _matrix(df, M, parts):
    X = sum(parts).tocsr() if len(parts) > 1 else parts[0].tocsr()
    X.data[:] = 1
    return X


def _year(V3, era, y, sig, idx, idx2, M, log):
    V2 = V3.V2
    db = V2.PROD if era == "prod" else V2.HIST
    df = V2.load(db, y, sig)
    keep = (df.d >= V3.FIRST) if era == "prod" else ((df.d >= "2004-01-01") & (df.d < HIST_END))
    df = df[keep].sort_values(["ticker", "d"]).reset_index(drop=True)
    if df.empty:
        return None
    X2 = V2.to_sparse(df, sig, idx2); X2 = sparse.csr_matrix((X2.data, X2.indices, X2.indptr), shape=(len(df), M))
    key = pd.Series(np.arange(len(df)), index=pd.MultiIndex.from_arrays([df.ticker, df.d]))
    parts = [X2]
    cwd = os.getcwd(); os.chdir(_V3D)
    try:
        dc = V3._con() if era == "prod" else _hist_con()
        v4src = f"{V3.DATA}/v4_signals.parquet" if era == "prod" else HIST_V4
        if era == "prod" or os.path.exists(HIST_V4):
            V = dc.execute(f"select ticker, date, v4_keys from '{v4src}' where date >= '{y}-01-01' and date <= '{y}-12-31'").fetchdf()
            V["i"] = key.reindex(pd.MultiIndex.from_arrays([V.ticker, V.date])).to_numpy(); V = V.dropna(subset=["i"])
            t = V.set_index("i").v4_keys.str.split(" ").explode(); t = t[t.fillna("") != ""]
            k = ("v4:" + t).map(idx).dropna()
            parts.append(sparse.csr_matrix((np.ones(len(k), np.int32), (k.index.to_numpy().astype(np.int64), k.to_numpy().astype(np.int64))), shape=(len(df), M)))
        if era == "hist":
            dc.execute(f"SET file_search_path='{V3.ROOT}'")
        for name, (path, sql) in V3.EXTRA.items():
            if era == "hist":
                # a row read from a *_prod.parquet file whose 20-year twin exists (⛰ vbz_hist, 🔄W turnw_hist — build_vbz_turnw.py)
                # and TURN·58 / ⟲ROW / TOP·58 (turn_rowseq_hist.parquet is the 2021-05+ prod history; the 20-year shards are
                # hist_build/run_turn_rowseq.py, same JS — 2021-H2 parity: turn_cand F1 1.00, rows agree 0.89-1.00)
                hs = sql.replace("_prod.parquet", "_hist.parquet").replace("turn_rowseq_hist.parquet", "turn_rowseq_hist20_s*.parquet")
                f = hs.split("from '", 1)[-1].split("'", 1)[0] if hs != sql else ""
                if f and glob.glob(os.path.join(V3.ROOT, f)):
                    sql = hs
                elif "'" in sql.split("from", 1)[-1].split("where")[0] or "p.bars" not in sql:
                    continue                                                     # hist: otherwise only rows that live in the DB bars
            try:
                E = dc.execute(f"select ticker, cast(date as varchar) date, token from ({sql.format(p=path)}) where cast(date as varchar) between '{y}-01-01' and '{y}-12-31'").fetchdf()
            except Exception as e:                                               # a column absent in the hist DB → skip that row
                log("  skip", era, y, name, str(e)[:80]); continue
            E["i"] = key.reindex(pd.MultiIndex.from_arrays([E.ticker, E.date.str[:10]])).to_numpy(); E = E.dropna(subset=["i"])
            kk = (name + ":" + E.token.astype(str)).map(idx); m = kk.notna()
            parts.append(sparse.csr_matrix((np.ones(int(m.sum()), np.int32), (E.i[m].to_numpy().astype(np.int64), kk[m].to_numpy().astype(np.int64))), shape=(len(df), M)))
        tsrc = V3.TABLE if era == "prod" else HIST_TABLE
        if glob.glob(tsrc):
            E = dc.execute(f"select ticker, date, \"row\", token from '{tsrc}' where date between '{y}-01-01' and '{y}-12-31'").fetchdf()
            E["i"] = key.reindex(pd.MultiIndex.from_arrays([E.ticker, E.date.str[:10]])).to_numpy(); E = E.dropna(subset=["i"])
            kk = ("T|" + E["row"] + "|" + E.token.astype(str)).map(idx)
            # a hist TABLE part of a row that lives as an EXTRA row in prod (📶 / 📶W / P/D / CONF, rows_a_hist stage 5-6) →
            # the prod mark name '<row>:<token>', so both eras land in ONE mark
            ex = kk.isna() & E["row"].isin(list(V3.EXTRA))
            if ex.any():
                kk[ex] = (E["row"][ex] + ":" + E.token[ex].astype(str)).map(idx)
            m = kk.notna()
            parts.append(sparse.csr_matrix((np.ones(int(m.sum()), np.int32), (E.i[m].to_numpy().astype(np.int64), kk[m].to_numpy().astype(np.int64))), shape=(len(df), M)))
        dc.close()
    finally:
        os.chdir(cwd)
    X = _matrix(df, M, parts)
    sparse.save_npz(os.path.join(paths.MARKS_DIR, f"X_{era}_{y}.npz"), X)
    df[["ticker", "d"]].to_parquet(os.path.join(paths.MARKS_DIR, f"keys_{era}_{y}.parquet"), index=False)
    return np.asarray(X.sum(0)).ravel().astype(np.int64), len(df)


def build(years=None, eras=("hist", "prod"), log=print):
    """years=None → every year; nightly passes years=[current year], eras=('prod',)."""
    t0 = time.time(); paths.ensure()
    V3 = _v3()
    sig, marks_now, fam_now = V3.registry()
    # COLUMN ORDER IS FROZEN: V3.registry() returns its marks in no stable order (DISTINCT without ORDER BY) — the master list is
    # the stored registry; marks that appear later are APPENDED (older files simply lack those columns: width = len at build time)
    reg_path = os.path.join(paths.MARKS_DIR, "registry.json")
    reg = json.load(open(reg_path)) if (os.path.exists(reg_path) and years is not None) else {"marks": [], "family": [], "counts": {}}
    known = set(reg["marks"]); fam_of = dict(zip(marks_now, fam_now))
    new = sorted(m for m in marks_now if m not in known)
    reg["marks"] += new; reg["family"] += [fam_of[m] for m in new]
    marks, fam = reg["marks"], reg["family"]
    if new and years is not None:
        log("N0.3 new marks appended", len(new), new[:10])
    idx = {m: i for i, m in enumerate(marks)}; M = len(marks)
    idx2 = {m: idx[m] for m in marks_now if not m.startswith(("v4:", "T|")) and m.split(":")[0] not in V3.EXTRA}
    plan = []
    for era in eras:
        ys = range(2004, 2022) if era == "hist" else range(2021, pd.Timestamp.today().year + 1)
        plan += [(era, y) for y in ys if years is None or y in years]
    for era, y in plan:
        r = _year(V3, era, y, sig, idx, idx2, M, log)
        if r is None:
            continue
        cnt, rows = r
        reg["counts"][f"{era}_{y}"] = {"rows": rows, "per_mark": cnt.tolist()}
        log("N0.3", era, y, f"rows {rows:,}", f"marks firing {int((cnt > 0).sum())}", f"[{time.time()-t0:.0f}s]")
    # coverage per mark: which eras / years carry it at all (the analytics never pools a mark across an era it is missing from)
    cov = {}
    for j, m in enumerate(marks):
        yrs = sorted(k for k, v in reg["counts"].items() if j < len(v["per_mark"]) and v["per_mark"][j] > 0)
        cov[m] = {"first": yrs[0] if yrs else None, "last": yrs[-1] if yrs else None, "n_years": len(yrs),
                  "hist": any(k.startswith("hist") for k in yrs)}
    reg["coverage"] = cov
    tmp = reg_path + ".tmp"; json.dump(reg, open(tmp, "w")); os.replace(tmp, reg_path)
    info = {"marks": M, "with_hist_history": sum(1 for v in cov.values() if v["hist"]), "files": len(reg["counts"]), "secs": round(time.time() - t0, 1)}
    log("N0.3", info)
    return info


if __name__ == "__main__":
    build(); sys.exit(0)
