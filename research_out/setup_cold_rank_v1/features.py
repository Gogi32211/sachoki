"""SETUP_COLD_RANK_V1 — features (NO outcomes). User 2026-12-10 ("ki, daiwye"), plan in the chat.
Two (code, Book21 row) pair tables:
  hist  research_out/contra_setup_v1/data/fires_book21.parquet — 76 Edge setups 2004-01-02 … 2021-09-30 (series ids, match 1.0)
  prod  data/brain_edge_fires.parquet — 54 Edge codes 2021-09-20 … 2026-12-03 (raw symbols → rows_of('sym')); 'codes' split on spaces
Monthly cold/warm states need outcomes and are built in test.py.
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/setup_cold_rank_v1/features.py"""
import os, sys, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import logging; logging.disable(logging.WARNING)
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def main():
    from book2 import Book21
    bk = Book21(first="2004-01-02", last="2026-10-28")
    os.makedirs(f"{H}/data", exist_ok=True)
    # hist
    F = pd.read_parquet(f"{RO}/contra_setup_v1/data/fires_book21.parquet", columns=["setup", "row", "d"])
    Hh = pd.DataFrame({"code": F.setup.to_numpy(), "row": F.row.to_numpy(np.int64), "d": F.d.to_numpy()})
    assert not Hh.duplicated(["code", "row"]).any()
    Hh.to_parquet(f"{H}/data/pairs_hist.parquet", index=False)
    log("hist pairs", len(Hh), "| codes", Hh.code.nunique(), "| ticker-days", Hh.row.nunique(), "| codes per ticker-day mean",
        round(len(Hh) / Hh.row.nunique(), 3))
    # prod
    P = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); P["d"] = P.d.astype(str)
    assert not P.duplicated(["ticker", "d"]).any()
    P["row"] = bk.rows_of("sym", P.ticker.to_numpy(), P.d.to_numpy())
    yr = P.d.str[:4]
    log("prod rows", len(P), P.d.min(), "…", P.d.max(), "| Book21 match", round(float((P.row >= 0).mean()), 4))
    log("prod match by year", (P.row >= 0).groupby(yr).mean().round(4).to_dict(), "(frame ends 2026-10-28)")
    P = P[P.row >= 0]
    X = P.assign(code=P.codes.astype(str).str.split()).explode("code")[["code", "row", "d"]]
    X = X[X.code.notna() & (X.code != "")].drop_duplicates(["code", "row"]).reset_index(drop=True)
    X["row"] = X.row.astype(np.int64)
    assert (bk.D[X.row.to_numpy()] == X.d.to_numpy()).all()
    X.to_parquet(f"{H}/data/pairs_prod.parquet", index=False)
    ok = bk.ok[X.row.to_numpy()]
    log("prod pairs", len(X), "| codes", X.code.nunique(), "| ticker-days", X.row.nunique(), "| ok share", round(float(ok.mean()), 4),
        "| last ok date", X.d[ok].max())
    log("prod pairs per code (ok)", X[ok].code.value_counts().to_dict())
    log("done")


if __name__ == "__main__":
    main()
