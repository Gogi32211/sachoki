"""N0.1 — lake daily bars: the rename-stitched 2003-26 frame (Book21's frame, unchanged) + every newer app-DB session appended
onto the same chains. Columns = the stitched schema (ticker = chain id, sym = raw symbol of the day, series).

Continuation rule for days after the stitched end: a raw symbol continues the chain whose LAST stitched row carries that sym;
an unseen symbol starts its own chain (ticker = sym, series = sym). atr_14 / rsi_14 / avg_vol_20d come from the app DB, which
computes them with the same formulas — the contract node (N0.6) checks it on the overlap sessions. Read-only on the app DB."""
import sys, time
import duckdb, numpy as np, pandas as pd
from . import paths


def build(log=print):
    t0 = time.time(); paths.ensure()
    S = pd.read_parquet(paths.STITCHED)
    S["d"] = S.d.astype(str).str[:10]
    last = S.d.max()
    con = duckdb.connect(paths.PROD_DB, read_only=True)
    P = con.execute(f"""select ticker sym, cast(date as varchar) d, open, high, low, close, volume, atr_14, rsi_14, avg_vol_20d
                        from (select *, row_number() over (partition by ticker, date order by universe) rn
                              from bars where universe <> 'index' and date > '{last}') where rn = 1""").fetchdf()
    con.close()
    P["d"] = P.d.str[:10]
    tail = S.sort_values("d").groupby("sym").tail(1).set_index("sym")[["ticker", "series", "type"]]
    P = P.join(tail, on="sym")
    new = P.ticker.isna()
    P.loc[new, "ticker"] = P.loc[new, "sym"]; P.loc[new, "series"] = P.loc[new, "sym"]; P.loc[new, "type"] = "CS"
    B = pd.concat([S, P[S.columns]], ignore_index=True).sort_values(["ticker", "d"]).reset_index(drop=True)
    tmp = paths.BARS + ".tmp"
    B.to_parquet(tmp, index=False)
    import os; os.replace(tmp, paths.BARS)
    info = {"rows": int(len(B)), "stitched_rows": int(len(S)), "appended_rows": int(len(P)), "appended_new_chains": int(new.sum()),
            "first": B.d.min(), "last": B.d.max(), "stitched_last": last, "secs": round(time.time() - t0, 1)}
    log("N0.1", info)
    return info


if __name__ == "__main__":
    build(); sys.exit(0)
