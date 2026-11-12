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
    # share classes: the app DB writes BRK-B / BF-B, the stitched history (Massive naming) BRK.B / BF.B — continue the dotted
    # chain instead of opening a duplicate one (2026-11-12, BRK-B / BF-B first loaded into the app DB)
    dotted = P.sym.str.replace(r"^([A-Z]{1,5})-([A-Z])$", r"\1.\2", regex=True)
    P["sym"] = np.where(dotted.isin(set(S.sym.unique())) & ~P.sym.isin(set(S.sym.unique())), dotted, P.sym)
    # continue a chain ONLY if it was alive at the stitched end (last row within 10 sessions) and the price does not jump > ±30 %
    # (2026-11-05: reused symbols AZR / NORD / NARA had re-opened chains dead since 2006-17 → their ended-series bars lost
    # eligibility and the cell means moved; CASK ×28.6 = a split / new issuer behind an old symbol)
    days = np.sort(S.d.unique()); cutoff = days[max(0, len(days) - 11)]
    tail = S.sort_values("d").groupby("sym").tail(1).set_index("sym")[["ticker", "series", "type", "d", "close"]]
    tail = tail.rename(columns={"d": "tail_d", "close": "tail_close"})
    first_new = P.sort_values("d").groupby("sym").close.first().rename("first_close")
    P = P.join(tail, on="sym").join(first_new, on="sym")
    ratio = P.first_close / P.tail_close
    cont = P.ticker.notna() & (P.tail_d >= cutoff) & ratio.between(0.7, 1 / 0.7)
    broke = P.ticker.notna() & ~cont
    taken = set(S.ticker.unique())
    newt = P.loc[~cont, "sym"].map(lambda x: x if x not in taken else f"{x}~p")
    P.loc[~cont, "ticker"] = newt; P.loc[~cont, "series"] = newt; P.loc[~cont, "type"] = P.loc[~cont, "type"].fillna("CS")
    new = ~cont
    B = pd.concat([S, P[S.columns]], ignore_index=True).sort_values(["ticker", "d"]).reset_index(drop=True)
    tmp = paths.BARS + ".tmp"
    B.to_parquet(tmp, index=False)
    import os; os.replace(tmp, paths.BARS)
    info = {"rows": int(len(B)), "stitched_rows": int(len(S)), "appended_rows": int(len(P)), "appended_new_chain_rows": int(new.sum()),
            "broken_continuations": sorted(P.loc[broke, "sym"].unique().tolist())[:20],
            "first": B.d.min(), "last": B.d.max(), "stitched_last": last, "secs": round(time.time() - t0, 1)}
    log("N0.1", info)
    return info


if __name__ == "__main__":
    build(); sys.exit(0)
