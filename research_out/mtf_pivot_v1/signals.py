"""MTF_PIVOT_V1 step 3 — which app signals sit on each 1D / 1W swing-path event, in two windows known by the confirmation close:
  @P = the pivot bar and the 2 bars before it (1D: rows piv−2 … piv; 1W: the pivot week and the 2 weeks before it, in daily rows)
  @C = after the pivot up to the confirmation bar (1D: piv+1 … conf; 1W: the days after the pivot week up to the conf week's end)
Signals (each a sorted list of Book21 rows; joined by raw symbol + date):
  TZ arrows ↑ / ↓ 1D (data/hist/tz_arrows_hist 2004-20 + data/tz_arrows 2021+; any code and per code), ★ (1D ↑ with row A ≥ 20,
  row_score_hist 2003-17 + row_score 2018+), W / M arrows (backend/tz_arrows_tf.compute since 2004 — stamped on the period's last day,
  so a W / M arrow counts when that period ended inside the window), 4H / 1H arrows (data/hist/tz_arrows_intra_hist 2004-25 +
  data/tz_arrows_intra 2025-06+), lake atoms U/DN:* · P/D:* · GOG:* (hist coverage), Edge codes (data/hist/edge_codes_hist 2004-21 +
  data/brain_edge_fires 2022+; any and per code), V4 score / count on the confirmation day (data/hist/v4_signals_hist + data/v4_signals).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/mtf_pivot_v1/signals.py"""
import os
import sys
import time

import numpy as np
import pandas as pd

H_ = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H_); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{ROOT}/backend")
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
DATA = f"{ROOT}/data"


class Rows:
    """(raw symbol, ISO date) → Book21 row."""
    def __init__(self, sym, d):
        self.cat = pd.Index(pd.unique(sym))
        code = self.cat.get_indexer(sym).astype(np.int64)
        di = pd.Series(d).str.replace("-", "").astype(np.int64).to_numpy()
        key = code * 100_000_000 + di
        self.o = np.argsort(key, kind="stable"); self.k = key[self.o]
        log("row index", len(key), "keys, duplicates", int((np.diff(self.k) == 0).sum()))

    def of(self, sym, d):
        code = self.cat.get_indexer(np.asarray(sym, dtype=object)).astype(np.int64)
        di = pd.Series(np.asarray(d, dtype=object)).astype(str).str[:10].str.replace("-", "").astype(np.int64).to_numpy()
        key = code * 100_000_000 + di
        p = np.searchsorted(self.k, key); p = np.minimum(p, len(self.k) - 1)
        ok = (code >= 0) & (self.k[p] == key)
        return np.where(ok, self.o[p], -1)


def present(rows, a, b):
    """any of the sorted rows inside [a, b] (vectorised over events)."""
    return np.searchsorted(rows, b, side="right") > np.searchsorted(rows, a, side="left")


def main():
    ref = pd.read_parquet(f"{H_}/data/daily_ref.parquet", columns=["sym", "d"])
    RX = Rows(ref.sym.to_numpy(), ref.d.to_numpy()); N = len(ref); del ref
    SIG = {}

    def add(name, rows):
        r = np.unique(np.asarray(rows, np.int64)); r = r[r >= 0]
        if len(r) >= 300:
            SIG[name] = r

    def match_rate(tag, r):
        log(f"  {tag}: {len(r):,} rows, matched {np.mean(r >= 0) * 100:.1f} %")
    # ── 1D arrows + ★
    A = pd.concat([pd.read_parquet(f"{DATA}/hist/tz_arrows_hist.parquet", columns=["ticker", "date", "code", "arrow"]),
                   pd.read_parquet(f"{DATA}/tz_arrows.parquet", columns=["ticker", "date", "code", "arrow"])], ignore_index=True)
    A = A[A.arrow != ""].drop_duplicates(["ticker", "date", "code"])
    A["r"] = RX.of(A.ticker.to_numpy(), A.date.to_numpy()); match_rate("1D arrows", A.r.to_numpy())
    for a_, s_ in (("up", "↑"), ("dn", "↓")):
        x = A[A.arrow == a_]; add(f"A1D{s_}", x.r)
        for cd, g in x.groupby("code"):
            add(f"A1D:{cd}{s_}", g.r)
    RS = pd.concat([pd.read_parquet(f"{DATA}/hist/row_score_hist.parquet", columns=["sym", "d", "A"]),
                    pd.read_parquet(f"{DATA}/row_score.parquet", columns=["sym", "d", "A"])], ignore_index=True).drop_duplicates(["sym", "d"])
    RS["r"] = RX.of(RS.sym.to_numpy(), RS.d.to_numpy()); match_rate("row score", RS.r.to_numpy())
    hiA = np.unique(RS.r.to_numpy()[(RS.A.to_numpy() >= 20) & (RS.r.to_numpy() >= 0)])
    up_r = np.unique(A.r.to_numpy()[(A.arrow.to_numpy() == "up") & (A.r.to_numpy() >= 0)])
    add("★1D(↑·A≥20)", np.intersect1d(up_r, hiA)); del A, RS
    # ── 4H / 1H arrows
    I = pd.concat([pd.read_parquet(f"{DATA}/hist/tz_arrows_intra_hist.parquet", columns=["ticker", "date", "tf", "code", "arrow"]),
                   pd.read_parquet(f"{DATA}/tz_arrows_intra.parquet", columns=["ticker", "date", "tf", "code", "arrow"])], ignore_index=True)
    I = I[I.arrow != ""]
    log("  4H/1H arrows by year", I.date.str[:4].value_counts().sort_index().to_dict())
    I["r"] = RX.of(I.ticker.to_numpy(), I.date.to_numpy()); match_rate("4H/1H arrows", I.r.to_numpy())
    for tf, T in (("4h", "4H"), ("1h", "1H")):
        for a_, s_ in (("up", "↑"), ("dn", "↓")):
            x = I[(I.tf == tf) & (I.arrow == a_)]; add(f"A{T}{s_}", x.r)
            for cd, g in x.groupby("code"):
                add(f"A{T}:{cd}{s_}", g.r)
    del I
    # ── Edge codes
    Ed = pd.concat([pd.read_parquet(f"{DATA}/hist/edge_codes_hist.parquet"), pd.read_parquet(f"{DATA}/brain_edge_fires.parquet")], ignore_index=True)
    Ed["r"] = RX.of(Ed.ticker.to_numpy(), Ed.d.to_numpy()); match_rate("edge codes", Ed.r.to_numpy())
    add("EDGE(any)", Ed.r)
    ex = Ed.assign(code=Ed.codes.str.split()).explode("code")
    for cd, g in ex.groupby("code"):
        add(f"EDGE:{cd}", g.r)
    del Ed, ex
    # ── lake atoms + W / M arrows (analytics Store)
    from analytics import paths
    from analytics.engine import Store
    import tz_arrows_tf as TFA
    st = Store.get()
    B = pd.read_parquet(paths.BARS, columns=["sym"]); tick = B.sym.astype(str).str.split("~").str[0].to_numpy(); del B
    dstr = np.asarray([str(x)[:10] for x in st.days]); lday = dstr[np.asarray(st.day).astype(np.int64)]
    L2B = RX.of(tick, lday); match_rate("lake rows", L2B)
    for nm in sorted(st.idx):
        if nm.startswith(("U/DN:", "P/D:", "GOG:")):
            add(nm, L2B[np.asarray(st.atom_rows(nm), np.int64)])
    WM = TFA.compute(st, paths, since="2004-01-01"); WM = WM[WM.arrow != ""]
    WM["r"] = L2B[WM.row.to_numpy(np.int64)]; match_rate("W/M arrows", WM.r.to_numpy())
    for tf, T in (("1w", "W"), ("1m", "M")):
        for a_, s_ in (("up", "↑"), ("dn", "↓")):
            add(f"A{T}{s_}", WM.r[(WM.tf == tf) & (WM.arrow == a_)])
    del WM, L2B, st
    log("signals", len(SIG), {k: len(v) for k, v in list(SIG.items())[:8]})
    # ── V4 (value on the confirmation row)
    V = pd.concat([pd.read_parquet(f"{DATA}/hist/v4_signals_hist.parquet", columns=["ticker", "date", "v4_n", "v4_score_build"]),
                   pd.read_parquet(f"{DATA}/v4_signals.parquet", columns=["ticker", "date", "v4_n", "v4_score_build"])], ignore_index=True)
    V = V.drop_duplicates(["ticker", "date"], keep="last")
    V["r"] = RX.of(V.ticker.to_numpy(), V.date.to_numpy()); match_rate("V4", V.r.to_numpy())
    V = V[V.r >= 0]
    v4s = np.full(N, np.nan, np.float32); v4n = np.full(N, np.nan, np.float32)
    v4s[V.r.to_numpy()] = V.v4_score_build.to_numpy(np.float32); v4n[V.r.to_numpy()] = V.v4_n.to_numpy(np.float32); del V
    # ── per event
    for tf in ("1d", "1w"):
        E = pd.read_parquet(f"{H_}/data/ev_{tf}_real.parquet")
        if tf == "1d":
            piv = E.piv.to_numpy(np.int64); conf = E.conf.to_numpy(np.int64)
        else:
            piv = E.piv_dend.to_numpy(np.int64); conf = E.conf_dend.to_numpy(np.int64)
        lead = 2 if tf == "1d" else 14
        out = {"v4_score": v4s[conf], "v4_n": v4n[conf]}
        for nm, r in SIG.items():
            pl = lead
            if tf == "1d" and nm.startswith("AW"):
                pl = 4
            if tf == "1d" and nm.startswith("AM"):
                pl = 20
            out[f"{nm}@P"] = present(r, piv - pl, piv)
            out[f"{nm}@C"] = present(r, piv + 1, conf)
        S = pd.DataFrame(out)
        S.to_parquet(f"{H_}/data/sig_{tf}.parquet", index=False)
        fr = S.drop(columns=["v4_score", "v4_n"]).mean().sort_values(ascending=False)
        log(tf, "events", len(S), "| most frequent", fr.head(10).round(3).to_dict())
    log("done")


if __name__ == "__main__":
    main()
