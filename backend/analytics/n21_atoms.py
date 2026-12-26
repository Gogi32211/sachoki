"""N2.1 + N2.2 — the atom store the combination engine evaluates (docs/analytics_brain_architecture.html, L2).

Two kinds of atoms, both addressed by LAKE ROW (row i of bars_1d.parquet == row i of outcomes.parquet, sorted (ticker, d)):
  sparse  — Superchart marks (N0.3, 2,098) and Edge fires (hist setups 2004-21 'EDGE:<setup>', prod codes 2021→ 'EDGEP:<code>'):
            one sorted int32 array of lake rows per atom, all concatenated in atoms/rows.npy + atoms/indptr.npy (memory-mapped)
  dense   — one int8 column per feature in atoms/dense/<name>.npy (memory-mapped), value = bin / state:
            P:ret5 · P:ret20 · P:ret60 · P:dd60 · P:pos20 · P:volr · P:atrchg · P:e20 · P:e50 · P:e200 · P:rsi   → quintile 0-4
                (cut points frozen on liquid rows 2004-2012 → atoms/dense/cuts.json; −1 = not computable, e.g. warm-up)
            C:band (0 <$21 · 1 $21-89 · 2 ≥$89) · C:atrq (0-4, the N1.1 frozen cuts) · C:rs (1 RS vs sector ETF intact, 0 not)
            C:spy (0 SPY↑ vol low · 1 SPY↑ vol high · 2 SPY↓ vol low · 3 SPY↓ vol high)
Base arrays: atoms/tid.npy (int32 chain id per row), atoms/day.npy (int16 day index), atoms/days.json.
Feature formulas (all from bars ≤ t; t−k on the same chain):
  ret_k = c_t / c_{t−k} − 1 · dd60 = c_t / max(h_{t−59..t}) − 1 · pos20 = (c − min l_20) / (max h_20 − min l_20)
  volr = v_t / mean(v_{t−20..t−1}) · atrchg = atr_t / atr_{t−20} · e_N = (c − EMA_N) / atr (EMA adjust=False, NaN first 2N bars) · rsi = rsi_14
  rs = close / sector ETF close > EWM(200, min 120) of the ratio (edge_replay definition, SPY when sector unknown / XLRE / XLC)"""
import os, sys, json, glob, gzip, time
import numpy as np, pandas as pd, duckdb
from scipy import sparse
from . import paths, marks as M

A = os.path.join(paths.LAKE, "atoms"); DN = os.path.join(A, "dense")
QUINT = ("ret5", "ret20", "ret60", "dd60", "pos20", "volr", "atrchg", "e20", "e50", "e200", "rsi")


def _base(log):
    B = pd.read_parquet(paths.BARS, columns=["ticker", "sym", "series", "d", "open", "high", "low", "close", "volume", "atr_14", "rsi_14", "avg_vol_20d"])
    O = pd.read_parquet(paths.OUTCOMES, columns=["ticker", "d", "band", "atr_q"])
    assert len(B) == len(O) and (B.ticker.to_numpy() == O.ticker.to_numpy()).all() and (B.d.to_numpy() == O.d.to_numpy()).all(), \
        "bars_1d and outcomes rows are not aligned — rebuild N1.1"
    tid, _ = pd.factorize(B.ticker); days = np.sort(B.d.unique()); day = np.searchsorted(days, B.d.to_numpy()).astype(np.int16)
    np.save(os.path.join(A, "tid.npy"), tid.astype(np.int32)); np.save(os.path.join(A, "day.npy"), day)
    json.dump(days.tolist(), open(os.path.join(A, "days.json"), "w"))
    log("N2.2 base", len(B), "rows", len(days), "days")
    return B, O, tid, day, days


def _dense(B, O, tid, day, days, log):
    t0 = time.time(); g = B.groupby(tid, sort=False)
    c, h, l, v, atr = (B[k].to_numpy(float) for k in ("close", "high", "low", "volume", "atr_14"))
    def lag(x, k):
        y = np.full(len(x), np.nan); y[k:] = x[:-k]; same = np.r_[np.zeros(k, bool), tid[k:] == tid[:-k]]; y[~same] = np.nan; return y
    liq = (c >= 8) & (c * B.avg_vol_20d.to_numpy(float) >= 3e6)
    dstr = B.d.to_numpy(); calib = liq & (dstr >= "2004-01-01") & (dstr <= "2012-12-31"); del dstr
    cuts = {}
    def emit(nm, x):                                                    # bin + save + free at once (16 GB machine)
        ok = np.isfinite(x)
        q = np.nanquantile(x[calib & ok], [0.2, 0.4, 0.6, 0.8]); cuts[nm] = q.tolist()
        b = np.full(len(x), -1, np.int8); b[ok] = np.searchsorted(q, x[ok]).astype(np.int8)
        np.save(os.path.join(DN, f"P:{nm}.npy"), b)
    for k, nm in ((5, "ret5"), (20, "ret20"), (60, "ret60")):
        emit(nm, c / lag(c, k) - 1)
    emit("dd60", c / g.high.transform(lambda s: s.rolling(60, min_periods=60).max()).to_numpy() - 1)
    hi20 = g.high.transform(lambda s: s.rolling(20, min_periods=20).max()).to_numpy(); lo20 = g.low.transform(lambda s: s.rolling(20, min_periods=20).min()).to_numpy()
    emit("pos20", np.where(hi20 > lo20, (c - lo20) / (hi20 - lo20), np.nan)); del hi20, lo20
    mv = g.volume.transform(lambda s: s.shift(1).rolling(20, min_periods=20).mean()).to_numpy()
    emit("volr", np.where(mv > 0, v / mv, np.nan)); del mv
    emit("atrchg", atr / lag(atr, 20))
    cnt = g.cumcount().to_numpy()
    for N in (20, 50, 200):
        e = g.close.transform(lambda s: s.ewm(span=N, adjust=False).mean()).to_numpy(); e[cnt < 2 * N] = np.nan
        emit(f"e{N}", np.where(atr > 0, (c - e) / atr, np.nan)); del e
    emit("rsi", B.rsi_14.to_numpy(float))
    json.dump(cuts, open(os.path.join(DN, "cuts.json"), "w"), indent=1)
    np.save(os.path.join(DN, "C:band.npy"), O.band.to_numpy().astype(np.int8))
    np.save(os.path.join(DN, "C:atrq.npy"), O.atr_q.to_numpy().astype(np.int8))
    log("N2.2 path features", len(QUINT), f"[{time.time()-t0:.0f}s]")
    # RS vs sector ETF
    ETF = ["SPY", "XLK", "XLV", "XLF", "XLI", "XLB", "XLY", "XLP", "XLE", "XLU"]; px = {e: {} for e in ETF}
    for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
        dd = os.path.basename(p)[:10]
        for r in json.load(gzip.open(p)):
            if r["T"] in px:
                px[r["T"]][dd] = r["c"]
    PX = pd.DataFrame(px).sort_index()
    S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB",
           "Consumer Discretionary": "XLY", "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU"}
    smap = json.load(open(os.path.join(paths.ROOT, "data", "sector_map.json")))
    etf_of = B.sym.str.split("~").str[0].map(lambda s: S2E.get(smap.get(s, ""), "SPY")).to_numpy()
    bench = np.full(len(B), np.nan)
    for e in ETF:
        m = etf_of == e
        bench[m] = B.d[m].map(PX[e]).to_numpy(float)
    ratio = c / bench
    ema = pd.Series(ratio).groupby(tid).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=120).mean()).to_numpy()
    rs = np.full(len(B), -1, np.int8); ok = np.isfinite(ratio) & np.isfinite(ema); rs[ok] = (ratio[ok] > ema[ok]).astype(np.int8)
    np.save(os.path.join(DN, "C:rs.npy"), rs)
    # SPY trend × realised vol (hist 1h ≤ 2021 + app DB index bars)
    S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
    S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
    con = duckdb.connect(paths.PROD_DB, read_only=True)
    S2 = con.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); con.close()
    S = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").reset_index(drop=True)
    up = S.close > S.close.ewm(span=200, adjust=False).mean(); rv = np.log(S.close).diff().rolling(20).std() * np.sqrt(252)
    hiv = rv > rv.rolling(252, min_periods=120).median()
    state = pd.Series(np.where(up, np.where(hiv, 1, 0), np.where(hiv, 3, 2)).astype(np.int8), index=S.d)
    spy = state.reindex(pd.Index(days)).fillna(-1).astype(np.int8).to_numpy()[day]
    np.save(os.path.join(DN, "C:spy.npy"), spy)
    log("N2.2 context atoms rs / spy / band / atrq", f"[{time.time()-t0:.0f}s]")


def _sparse(B, tid, log):
    t0 = time.time(); reg = M.registry(); names = list(reg["marks"]); kinds = ["mark"] * len(names)
    fam = list(reg["family"])
    # edge fires: hist setups (sym, d) and prod codes (sym, d)
    lake = pd.Series(np.arange(len(B)), index=pd.MultiIndex.from_arrays([B.sym, B.d])); lake = lake[~lake.index.duplicated()]
    # + fires on bars below the old ADJUSTED $5 floor of edge_replay._pull (later splitters' early years), same producer code
    #   (research_out/edge_fires_traded, 2026-12-17, user ✅) — the sealed edge_hist fires files are not modified
    extra = [pd.read_parquet(f, columns=["setup", "ticker", "d"])
             for f in sorted(glob.glob(os.path.join(paths.RESEARCH, "edge_fires_traded", "fires_added_v*.parquet")))]
    H = pd.concat([pd.read_parquet(os.path.join(paths.RESEARCH, "edge_hist_v1", "fires.parquet")),
                   pd.read_parquet(os.path.join(paths.RESEARCH, "edge_hist_v2", "fires.parquet"))] + extra).drop_duplicates()
    H["d"] = H.d.astype(str).str[:10]
    P = pd.read_parquet(os.path.join(paths.ROOT, "data", "brain_edge_fires.parquet")); P["d"] = P.d.astype(str).str[:10]
    fe = os.path.join(paths.ROOT, "data", "fill", "edge_fires_fill.parquet")          # 2021-10 … 2025-12, the symbols the app DB lacks (2026-12-26)
    if os.path.exists(fe):
        P = pd.concat([P[["ticker", "d", "codes"]], pd.read_parquet(fe)], ignore_index=True).drop_duplicates(["ticker", "d"])
    P = P.assign(code=P.codes.str.split(" ")).explode("code"); P = P[P.code.fillna("") != ""]
    edge = {}
    for nm, g in H.groupby("setup"):
        edge[f"EDGE:{nm}"] = lake.reindex(pd.MultiIndex.from_arrays([g.ticker, g.d])).dropna().to_numpy(np.int64)
    for nm, g in P.groupby("code"):
        edge[f"EDGEP:{nm}"] = lake.reindex(pd.MultiIndex.from_arrays([g.ticker, g.d])).dropna().to_numpy(np.int64)
    # warm-up floor (2026-11-07, user "gaaswore"): marks never fire on the first WARM bars of a chain. Default "no state" labels
    # (PHYS:S0, wyc_phase:NEUTRAL, l_sig:FUCHSIA_RL, GOG2, …) sat 80-90 % on a new listing's first bars = IPO lottery (+3 pp, median −3).
    # Edge fires keep their own producer warm-up (edge_replay) and are not touched.
    WARM = 20
    first = np.r_[0, np.flatnonzero(tid[1:] != tid[:-1]) + 1]
    mature = (np.arange(len(tid)) - np.repeat(first, np.diff(np.r_[first, len(tid)]))) >= WARM
    # pass 1: sizes
    files = sorted(glob.glob(os.path.join(paths.MARKS_DIR, "X_*.npz")))
    size = np.zeros(len(names) + len(edge), np.int64)
    for f in files:
        era, y = os.path.basename(f)[2:-4].split("_")
        X, rows, _ = M.load(int(y), era); ok = rows >= 0
        ok[ok] = mature[rows[ok]]
        size[:X.shape[1]] += np.asarray(X[ok].sum(0)).ravel().astype(np.int64)
    for j, (k, v) in enumerate(edge.items()):
        size[len(names) + j] = len(v)
    indptr = np.r_[0, np.cumsum(size)].astype(np.int64)
    out = np.lib.format.open_memmap(os.path.join(A, "rows.npy"), mode="w+", dtype=np.int32, shape=(int(indptr[-1]),))
    fill = indptr[:-1].copy()
    for f in files:
        era, y = os.path.basename(f)[2:-4].split("_")
        X, rows, _ = M.load(int(y), era); ok = rows >= 0
        ok[ok] = mature[rows[ok]]; ok = np.flatnonzero(ok)
        C = X[ok].tocsc(); r = rows[ok]
        for j in range(C.shape[1]):
            a, b = C.indptr[j], C.indptr[j + 1]
            if b > a:
                seg = r[C.indices[a:b]]; out[fill[j]:fill[j] + len(seg)] = seg; fill[j] += len(seg)
        log("N2.2 marks →", era, y, f"[{time.time()-t0:.0f}s]")
    for j, (k, v) in enumerate(edge.items()):
        jj = len(names) + j; out[fill[jj]:fill[jj] + len(v)] = v; fill[jj] += len(v)
    assert (fill == indptr[1:]).all()
    for j in range(len(size)):                                                  # each atom's rows sorted + unique
        a, b = indptr[j], indptr[j + 1]
        if b - a > 1:
            seg = np.unique(out[a:b]); out[a:a + len(seg)] = seg
            if len(seg) < b - a:
                out[a + len(seg):b] = seg[-1]                                   # pad (dedup) — length kept, see `nrows`
            size[j] = len(seg)
    out.flush(); del out
    np.save(os.path.join(A, "indptr.npy"), indptr)
    names += list(edge.keys()); kinds += ["edge"] * len(edge); fam += ["EDGE" if k.startswith("EDGE:") else "EDGEP" for k in edge]
    meta = {"names": names, "kind": kinds, "family": fam, "nrows": size.tolist(),
            "coverage": {n: reg.get("coverage", {}).get(n) for n in reg["marks"]}, "two_era": reg.get("two_era", []),
            "dense": [f"P:{q}" for q in QUINT] + ["C:band", "C:atrq", "C:rs", "C:spy"], "built": time.strftime("%FT%T")}
    json.dump(meta, open(os.path.join(A, "atoms.json"), "w"), ensure_ascii=False)
    log("N2.2 sparse atoms", len(names), "nnz", f"{int(indptr[-1]):,}", f"[{time.time()-t0:.0f}s]")


def build(log=print):
    t0 = time.time(); os.makedirs(DN, exist_ok=True)
    B, O, tid, day, days = _base(log)
    _dense(B, O, tid, day, days, log)
    _sparse(B, tid, log)
    log("N2.2 done", f"[{time.time()-t0:.0f}s]")


if __name__ == "__main__":
    build(); sys.exit(0)
