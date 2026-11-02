"""COOCCUR_V2 — which signals fire together on ONE bar, after removing the market-day effect. DESCRIPTIVE ONLY:
no forward return is read, no verdict, no k spent (SPEC.md). Successor of the 2026-09-10 map
(backend/signal_cooccurrence_map.py, 2021-26 only, raw lift, pairs only).

New here:
  1. adjusted lift = n_AB / Σ_s n_A,s · n_B,s / N_s over strata s = day × price band × ATR quintile — two marks that
     both crowd onto the same market days (or the same volatility / price cell) no longer look related;
  2. triples (synergy over the best pair) and families (average-linkage clusters on adjusted lift);
  3. stability: the same lift per era (2003-12 / 2013-21 / 2022-26) and per price band.

Data: studio_analytics_hist.duckdb (2003-21) + studio_analytics.duckdb (2022-26, deduped one row per ticker × date,
no ETFs), liquid bars only (close ≥ $8, close × avg_vol_20d ≥ $3 M, ATR known). Both opened READ_ONLY.
usage: backend/.venv/bin/python research_out/cooccur_v2/run.py [pass1|pass2|report|all]"""
import os, re, sys, json, time
import numpy as np, pandas as pd, duckdb
from scipy import sparse

H = os.path.dirname(os.path.abspath(__file__)); DD = f"{H}/data"; os.makedirs(DD, exist_ok=True)
HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
PROD = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
MIN_N = 21                    # user 2026-11-02: co-occurrence > 20 bars (small n carries its interval)
ERAS = (("E1", "2003-01-01", "2012-12-31"), ("E2", "2013-01-01", "2021-12-31"), ("E3", "2022-01-01", "2026-12-31"))
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)

# unions / always-on / exact twins of another column are left out (they only produce nested pairs)
DROP_SIG = {"sig_any_b", "sig_any_f", "sig_any_p", "sig_any_d", "sig_l_any", "sig_be_any", "sig_tz", "sig_t", "sig_z", "sig_not_ext"}
CATS = {"l_sig": "L", "combo_sig": "COMBO", "ult_sig": "ULT", "vol_bucket": "VOLB", "ne_suffix": "SFX", "wick_suffix": "SFX",
        "penetration_suffix": "SFX", "close_suffix": "SFX", "bar_body_wick": "BW", "bar_gap_range": "GR", "bar_line5": "L5",
        "rsi2_state": "R2", "wyc_phase": "WYC"}
MULTI = {"l_sig", "combo_sig", "ult_sig"}          # space-separated token lists
FAM_RX = [(r"^sig_(t\d+g?|z\d+g?|tz\w*)$", "TZ"), (r"^sig_(g\d+|gog_plus)$", "G"), (r"^sig_b\d+$", "B"), (r"^sig_f\d+$", "F"),
          (r"^sig_fly", "FLY"), (r"^sig_p\d+$", "P"), (r"^sig_d\d+$", "D"), (r"^sig_(l\d+|l88|l555|l2l4)$", "L"), (r"^sig_vol_", "VOL"),
          (r"^sig_cisd", "CISD"), (r"^sig_para", "PARA"), (r"^sig_(fbo|eb|best_up|3up|vbo)", "ULT"), (r"^sig_cci", "CCI"),
          (r"^sig_(dd?_(up|dn)_)", "DCOL"), (r"^sig_fri", "FRI"), (r"^sig_wk_", "WK"), (r"^sig_(x\d|x1g)", "X"),
          (r"^sig_(best|strong|abs|clm|ns_|nd_|sc|bc)", "VABS"), (r"^sig_(bias|conso)", "COMBO"), (r"^sig_(rl|rh|pp)$", "RLH")]


def family(m):
    if ":" in m:
        col, v = m.split(":", 1)
        if col == "l_sig" and not re.match(r"^L\d+$", v):           # l_sig also lists BO/BX/BE breaks, CCI, FUCHSIA, BLUE
            return {"CCI": "CCI", "FUC": "RLH", "BLU": "sig_blue"}.get(v[:3], "LBRK" if v[:2] in ("BO", "BX", "BE") else v)
        return CATS[col]
    for rx, f in FAM_RX:
        if re.match(rx, m):
            return f
    return m


def registry():
    con = duckdb.connect(HIST, read_only=True)
    sig = [r[0] for r in con.execute("select column_name from information_schema.columns where table_name='bars' and column_name like 'sig_%' "
                                     "order by ordinal_position").fetchall() if r[0] not in DROP_SIG]
    marks = list(sig)
    for db in (HIST, PROD):
        c = duckdb.connect(db, read_only=True)
        for col in CATS:
            if col in MULTI:
                v = c.execute(f"select distinct unnest(string_split({col}, ' ')) from bars where {col} is not null").fetchall()
            else:
                v = c.execute(f"select distinct {col} from bars where {col} is not null").fetchall()
            marks += [f"{col}:{x[0]}" for x in v if x[0] not in (None, "")]
        c.close()
    marks = list(dict.fromkeys(marks)); con.close()
    return sig, marks


def chunks():
    """(db, year) chunks; prod deduped one row per (ticker, date), no index rows; hist ≤ 2021, prod ≥ 2022."""
    for y in range(2003, 2022):
        yield HIST, y
    for y in range(2022, 2027):
        yield PROD, y


def load(db, y, sig):
    cols = ", ".join([f"coalesce({c},0)<>0 as {c}" for c in sig] + list(CATS))
    src = "bars" if db == HIST else ("(select * from (select *, row_number() over (partition by ticker, date order by universe) rn "
                                    f"from bars where universe <> 'index' and year(date) = {y}) where rn = 1)")
    q = (f"select ticker, cast(date as varchar) d, close, atr_14 / close atrp, {cols} from {src} "
         f"where universe <> 'index' and year(date) = {y} and close >= 8 and close * avg_vol_20d >= 3e6 and atr_14 > 0")
    con = duckdb.connect(db, read_only=True); con.execute("SET memory_limit='5GB'; SET threads=6")
    df = con.execute(q).fetchdf(); con.close()
    return df


def to_sparse(df, sig, idx):
    n = len(df); rows, cols = [], []
    for c in sig:
        r = np.flatnonzero(df[c].to_numpy(bool)); rows.append(r); cols.append(np.full(len(r), idx[c], np.int32))
    for col in CATS:
        s = df[col].fillna("").astype(str)
        if col in MULTI:
            t = s.str.split(" ").explode(); t = t[t != ""]
            r = t.index.to_numpy(); k = (col + ":" + t).map(idx).fillna(-1).astype(np.int64).to_numpy()
        else:
            m = s != ""; r = np.flatnonzero(m.to_numpy()); k = (col + ":" + s[m]).map(idx).fillna(-1).astype(np.int64).to_numpy()
        ok = k >= 0; rows.append(r[ok]); cols.append(k[ok].astype(np.int32))
    r = np.concatenate(rows); c = np.concatenate(cols)
    X = sparse.csr_matrix((np.ones(len(r), np.int32), (r, c)), shape=(n, len(idx)))
    X.data[:] = 1                                       # a token listed twice on one bar counts once
    return X


def pass1():
    sig, marks = registry(); idx = {m: i for i, m in enumerate(marks)}; M = len(marks)
    log("marks", M, "sig", len(sig))
    # ATR quintile edges from a hist sample (fixed across eras so a stratum means the same thing everywhere)
    c = duckdb.connect(HIST, read_only=True)
    qs = c.execute("select quantile_cont(atr_14/close, [0.2,0.4,0.6,0.8]) from (select atr_14, close from bars "
                   "where universe<>'index' and close>=8 and close*avg_vol_20d>=3e6 and atr_14>0) using sample 2000000 rows").fetchone()[0]; c.close()
    XtX = {(e, b): np.zeros((M, M), np.int64) for e, *_ in ERAS for b in range(3)}
    A, SN, SE, SB, SD = [], [], [], [], []
    tot = 0
    for db, y in chunks():
        df = load(db, y, sig)
        if df.empty:
            continue
        era = next(e for e, lo, hi in ERAS if lo[:4] <= str(y) <= hi[:4])
        band = np.where(df.close >= 89, 2, np.where(df.close >= 21, 1, 0)); q = np.searchsorted(qs, df.atrp.to_numpy())
        X = to_sparse(df, sig, idx)
        for b in range(3):
            Xb = X[band == b]; XtX[(era, b)] += (Xb.T @ Xb).toarray()
        key = pd.factorize(df.d + "|" + pd.Series(band).astype(str) + "|" + pd.Series(q).astype(str))[0]
        S = sparse.csr_matrix((np.ones(len(key), np.int32), (np.arange(len(key)), key)))
        A.append((S.T @ X).toarray().astype(np.int32)); SN.append(np.asarray(S.sum(0)).ravel())
        u = pd.DataFrame({"k": key, "d": df.d, "b": band}).drop_duplicates("k").sort_values("k")
        SE += [era] * len(u); SB += list(u.b); SD += list(u.d)
        sparse.save_npz(f"{DD}/X_{y}.npz", X); np.savez(f"{DD}/meta_{y}.npz", band=band, key=key, era=era)
        tot += len(df); log(y, era, f"bars {len(df):,}", f"nnz/bar {X.nnz/len(df):.1f}", f"strata {len(u):,}", f"total {tot:,}")
        del df, X
    A = np.vstack(A); SN = np.concatenate(SN)
    np.savez(f"{DD}/pass1.npz", A=A, SN=SN, SE=np.array(SE), SB=np.array(SB), SD=np.array(SD), qs=np.array(qs),
             **{f"XtX_{e}_{b}": v for (e, b), v in XtX.items()})
    json.dump({"marks": marks, "family": [family(m) for m in marks], "bars": int(tot)}, open(f"{DD}/marks.json", "w"))
    log("pass1 done", f"bars {tot:,}", "strata", len(SN))


def expected(A, SN, mask):
    Am = A[mask].astype(np.float64); w = 1.0 / SN[mask]
    return (Am * w[:, None]).T @ Am


def pairs():
    P = np.load(f"{DD}/pass1.npz"); J = json.load(open(f"{DD}/marks.json")); marks, fam = J["marks"], J["family"]
    A, SN, SE, SB = P["A"], P["SN"], P["SE"], P["SB"]; M = len(marks)
    N = float(SN.sum())
    XtX = {k[4:]: P[k] for k in P.files if k.startswith("XtX_")}
    C = sum(XtX.values()).astype(np.float64); n = np.diag(C)
    E = expected(A, SN, np.ones(len(SN), bool))
    iu = np.triu_indices(M, 1); nab = C[iu]; keep = nab >= MIN_N
    i, j = iu[0][keep], iu[1][keep]
    T = pd.DataFrame({"a": np.array(marks)[i], "b": np.array(marks)[j], "fa": np.array(fam)[i], "fb": np.array(fam)[j],
                      "n_a": n[i], "n_b": n[j], "n_ab": C[i, j], "e_adj": E[i, j]})
    T["base_a"] = T.n_a / N; T["base_b"] = T.n_b / N
    T["lift_raw"] = T.n_ab * N / (T.n_a * T.n_b); T["lift_adj"] = T.n_ab / T.e_adj
    T["log_ci"] = 1.96 / np.sqrt(T.n_ab)                                   # Poisson interval on log(lift)
    T["lo"] = T.lift_adj * np.exp(-T.log_ci); T["hi"] = T.lift_adj * np.exp(T.log_ci)
    T["z"] = (T.n_ab - T.e_adj) / np.sqrt(T.e_adj)
    T["jaccard"] = T.n_ab / (T.n_a + T.n_b - T.n_ab); T["p_b_given_a"] = T.n_ab / T.n_a; T["p_a_given_b"] = T.n_ab / T.n_b
    T["kind"] = np.where(T.fa == T.fb, "within", np.where((T.jaccard >= 0.8) | (T[["p_b_given_a", "p_a_given_b"]].max(1) > 0.98), "nested/dup", "cross"))
    T["small_n"] = T.n_ab < 500
    # per era / per band adjusted lift
    for e, *_ in ERAS:
        Ce = sum(v for k, v in XtX.items() if k.startswith(e)).astype(np.float64); Ee = expected(A, SN, SE == e)
        T[f"n_{e}"] = Ce[i, j]; T[f"lift_{e}"] = np.where(Ee[i, j] > 0, Ce[i, j] / np.maximum(Ee[i, j], 1e-12), np.nan)
    for b in range(3):
        Cb = sum(v for k, v in XtX.items() if k.endswith(f"_{b}")).astype(np.float64); Eb = expected(A, SN, SB == b)
        T[f"n_b{b}"] = Cb[i, j]; T[f"lift_b{b}"] = np.where(Eb[i, j] > 0, Cb[i, j] / np.maximum(Eb[i, j], 1e-12), np.nan)

    def side(cols, ncols):
        v = T[cols].to_numpy(float); nn = T[ncols].to_numpy(float)
        thin = (nn < MIN_N).any(1) | np.isnan(v).any(1)
        return np.where(thin, "thin", np.where((v >= 1.5).all(1), "up", np.where((v <= 1 / 1.5).all(1), "down", "mixed")))
    ec, en = [f"lift_{e}" for e, *_ in ERAS], [f"n_{e}" for e, *_ in ERAS]
    bc, bn = [f"lift_b{b}" for b in range(3)], [f"n_b{b}" for b in range(3)]
    T["era_side"] = side(ec, en)
    T["band_side"] = side(bc, bn)
    # "rare together": pairs that co-occur far less than expected (absence needs enough expected count to mean something)
    lo_i, lo_j = iu[0][~keep], iu[1][~keep]; elo = E[lo_i, lo_j]; m = elo >= 50
    R = pd.DataFrame({"a": np.array(marks)[lo_i[m]], "b": np.array(marks)[lo_j[m]], "fa": np.array(fam)[lo_i[m]], "fb": np.array(fam)[lo_j[m]],
                      "n_ab": C[lo_i[m], lo_j[m]], "e_adj": elo[m]})
    R["lift_adj"] = R.n_ab / R.e_adj
    base = pd.DataFrame({"mark": marks, "family": fam, "n": n, "base_rate": n / N})
    for e, *_ in ERAS:
        base[f"rate_{e}"] = sum(np.diag(v) for k, v in XtX.items() if k.startswith(e)) / SN[SE == e].sum()
    T.to_parquet(f"{H}/pairs.parquet", index=False); R.to_parquet(f"{H}/exclusive_low_n.parquet", index=False)
    base.to_csv(f"{H}/base_rates.csv", index=False)
    log("pairs", len(T), "kinds", T.kind.value_counts().to_dict(), "exclusive(low n, E>=50)", len(R))
    return T


def pass2(T, k_pairs=400):
    """triples: for the strongest stable cross-family pairs, which third mark rides along beyond what either alone predicts."""
    J = json.load(open(f"{DD}/marks.json")); marks = J["marks"]; idx = {m: i for i, m in enumerate(marks)}; M = len(marks)
    P = np.load(f"{DD}/pass1.npz"); A, SN = P["A"].astype(np.float64), P["SN"].astype(np.float64)
    cand = T[(T.kind == "cross") & (T.lift_adj >= 1.5) & (T.n_ab >= 200)].copy()
    cand["score"] = cand.n_ab ** 0.5 * np.log(cand.lift_adj); cand = cand.nlargest(k_pairs, "score")
    pi = cand.a.map(idx).to_numpy(); pj = cand.b.map(idx).to_numpy(); K = len(cand)
    O = np.zeros((K, M)); Oe = {e: np.zeros((K, M)) for e, *_ in ERAS}
    for y in list(range(2003, 2022)) + list(range(2022, 2027)):
        f = f"{DD}/X_{y}.npz"
        if not os.path.exists(f):
            continue
        X = sparse.load_npz(f).tocsc(); era = str(np.load(f"{DD}/meta_{y}.npz")["era"])
        Pm = X[:, pi].multiply(X[:, pj]).tocsr()
        o = (Pm.T @ X.tocsr()).toarray(); O += o; Oe[era] += o
    log("triples counted", K)
    W = A[:, pi] * A[:, pj] / SN[:, None] ** 2; E3 = W.T @ A                        # within-stratum independence of all three
    C = sum(P[k] for k in P.files if k.startswith("XtX_")).astype(np.float64); n = np.diag(C)
    rows = []
    for k in range(K):
        a, b = pi[k], pj[k]; nab = C[a, b]
        for c in np.flatnonzero(O[k] >= MIN_N):
            if c in (a, b):
                continue
            p_c_ab = O[k, c] / nab; p_c_a = C[a, c] / n[a]; p_c_b = C[b, c] / n[b]
            rows.append((marks[a], marks[b], marks[c], O[k, c], nab, O[k, c] / E3[k, c], p_c_ab, max(p_c_a, p_c_b),
                         p_c_ab / max(p_c_a, p_c_b, 1e-12), *[Oe[e][k, c] for e, *_ in ERAS]))
    R = pd.DataFrame(rows, columns=["a", "b", "c", "n_abc", "n_ab", "lift_adj3", "p_c_given_ab", "p_c_best_single", "synergy",
                                    *[f"n_{e}" for e, *_ in ERAS]])
    fam = dict(zip(marks, J["family"])); R["fc"] = R.c.map(fam)
    R = R[(R.fc != R.a.map(fam)) & (R.fc != R.b.map(fam))]
    R.to_parquet(f"{H}/triples.parquet", index=False); log("triples rows", len(R))
    return R


def families(T, thr=2.0):
    """average-linkage clusters on adjusted lift (cross-family + nested excluded from the affinity)."""
    from scipy.cluster.hierarchy import linkage, fcluster
    from scipy.spatial.distance import squareform
    U = T[(T.kind == "cross") & (T.n_ab >= 100)]
    ms = sorted(set(U.a) | set(U.b)); ix = {m: i for i, m in enumerate(ms)}; n = len(ms)
    Aff = np.zeros((n, n)); shrink = U.n_ab / (U.n_ab + 100)
    v = np.clip(np.log2(U.lift_adj.to_numpy()), 0, None) * shrink.to_numpy()
    Aff[U.a.map(ix), U.b.map(ix)] = v; Aff[U.b.map(ix), U.a.map(ix)] = v
    D = 1 / (1 + Aff); np.fill_diagonal(D, 0)
    Z = linkage(squareform(D, checks=False), "average"); lab = fcluster(Z, 1 / (1 + np.log2(thr)), "distance")
    F = pd.DataFrame({"mark": ms, "cluster": lab}); sz = F.cluster.value_counts(); F = F[F.cluster.map(sz) >= 2]
    F.to_csv(f"{H}/families.csv", index=False); log("families", F.cluster.nunique(), "marks in them", len(F))
    return F


if __name__ == "__main__":
    step = sys.argv[1] if len(sys.argv) > 1 else "all"
    if step in ("pass1", "all"):
        pass1()
    if step in ("pass2", "report", "all"):
        T = pairs(); families(T); pass2(T)
    log("done")
