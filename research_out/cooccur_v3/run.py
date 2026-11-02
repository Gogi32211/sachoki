"""COOCCUR_V3 — every Superchart row on one bar matrix, 2021-07..2026-10. DESCRIPTIVE ONLY: no outcome, no verdict, no k.

COOCCUR_V2 measured only the DB engine marks (sig_*, T/Z/L, suffixes …) over 2003-26. The user (2026-11-02): "tableze ra signalebic
chans yvelam minda miigos monawileoba" — every row the Superchart shows. Sources, joined on (ticker, date):
  1. the 277 engine marks of COOCCUR_V2 (same definitions, prod DB, deduped);
  2. data/v4_signals.parquet — the fired V4 catalogue keys per bar, evaluated by the app's own code over Superchart-shaped rows
     (VOL7, ⚛️ physics, PV, ECHO, UDN★, SHAPE, L-VX, OVD, ▽△, EDGE, SEQ/ENS, GOG, W2/Wyckoff, D-family, MTF, turn echo …);
  3. EXTRA stores for rows V4 does not carry (filled in EXTRA below as their historical sources are confirmed).
Same estimand as V2: adjusted lift over strata day × price band × ATR quintile; co-occurrence > 20 bars; stability = the two
halves 2021-07..2023-12 / 2024-01..2026-10 (these rows have no 20-year history) and the three price bands.
usage: backend/.venv/bin/python research_out/cooccur_v3/run.py [pass1|report|all]"""
import os, re, sys, json, time, glob
import numpy as np, pandas as pd, duckdb
from scipy import sparse

H = os.path.dirname(os.path.abspath(__file__)); DD = f"{H}/data"; os.makedirs(DD, exist_ok=True)
import importlib.util as _ilu                                         # V2's run.py by path (both files are named run.py)
_spec = _ilu.spec_from_file_location("cooccur_v2_run", os.path.join(os.path.dirname(H), "cooccur_v2", "run.py"))
V2 = _ilu.module_from_spec(_spec); _spec.loader.exec_module(V2)       # registry, load, to_sparse, family, expected, families, pass2
ROOT = os.path.dirname(os.path.dirname(H)); DATA = f"{ROOT}/data"
FIRST, LAST = "2021-07-02", "2026-10-30"
ERAS = (("A", "2021-07-01", "2023-12-31"), ("B", "2024-01-01", "2026-12-31"))
MIN_N = 21
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)

V4_FAM = [(r"^(x_vol7|vol7)", "VOL7"), (r"^(_ph|x_phys)", "PHYS"), (r"^pv", "PV"), (r"^(shape|x_shape)", "SHAPE"), (r"^ve", "ECHO"),
          (r"^lbal", "UDN★"), (r"^ovdmap", "OVD"), (r"^lvx", "LVX"), (r"^(x_edge|uf_edge|x_edges)", "EDGE"), (r"^(seq|x_seq)", "SEQ/ENS"),
          (r"^gog", "GOG"), (r"^(w2|wt)", "WYC2"), (r"^d_", "DSIG"), (r"^(x_mtf|x_h1|x_h4|x_rev)", "MTF"), (r"^x_turn", "TURN"),
          (r"^x_anat", "ANAT"), (r"^tz", "TZ"), (r"^_l5", "L5"), (r"^(_bw|x_bw)", "BW"), (r"^_gr", "GR"), (r"^(_wl|_l\b)", "L"),
          (r"^_vb", "VOLB"), (r"^(_ne|_wk|_pen|_cl)", "SFX"), (r"^uf_comp", "COMPOSITE"), (r"^(_gt|_lt|_cross|_not)", "EMA"),
          (r"^(_rsi|_ci)", "OSC"), (r"^lead", "LEAD"), (r"^x_l34", "L34G"), (r"^(fly|x_fly)", "FLY"), (r"^x_profile", "PROFILE"),
          (r"^(para)", "PARA"), (r"^x_whisper", "WHISPER")]

# rows V4 does not carry (row inventory 2026-11-02): family -> (unused, SQL returning ticker, date, token). `p` = prod DB (attached
# read-only), relative paths are from the repo root. Numeric rows are cut into fixed bins so they become marks.
_SPLIT = "select ticker, cast({d} as varchar) date, unnest(string_split({c}, ' ')) token from {src} where coalesce({c}, '') <> ''"
EXTRA: dict = {
    "U/DN": (None, "select ticker, cast(date as varchar) date, u_sig token from p.bars where coalesce(u_sig,'')<>'' and universe<>'index' "
                   "union all select ticker, cast(date as varchar), dn_sig from p.bars where coalesce(dn_sig,'')<>'' and universe<>'index'"),
    "P/D": (None, _SPLIT.format(d="date", c="pd_bull", src="'data/pd_seq.parquet'") + " union all " + _SPLIT.format(d="date", c="pd_bear", src="'data/pd_seq.parquet'")),
    "🎨15m": (None, """select sym ticker, d date, unnest(list_filter([
                 case when o >= 4.5 and m >= 3.0 and (case when crel is not null then crel < 0.8 else c < 4.0 end) then 'b🟦' end,
                 case when oq is not null and mq is not null and crel < 0.8 and o >= oq and m >= mq then 'r🩵' end,
                 case when round(m - c, 1) >= 0 and not (abs(round(m - c, 1)) <= 0.8 and abs(round(o - m, 1)) <= 0.8) and crel < 0.8 then 'f🟪' end,
                 case when abs(round(m - c, 1)) <= 0.8 and abs(round(o - m, 1)) <= 0.8 then 'y🟨' end], x -> x is not null)) token
               from 'research_out/v15_turn20_v1/data/v15_norms.parquet' where d >= '2021-07-01' and o is not null and m is not null and c is not null"""),
    "🔄%": (None, """select ticker, cast(date as varchar) date, unnest(list_filter([
                 case when turn_pct >= 50 then 'pct≥50' when turn_pct >= 40 then 'pct40-49' when turn_pct >= 30 then 'pct30-39' end,
                 case when turn_plus >= 50 then 'plus≥50' when turn_plus >= 40 then 'plus40-49' when turn_plus >= 30 then 'plus30-39' end], x -> x is not null)) token
               from 'data/turn_pct.parquet'"""),
    "⚖️": (None, """select ticker, cast(date as varchar) date, case when ev_n >= 5 then 'ev5+' else 'ev' || ev_n end token from 'data/evidence.parquet' where ev_n is not null
               union all select ticker, cast(date as varchar), 'ax:' || unnest(string_split(ev_ax, '')) from 'data/evidence.parquet'
               where coalesce(ev_ax,'') <> ''"""),
    "📶": (None, _SPLIT.format(d="date", c="tc_bull", src="'data/tc_signals.parquet'") + " union all " + _SPLIT.format(d="date", c="tc_bear", src="'data/tc_signals.parquet'")),
    "📶W": (None, _SPLIT.format(d="date", c="tc_bull_w", src="'data/tc_signals.parquet'") + " union all " + _SPLIT.format(d="date", c="tc_bear_w", src="'data/tc_signals.parquet'")),
    "CONF": (None, """select ticker, d date, case when conf >= 10 then 'conf≥10' when conf >= 5 then 'conf5-10' else 'conf2-5' end token
               from 'research_out/conf_hist_v1/data/conf_hist.parquet' where d >= '2021-07-01' and conf >= 2"""),
    "GOG": (None, "select ticker, cast(date as varchar) date, gog_tier token from p.bars where coalesce(gog_tier,'') <> '' and universe<>'index'"),
    "CTX": (None, _SPLIT.format(d="date", c="context_tokens", src="p.bars")),
    "RITA": (None, _SPLIT.format(d="date", c="rita", src="'data/rita_signals.parquet'")),
    "E1": (None, "select ticker, cast(d as varchar) date, case when e1 then 'E1' else 'earn-react' end token from 'data/e1_events.parquet'"),
    # ⚛️ physics straight from the DB columns (V4 carries only part of the row: no M0/M1, H1, gG1/gG2) — family PHYS, so the
    # V4 _ph_* copies fold into these as aliases
    "PHYS": (None, """select ticker, cast(date as varchar) date, unnest(list_filter([
                 case when coalesce(phys_r,'') <> '' then phys_r || '·' || phys_regime end, nullif(phys_m,''), nullif(phys_e,''), nullif(phys_k,''),
                 nullif(phys_c,''), nullif(phys_h,''), nullif(phys_s,''), case when coalesce(phys_gap_true,'') <> '' then 'g' || phys_gap_true end,
                 case when coalesce(phys_ad,'') <> '' then 'AD' || phys_ad end, case when phys_wyc not in ('MARKUP','MKDN') then 'W:' || phys_wyc end], x -> x is not null)) token
               from p.bars where universe <> 'index'"""),
    # TURN·58 / ⟲ROW / TOP·58: history built 2026-11-02 with turn_rowseq_build.py --history (same JS as the Superchart)
    "TURN·58": (None, """select ticker, date, unnest(list_filter([case when turn_cand then 'turn_cand' end,
                 case when turn_n >= 8 then 'turn_n≥8' when turn_n >= 5 then 'turn_n5-7' when turn_n >= 3 then 'turn_n3-4' end], x -> x is not null)) token
               from 'research_out/cooccur_v3/data_extra/turn_rowseq_hist.parquet'"""),
    "⟲ROW": (None, """select ticker, date, k || '=' || v token from (unpivot (select ticker, date, rs_fly, rs_gr, rs_mtf, rs_phys, rs_vol7, rs_pv, rs_break,
                 rs_ovd, rs_delta, cast(rs_pair as tinyint) rs_pair from 'research_out/cooccur_v3/data_extra/turn_rowseq_hist.parquet')
                 on columns(* exclude (ticker, date)) into name k value v) where v > 0"""),
    "TOP·58": (None, """select ticker, date, k token from (unpivot (select * exclude (turn_cand, turn_n, rs_fly, rs_gr, rs_mtf, rs_phys, rs_vol7, rs_pv, rs_break,
                 rs_ovd, rs_delta, rs_pair) from 'research_out/cooccur_v3/data_extra/turn_rowseq_hist.parquet') on columns(* exclude (ticker, date))
                 into name k value v) where v"""),
    # ⛰ and 🔄W were live-only; history built 2026-11-02 by build_vbz_turnw.py with vbz.compute / turn_pct.weekly_turn
    "⛰": (None, """select ticker, date, unnest(list_filter([case vbz_state when 'A' then '▲above' when 'I' then '■inside' else '▼below' end,
                 case when vbz_flip <> '' then '⇅flip' || vbz_flip end], x -> x is not null)) token
               from 'research_out/cooccur_v3/data_extra/vbz_prod.parquet'"""),
    "🔄W": (None, """select ticker, date, unnest(['W' || turnw_rank, 'W+' || turnw_plus_rank]) token
               from 'research_out/cooccur_v3/data_extra/turnw_prod.parquet'"""),
}


TABLE = f"{H}/data_extra/table_parts/*.parquet"
TROW = {"L-VX": "LVX", "▽△": "ANAT"}                                   # table row name -> the family code V4 keys use


def _con():
    c = duckdb.connect(); c.execute(f"ATTACH '{DATA}/studio_analytics.duckdb' AS p (READ_ONLY)"); c.execute(f"SET file_search_path='{ROOT}'")
    return c


def v4_family(k):
    for rx, f in V4_FAM:
        if re.match(rx, k):
            return f
    return "V4:" + k.split("_")[0]


def registry():
    sig, marks2 = V2.registry()
    c = _con()
    v4 = [r[0] for r in c.execute(f"select distinct unnest(string_split(v4_keys,' ')) k from '{DATA}/v4_signals.parquet' order by 1").fetchall() if r[0]]
    extra = []
    for name, (path, sql) in EXTRA.items():
        extra += [f"{name}:{r[0]}" for r in c.execute(f"select distinct token from ({sql.format(p=path)}) where token is not null").fetchall()]
    tab = []
    if glob.glob(TABLE):
        tab = [f"T|{r[0]}|{r[1]}" for r in c.execute(f"select distinct \"row\", token from '{TABLE}' order by 1, 2").fetchall()]
    marks = marks2 + [f"v4:{k}" for k in v4] + extra + tab
    fam = [V2.family(m) for m in marks2] + [v4_family(k) for k in v4] + [m.split(":")[0] for m in extra] + [TROW.get(m.split("|")[1], m.split("|")[1]) for m in tab]
    return sig, marks, fam


def pass1():
    sig, marks, fam = registry(); idx = {m: i for i, m in enumerate(marks)}; M = len(marks)
    idx2 = {m: i for m, i in idx.items() if not m.startswith(("v4:", "T|")) and m.split(":")[0] not in EXTRA}
    log("marks", M, "engine", len(idx2), "v4", sum(m.startswith("v4:") for m in marks), "extra", M - len(idx2) - sum(m.startswith("v4:") for m in marks))
    c = duckdb.connect(V2.HIST, read_only=True)
    qs = c.execute("select quantile_cont(atr_14/close, [0.2,0.4,0.6,0.8]) from (select atr_14, close from bars "
                   "where universe<>'index' and close>=8 and close*avg_vol_20d>=3e6 and atr_14>0) using sample 2000000 rows").fetchone()[0]; c.close()
    XtX = {(e, b): np.zeros((M, M), np.int64) for e, *_ in ERAS for b in range(3)}
    A, SN, SE, SB = [], [], [], []; tot = 0; cov = {"v4_rows_matched": 0}
    dc = _con()
    for y in range(2021, 2027):
        df = V2.load(V2.PROD, y, sig); df = df[(df.d >= FIRST) & (df.d <= LAST)].reset_index(drop=True)
        if df.empty:
            continue
        X2 = V2.to_sparse(df, sig, idx2)                                      # engine marks, columns already in the full index
        X2 = sparse.csr_matrix((X2.data, X2.indices, X2.indptr), shape=(len(df), M))
        key = pd.Series(np.arange(len(df)), index=pd.MultiIndex.from_arrays([df.ticker, df.d]))
        parts = [X2]
        V = dc.execute(f"select ticker, date, v4_keys from '{DATA}/v4_signals.parquet' where date >= '{y}-01-01' and date <= '{y}-12-31'").fetchdf()
        V["i"] = key.reindex(pd.MultiIndex.from_arrays([V.ticker, V.date])).to_numpy(); V = V.dropna(subset=["i"])
        cov["v4_rows_matched"] += len(V)
        t = V.set_index("i").v4_keys.str.split(" ").explode(); t = t[t.fillna("") != ""]
        k = ("v4:" + t).map(idx).dropna()
        parts.append(sparse.csr_matrix((np.ones(len(k), np.int32), (k.index.to_numpy().astype(np.int64), k.to_numpy().astype(np.int64))), shape=(len(df), M)))
        for name, (path, sql) in EXTRA.items():
            E = dc.execute(f"select ticker, cast(date as varchar) date, token from ({sql.format(p=path)}) where cast(date as varchar) between '{y}-01-01' and '{y}-12-31'").fetchdf()
            E["i"] = key.reindex(pd.MultiIndex.from_arrays([E.ticker, E.date.str[:10]])).to_numpy(); E = E.dropna(subset=["i"])
            kk = (name + ":" + E.token.astype(str)).map(idx); m = kk.notna()
            parts.append(sparse.csr_matrix((np.ones(int(m.sum()), np.int32), (E.i[m].to_numpy().astype(np.int64), kk[m].to_numpy().astype(np.int64))), shape=(len(df), M)))
        if glob.glob(TABLE):
            E = dc.execute(f"select ticker, date, \"row\", token from '{TABLE}' where date between '{y}-01-01' and '{y}-12-31'").fetchdf()
            E["i"] = key.reindex(pd.MultiIndex.from_arrays([E.ticker, E.date.str[:10]])).to_numpy(); E = E.dropna(subset=["i"])
            kk = ("T|" + E["row"] + "|" + E.token.astype(str)).map(idx); m = kk.notna()
            parts.append(sparse.csr_matrix((np.ones(int(m.sum()), np.int32), (E.i[m].to_numpy().astype(np.int64), kk[m].to_numpy().astype(np.int64))), shape=(len(df), M)))
        X = sum(parts).tocsr(); X.data[:] = 1
        band = np.where(df.close >= 89, 2, np.where(df.close >= 21, 1, 0)); q = np.searchsorted(qs, df.atrp.to_numpy())
        era = np.where(df.d.to_numpy() <= "2023-12-31", "A", "B")
        for e in ("A", "B"):
            for b in range(3):
                Xb = X[(band == b) & (era == e)]; XtX[(e, b)] += (Xb.T @ Xb).toarray()
        sk = pd.factorize(df.d + "|" + pd.Series(band).astype(str) + "|" + pd.Series(q).astype(str))[0]
        S = sparse.csr_matrix((np.ones(len(sk), np.int32), (np.arange(len(sk)), sk)))
        A.append((S.T @ X).toarray().astype(np.int32)); SN.append(np.asarray(S.sum(0)).ravel())
        u = pd.DataFrame({"k": sk, "d": df.d, "b": band}).drop_duplicates("k").sort_values("k")
        SE += list(np.where(u.d.to_numpy() <= "2023-12-31", "A", "B")); SB += list(u.b)
        sparse.save_npz(f"{DD}/X_{y}.npz", X); np.savez(f"{DD}/meta_{y}.npz", era="A" if y <= 2023 else "B")
        tot += len(df); log(y, f"bars {len(df):,}", f"v4 matched {len(V):,}", f"nnz/bar {X.nnz/len(df):.1f}", f"total {tot:,}")
    np.savez(f"{DD}/pass1.npz", A=np.vstack(A), SN=np.concatenate(SN), SE=np.array(SE), SB=np.array(SB), qs=np.array(qs),
             **{f"XtX_{e}_{b}": v for (e, b), v in XtX.items()})
    json.dump({"marks": marks, "family": fam, "bars": int(tot), "coverage": cov}, open(f"{DD}/marks.json", "w"))
    log("pass1 done", f"bars {tot:,}", cov)


def pairs():
    P = np.load(f"{DD}/pass1.npz"); J = json.load(open(f"{DD}/marks.json")); marks, fam = np.array(J["marks"]), np.array(J["family"])
    A, SN, SE, SB = P["A"], P["SN"], P["SE"], P["SB"]; N = float(SN.sum()); M = len(marks)
    XtX = {k[4:]: P[k] for k in P.files if k.startswith("XtX_")}
    C = sum(XtX.values()).astype(np.float64); n = np.diag(C)
    E = V2.expected(A, SN, np.ones(len(SN), bool))
    iu = np.triu_indices(M, 1); keep = C[iu] >= MIN_N; i, j = iu[0][keep], iu[1][keep]
    T = pd.DataFrame({"a": marks[i], "b": marks[j], "fa": fam[i], "fb": fam[j], "n_a": n[i], "n_b": n[j], "n_ab": C[i, j], "e_adj": E[i, j]})
    T["lift_raw"] = T.n_ab * N / (T.n_a * T.n_b); T["lift_adj"] = T.n_ab / T.e_adj
    T["lo"] = T.lift_adj * np.exp(-1.96 / np.sqrt(T.n_ab)); T["hi"] = T.lift_adj * np.exp(1.96 / np.sqrt(T.n_ab))
    T["jaccard"] = T.n_ab / (T.n_a + T.n_b - T.n_ab); T["p_b_given_a"] = T.n_ab / T.n_a; T["p_a_given_b"] = T.n_ab / T.n_b
    T["base_a"] = T.n_a / N; T["base_b"] = T.n_b / N
    T["kind"] = np.where(T.fa == T.fb, "within", np.where((T.jaccard >= 0.8) | (T[["p_b_given_a", "p_a_given_b"]].max(1) > 0.98), "nested/dup", "cross"))
    for e, *_ in ERAS:
        Ce = sum(v for k, v in XtX.items() if k.startswith(e)).astype(np.float64); Ee = V2.expected(A, SN, SE == e)
        T[f"n_{e}"] = Ce[i, j]; T[f"lift_{e}"] = Ce[i, j] / np.maximum(Ee[i, j], 1e-12)
    for b in range(3):
        Cb = sum(v for k, v in XtX.items() if k.endswith(f"_{b}")).astype(np.float64); Eb = V2.expected(A, SN, SB == b)
        T[f"n_b{b}"] = Cb[i, j]; T[f"lift_b{b}"] = Cb[i, j] / np.maximum(Eb[i, j], 1e-12)

    def side(cols, ncols):
        v = T[cols].to_numpy(float); nn = T[ncols].to_numpy(float); thin = (nn < MIN_N).any(1)
        return np.where(thin, "thin", np.where((v >= 1.5).all(1), "up", np.where((v <= 1 / 1.5).all(1), "down", "mixed")))
    T["era_side"] = side(["lift_A", "lift_B"], ["n_A", "n_B"]); T["band_side"] = side([f"lift_b{b}" for b in range(3)], [f"n_b{b}" for b in range(3)])
    lo_i, lo_j = iu[0][~keep], iu[1][~keep]; elo = E[lo_i, lo_j]; m = elo >= 50
    R = pd.DataFrame({"a": marks[lo_i[m]], "b": marks[lo_j[m]], "fa": fam[lo_i[m]], "fb": fam[lo_j[m]], "n_ab": C[lo_i[m], lo_j[m]], "e_adj": elo[m]})
    R["lift_adj"] = R.n_ab / R.e_adj
    base = pd.DataFrame({"mark": marks, "family": fam, "n": n, "base_rate": n / N})
    for e, *_ in ERAS:
        base[f"rate_{e}"] = sum(np.diag(v) for k, v in XtX.items() if k.startswith(e)) / SN[SE == e].sum()
    T.to_parquet(f"{H}/pairs.parquet", index=False); R.to_parquet(f"{H}/exclusive_low_n.parquet", index=False); base.to_csv(f"{H}/base_rates.csv", index=False)
    # row × row summary: how tied each pair of Superchart rows (families) is
    X = T[T.kind != "within"].copy(); X["f1"] = X[["fa", "fb"]].min(1); X["f2"] = X[["fa", "fb"]].max(1)
    G = X.groupby(["f1", "f2"]).agg(pairs=("lift_adj", "size"), med=("lift_adj", "median"), p90=("lift_adj", lambda s: s.quantile(.9)),
                                    mx=("lift_adj", "max"), share_up=("lift_adj", lambda s: (s >= 2).mean()),
                                    dup=("kind", lambda s: (s == "nested/dup").sum())).reset_index()
    G.to_csv(f"{H}/row_by_row.csv", index=False)
    log("pairs", len(T), T.kind.value_counts().to_dict(), "row×row", len(G))
    return T


if __name__ == "__main__":
    step = sys.argv[1] if len(sys.argv) > 1 else "all"
    if step in ("pass1", "all"):
        pass1()
    if step in ("report", "all"):
        T = pairs()
        V2.H = H; V2.DD = DD; V2.ERAS = ERAS; V2.families(T); V2.pass2(T)
    log("done")
