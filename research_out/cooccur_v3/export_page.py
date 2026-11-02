"""Write page_data.json for the COOCCUR_V3 page from pairs_clean / row_by_row / rows / aliases / families / triples / base rates.
Pairs kept: n ≥ 100, adjusted lift ≥ 2 or ≤ 0.5, aliases and same-row pairs removed (keeps the file under the 16 MB page limit)."""
import os, json, importlib.util as u
import pandas as pd
H = os.path.dirname(os.path.abspath(__file__))
s = u.spec_from_file_location("rep", f"{H}/report.py"); R = u.module_from_spec(s); s.loader.exec_module(R)
U = pd.read_parquet(f"{H}/pairs_clean.parquet"); B = pd.read_csv(f"{H}/base_rates.csv"); Fm = pd.read_csv(f"{H}/families.csv")
J = json.load(open(f"{H}/data/marks.json"))
fam = dict(zip(U.a, U.fa)); fam.update(dict(zip(U.b, U.fb)))
rowof = lambda m: R.ROW.get(fam.get(m, ""), fam.get(m, ""))
P = U[(U.kind != "within") & (U.n_ab >= 200) & ((U.lift_adj >= 2) | (U.lift_adj <= 0.5))]
r = lambda x, k=2: None if pd.isna(x) else round(float(x), k)
pairs = [[a, b, rowof(a), rowof(b), k, int(n), r(lr), r(la), r(lo), r(pa, 3), r(pb, 3), r(eA), r(eB), r(b0), r(b1), r(b2), es]
         for a, b, k, n, lr, la, lo, pa, pb, eA, eB, b0, b1, b2, es in
         P[["a","b","kind","n_ab","lift_raw","lift_adj","lo","p_b_given_a","p_a_given_b","lift_A","lift_B","lift_b0","lift_b1","lift_b2","era_side"]].itertuples(index=False)]
G = pd.read_csv(f"{H}/row_by_row.csv"); G = G[G.pairs >= 20]
br = dict(zip(B.mark, B.base_rate)); srt = lambda ms: sorted(ms, key=lambda m: -br.get(m, 0))
fams = [{"marks": srt(g.mark), "rates": [round(br.get(m, 0) * 100, 2) for m in srt(g.mark)], "rows": sorted({rowof(m) for m in g.mark})} for _, g in Fm.groupby("cluster")]
fams = [f for f in fams if len(f["rows"]) >= 2]; fams.sort(key=lambda f: (-len(f["rows"]), -len(f["marks"])))
T3 = pd.read_parquet(f"{H}/triples.parquet"); S = T3[(T3.n_abc >= 100) & (T3[["n_A","n_B"]].min(1) >= 21)].nlargest(300, "synergy")
AG = pd.read_json(f"{H}/aliases.json")
out = {"bars": J["bars"], "marks": len(J["marks"]), "n_pairs_all": int(len(U)), "pair_rule": "n ≥ 200, adjusted lift ≥ 2 or ≤ 0.5, aliases and same-row pairs removed",
       "pairs": pairs, "rowpairs": [[a, b, int(p), r(sh, 3), r(m), r(t), int(nn)] for a, b, p, sh, m, t, nn in G[["r1","r2","pairs","share_ge2","median","top","nested"]].itertuples(index=False)],
       "rows": json.load(open(f"{H}/rows.json")), "aliases": [[x.rep, x.mark, x.rows] for x in AG.itertuples()], "families": fams,
       "triples": [[a, b, c, int(n), int(nab), r(pc, 3), r(ps, 3), r(sy), int(eA), int(eB)] for a, b, c, n, nab, pc, ps, sy, eA, eB in
                   S[["a","b","c","n_abc","n_ab","p_c_given_ab","p_c_best_single","synergy","n_A","n_B"]].itertuples(index=False)],
       "base": [[m, rowof(m) if m in fam else f, int(n), r(x * 100, 3), r(a * 100, 3), r(b * 100, 3)] for m, f, n, x, a, b in B[["mark","family","n","base_rate","rate_A","rate_B"]].itertuples(index=False)]}
s = json.dumps(out, ensure_ascii=False, separators=(",", ":")); open(f"{H}/page_data.json", "w").write(s)
print(f"{len(s)/1e6:.1f} MB pairs {len(pairs)} families {len(fams)} rows {len(out['rows'])}")
