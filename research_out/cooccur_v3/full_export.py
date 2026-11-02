"""COOCCUR_V3 full export (user 2026-11-02 "rac gaqvs mogrovili, magisi sruli analizi momeci chamosacerad").

Reads the finished study outputs only (pairs_clean / triples / base_rates / families / rows / row_by_row / aliases) and writes
  export/COOCCUR_V3_tables.xlsx   every table, one sheet each (legend sheet first)
  export/summary.json             the numbers the Georgian report quotes
No new computation on bars; descriptive, no returns.
usage: <any python with pandas + pyarrow + openpyxl> research_out/cooccur_v3/full_export.py
(backend/.venv has no openpyxl on purpose — a throwaway venv is used)"""
import json
import os
import re

import numpy as np
import pandas as pd

H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/export"
os.makedirs(OUT, exist_ok=True)
ROW = eval(re.search(r"ROW = (\{.*?\})\n\n", open(f"{H}/report.py").read(), re.S).group(1))
row = lambda f: ROW.get(f, f)


def nice(m: str) -> str:
    """mark → readable name: 'T|L-VX|lvx_colour=GREEN' → 'lvx_colour=GREEN', 'v4:x_vol7_sg4' → 'x_vol7_sg4'."""
    if m.startswith("T|"):
        return m.split("|", 2)[2]
    if m.startswith("v4:"):
        return m[3:]
    return m


U = pd.read_parquet(f"{H}/pairs_clean.parquet")
U["row_a"] = U.fa.map(row); U["row_b"] = U.fb.map(row)
X = U[U.n_ab >= 100]
S = {"pairs_total": int(len(U)), "pairs_n100": int(len(X)), "kind": U.kind.value_counts().to_dict()}
S["lift_bins_n100"] = {"ge5": int((X.lift_adj >= 5).sum()), "ge2": int((X.lift_adj >= 2).sum()),
                       "near1_0.8_1.25": int(((X.lift_adj > 0.8) & (X.lift_adj < 1.25)).sum()), "le0.5": int((X.lift_adj <= 0.5).sum())}
S["by_kind"] = {k: {"n": int(len(s)), "share_ge2": round(float((s.lift_adj >= 2).mean()), 3), "median": round(float(s.lift_adj.median()), 3)}
                for k, s in X.groupby("kind")}
strong = X[(X.lift_adj >= 2) & (X.kind == "cross")]
S["strong_cross"] = {"n": int(len(strong)), "era_up": round(float((strong.era_side == "up").mean()), 3),
                     "band_up": round(float((strong.band_side == "up").mean()), 3)}

# hubs: marks with the most strong cross partners
hub = pd.concat([strong[["a", "row_a", "row_b"]].rename(columns={"a": "mark", "row_a": "row", "row_b": "other"}),
                 strong[["b", "row_b", "row_a"]].rename(columns={"b": "mark", "row_b": "row", "row_a": "other"})])
HUB = hub.groupby(["mark", "row"]).agg(strong_partners=("other", "size"), partner_rows=("other", "nunique")).reset_index()
HUB = HUB.sort_values("strong_partners", ascending=False)
HUB["name"] = HUB.mark.map(nice)
S["hubs_top"] = HUB.head(20)[["name", "row", "strong_partners", "partner_rows"]].to_dict("records")

# rows
R = pd.read_json(f"{H}/rows.json")
for k in range(3):
    R[f"closest_{k + 1}"] = R.closest.map(lambda c: f"{c[k][0]} ({c[k][1]:.0%} of {c[k][2]})" if len(c) > k else "")
R = R.drop(columns="closest")
S["rows"] = len(R)
S["rows_independent"] = R.nsmallest(12, "share_ge2")[["row", "signals", "share_ge2", "median"]].to_dict("records")
S["rows_entangled"] = R.nlargest(12, "share_ge2")[["row", "signals", "share_ge2", "median", "closest_1"]].to_dict("records")
NEW = ["TURN·58", "⟲ROW", "TOP·58", "📉CONF20", "💥30m", "💥1H", "🔄30m", "🔄1H", "🏅"]
S["new_rows"] = R[R.row.isin(NEW)][["row", "signals", "share_ge2", "median", "closest_1", "closest_2"]].to_dict("records")
import re as _re
_m = _re.search(r"marks (\d+) engine (\d+) v4 (\d+) extra (\d+)", open(f"{H}/run.out").read())
_b = _re.findall(r"total ([\d,]+)", open(f"{H}/run.out").read())
S["inputs"] = {"marks": int(_m.group(1)), "engine": int(_m.group(2)), "v4": int(_m.group(3)), "extra": int(_m.group(4)),
               "bars": int(_b[-1].replace(",", "")) if _b else None}

# row × row
RR = pd.read_csv(f"{H}/row_by_row.csv")
S["rowpairs_n"] = int(len(RR))
S["rowpairs_strongest"] = RR[RR.pairs >= 20].nlargest(20, "share_ge2")[["r1", "r2", "pairs", "share_ge2", "median"]].round(3).to_dict("records")

# aliases
A = pd.read_json(f"{H}/aliases.json")
A["cross_row"] = A.rows.str.len() > 1
A["rep_name"] = A.rep.map(nice); A["also_named"] = A.mark.map(lambda ms: " · ".join(nice(m) for m in ms)); A["rows_s"] = A.rows.map(" · ".join)
S["aliases"] = {"groups": int(len(A)), "marks_folded": int(A.mark.str.len().sum()), "cross_row": int(A.cross_row.sum())}
S["aliases_cross_row"] = A[A.cross_row][["rep_name", "also_named", "rows_s"]].to_dict("records")

# families
F = pd.read_csv(f"{H}/families.csv")
F["row"] = F.mark.map(lambda m: None)
fam_of = {}
for m in U.a.tolist()[:0]:
    pass
mfam = pd.concat([U[["a", "row_a"]].rename(columns={"a": "mark", "row_a": "row"}), U[["b", "row_b"]].rename(columns={"b": "mark", "row_b": "row"})]).drop_duplicates("mark")
F = F.drop(columns="row").merge(mfam, on="mark", how="left")
FS = F.groupby("cluster").agg(size=("mark", "size"), rows=("row", lambda s: " · ".join(sorted(set(s.dropna())))),
                              n_rows=("row", "nunique"), marks=("mark", lambda s: " · ".join(nice(m) for m in s))).reset_index()
FS = FS.sort_values(["n_rows", "size"], ascending=False)
S["families"] = {"n": int(len(FS)), "marks": int(len(F)), "multi_row": int((FS.n_rows > 1).sum()),
                 "size_median": float(FS["size"].median()), "largest": FS.nlargest(8, "size")[["size", "n_rows", "rows"]].to_dict("records")}

# triples
T = pd.read_parquet(f"{H}/triples.parquet")
TS = T[(T.n_abc >= 100)].copy()
S["triples"] = {"n": int(len(T)), "n100": int(len(TS)), "synergy_ge1.5": int((TS.synergy >= 1.5).sum()),
                "synergy_ge2": int((TS.synergy >= 2).sum()), "synergy_median": round(float(TS.synergy.median()), 3)}
TT = TS[TS.synergy >= 1.5].sort_values("synergy", ascending=False).head(20000).copy()
for c in "abc":
    TT[c] = TT[c].map(nice)
S["triples_top"] = TT.head(12)[["a", "b", "c", "n_abc", "synergy", "p_c_given_ab", "p_c_best_single"]].round(3).to_dict("records")

# repulsion (big expected, almost never together)
REP = U[(U.kind == "cross") & (U.e_adj >= 200) & (U.lift_adj <= 0.2)].sort_values("e_adj", ascending=False).copy()
REP["same_thing"] = REP.row_a.eq(REP.row_b)
S["repulsion"] = {"n": int(len(REP)), "rowpairs_top": {f"{a} × {b}": int(v) for (a, b), v in
                                                     REP.groupby(["row_a", "row_b"]).size().sort_values(ascending=False).head(10).items()}}

# base rates
B = pd.read_csv(f"{H}/base_rates.csv"); B["row"] = B.family.map(row); B["name"] = B.mark.map(nice)
B["drift_B_over_A"] = (B.rate_B / B.rate_A).round(3)
S["base_rates"] = {"marks": int(len(B)), "median_rate": float(B.base_rate.median()),
                   "drifters": B[(B.n >= 2000)].assign(r=lambda d: (d.rate_B / d.rate_A)).query("r > 2 or r < 0.5").nlargest(10, "n")[["name", "row", "rate_A", "rate_B"]].round(4).to_dict("records")}

# ── workbook ──
def P(d, cols, ren):
    d = d[cols].rename(columns=ren)
    return d


pairs_cols = ["a", "b", "row_a", "row_b", "kind", "n_ab", "e_adj", "lift_adj", "lo", "hi", "p_b_given_a", "p_a_given_b", "jaccard",
              "lift_A", "lift_B", "lift_b0", "lift_b1", "lift_b2", "era_side", "band_side"]
ren = {"a": "signal A", "b": "signal B", "row_a": "row A", "row_b": "row B", "kind": "kind", "n_ab": "together (bars)",
       "e_adj": "expected (strata)", "lift_adj": "lift (adj)", "lo": "lift lo", "hi": "lift hi", "p_b_given_a": "P(B|A)",
       "p_a_given_b": "P(A|B)", "jaccard": "Jaccard", "lift_A": "lift 2021-23", "lift_B": "lift 2024-26", "lift_b0": "lift $5-21",
       "lift_b1": "lift $21-89", "lift_b2": "lift $89+", "era_side": "halves agree", "band_side": "bands agree"}
SP = X[(X.lift_adj >= 2)].sort_values("lift_adj", ascending=False).copy(); SP["a"] = SP.a.map(nice); SP["b"] = SP.b.map(nice)
RP = REP.head(20000).copy(); RP["a"] = RP.a.map(nice); RP["b"] = RP.b.map(nice)

legend = pd.DataFrame({"ფურცელი": ["1 სტრიქონები", "2 რიგი×რიგი", "3 ალიასები", "4 ძლიერი წყვილები", "5 გამორიცხვები", "6 ოჯახები",
                                   "7 სამეულები", "8 ჰაბები", "9 სიხშირეები"],
                       "რა არის": ["Superchart-ის 87 სტრიქონი: რამდენად დამოუკიდებელია (წილი წყვილებისა lift ≥ 2-ით, მედიანა, 3 უახლოესი სტრიქონი)",
                                   "ყოველი ორი სტრიქონი: მათი სიგნალების წყვილები (n ≥ 100, ალიასების გარეშე) — წილი lift ≥ 2, მედიანა, max",
                                   "ერთი და იგივე სიგნალი სხვადასხვა სახელით (Jaccard ≥ 0.98); cross_row = სხვადასხვა სტრიქონში",
                                   "ყველა წყვილი n ≥ 100 და lift ≥ 2, ნახევრებისა და ფასის ზოლების lift-ით",
                                   "წყვილები, რომლებიც მოსალოდნელზე ≥ 5-ჯერ იშვიათად ემთხვევა (მოსალოდნელი ≥ 200) — ხშირად განმარტებით გამორიცხული",
                                   "სიგნალების კლასტერები (average-linkage) — რომლებიც ერთად „ცოცხლობენ“",
                                   "სამეულები n ≥ 100, synergy ≥ 1.5: P(C|A∧B) / max(P(C|A), P(C|B))",
                                   "სიგნალები ყველაზე მეტი ძლიერი პარტნიორით სხვა სტრიქონებიდან",
                                   "თითოეული სიგნალის სიხშირე ბარზე, 2021-23 vs 2024-26"]})
method = pd.DataFrame({"მეთოდი": [
    "მონაცემი: 3,051,618 ლიკვიდური prod ბარი, 2021-07 … 2026-10; 2,068 ნიშანი (277 ძრავის, 594 V4 კატალოგის, 1,197 TABLE/დამატებითი).",
    "lift (adj) = ერთად ნანახი / მოსალოდნელი, სადაც მოსალოდნელი ითვლება ფენებში: დღე × ფასის ზოლი × ATR-კვინტილი (ბაზრის დღე და ვოლატილობა არ „ქმნის“ თანხვედრას).",
    "lift 1 = დამოუკიდებელი; ≥ 2 = ორჯერ ხშირად ერთად; ≤ 0.5 = ერიდებიან ერთმანეთს. მინიმალური თანხვედრა > 20 ბარი; ცხრილებში n ≥ 100.",
    "halves agree / bands agree: lift-ის მიმართულება ერთნაირია 2021-23 და 2024-26 ნახევრებში / სამივე ფასის ზოლში.",
    "აღწერითი კვლევაა: შემოსავალი არ იზომება. თანხვედრა ≠ დადასტურება."]})

with pd.ExcelWriter(f"{OUT}/COOCCUR_V3_tables.xlsx", engine="openpyxl") as W:
    legend.to_excel(W, sheet_name="README", index=False, startrow=0)
    method.to_excel(W, sheet_name="README", index=False, startrow=len(legend) + 2)
    R.rename(columns={"row": "სტრიქონი", "signals": "სიგნალები", "pairs": "წყვილები", "share_ge2": "წილი lift≥2",
                      "share_near1": "წილი ~1", "median": "მედიანა lift"}).to_excel(W, sheet_name="1 სტრიქონები", index=False)
    RR.sort_values("share_ge2", ascending=False).rename(columns={"r1": "სტრიქონი 1", "r2": "სტრიქონი 2", "pairs": "წყვილები",
                                                               "share_ge2": "წილი lift≥2", "median": "მედიანა", "p90": "p90",
                                                               "top": "max lift", "nested": "ჩადგმული", "stable_up": "სტაბილური ↑"}
                                                      ).to_excel(W, sheet_name="2 რიგი×რიგი", index=False)
    A.sort_values("cross_row", ascending=False)[["rep_name", "also_named", "rows_s", "cross_row"]].rename(
        columns={"rep_name": "სიგნალი", "also_named": "იგივე სახელით", "rows_s": "სტრიქონები", "cross_row": "სხვადასხვა სტრიქონში"}
    ).to_excel(W, sheet_name="3 ალიასები", index=False)
    P(SP, pairs_cols, ren).to_excel(W, sheet_name="4 ძლიერი წყვილები", index=False)
    P(RP, pairs_cols, ren).to_excel(W, sheet_name="5 გამორიცხვები", index=False)
    FS.rename(columns={"cluster": "ოჯახი", "size": "ზომა", "rows": "სტრიქონები", "n_rows": "სტრიქონების რ-ბა", "marks": "სიგნალები"}
              ).to_excel(W, sheet_name="6 ოჯახები", index=False)
    TT[["a", "b", "c", "fc", "n_abc", "n_ab", "lift_adj3", "p_c_given_ab", "p_c_best_single", "synergy"]].rename(
        columns={"fc": "row C", "n_abc": "სამივე ერთად", "n_ab": "A∧B", "lift_adj3": "lift (adj)", "p_c_given_ab": "P(C|A∧B)",
                 "p_c_best_single": "P(C|საუკეთესო ერთი)"}).to_excel(W, sheet_name="7 სამეულები", index=False)
    HUB[["name", "row", "strong_partners", "partner_rows"]].rename(
        columns={"name": "სიგნალი", "row": "სტრიქონი", "strong_partners": "ძლიერი პარტნიორები", "partner_rows": "სხვა სტრიქონები"}
    ).to_excel(W, sheet_name="8 ჰაბები", index=False)
    B[["name", "row", "n", "base_rate", "rate_A", "rate_B", "drift_B_over_A"]].sort_values("n", ascending=False).rename(
        columns={"name": "სიგნალი", "row": "სტრიქონი", "n": "ბარები", "base_rate": "სიხშირე", "rate_A": "2021-23", "rate_B": "2024-26",
                 "drift_B_over_A": "B / A"}).to_excel(W, sheet_name="9 სიხშირეები", index=False)

# styling: font, header, widths, freeze
from openpyxl import load_workbook
from openpyxl.styles import Font, PatternFill, Alignment
wb = load_workbook(f"{OUT}/COOCCUR_V3_tables.xlsx")
for ws in wb.worksheets:
    for row_ in ws.iter_rows():
        for c in row_:
            c.font = Font(name="Arial", size=10, bold=c.font.bold)
            if isinstance(c.value, float):
                c.number_format = "0.000" if abs(c.value) < 100 else "#,##0"
    for c in ws[1]:
        c.font = Font(name="Arial", size=10, bold=True, color="FFFFFF"); c.fill = PatternFill("solid", fgColor="1F3A5F")
        c.alignment = Alignment(wrap_text=True, vertical="top")
    for col in ws.columns:
        w = max((len(str(c.value)) for c in list(col)[:300] if c.value is not None), default=8)
        ws.column_dimensions[col[0].column_letter].width = min(70, max(9, w + 2))
    if ws.title != "README":
        ws.freeze_panes = "A2"; ws.auto_filter.ref = ws.dimensions
wb["README"].column_dimensions["A"].width = 120; wb["README"].column_dimensions["B"].width = 110
for r_ in wb["README"].iter_rows():
    for c in r_:
        c.alignment = Alignment(wrap_text=True, vertical="top")
wb.save(f"{OUT}/COOCCUR_V3_tables.xlsx")
json.dump(S, open(f"{OUT}/summary.json", "w"), ensure_ascii=False, indent=1, default=str)
print(json.dumps({k: S[k] for k in ("pairs_total", "pairs_n100", "lift_bins_n100", "by_kind", "strong_cross", "aliases", "families", "triples", "repulsion")},
                 ensure_ascii=False, default=str, indent=1))
print("sizes", {ws.title: ws.max_row for ws in wb.worksheets})
