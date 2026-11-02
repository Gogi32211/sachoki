"""COOCCUR_V3 report step — collapse aliases, name rows, summarise row × row ties, write the page data.

1. ALIASES: marks with Jaccard ≥ 0.98 are one signal shown under several names (e.g. V4 `sc` = engine `sig_sc`). Each alias group
   keeps one representative (engine name first, then the extra stores, then V4) and its pairs are dropped from the row summaries.
2. ROWS: V4 keys without a row prefix (sc, rocket, svs …) are copies of engine signals and take the engine family.
3. Row × row: for every pair of Superchart rows, the share of their signal pairs (n ≥ 100, aliases removed) with adjusted lift ≥ 2.
usage: backend/.venv/bin/python research_out/cooccur_v3/report.py"""
import os, re, json, importlib.util as ilu
import numpy as np, pandas as pd

H = os.path.dirname(os.path.abspath(__file__))
_s = ilu.spec_from_file_location("cooccur_v2_run", os.path.join(os.path.dirname(H), "cooccur_v2", "run.py"))
V2 = ilu.module_from_spec(_s); _s.loader.exec_module(V2)

# Superchart row label for each family code
ROW = {"TZ": "T/Z", "L": "L", "LBRK": "L (BO/BX/BE)", "ULT": "ULT", "COMBO": "COMBO", "VOLB": "VOL bucket", "SFX": "SFX", "BW": "body·wick",
       "GR": "G/R gap·range", "L5": "L5", "R2": "RSI2", "WYC": "Wyckoff phase", "B": "B", "F": "F", "G": "G", "FLY": "FLY", "P": "P", "D": "D",
       "VOL": "VOL ×", "CISD": "CISD", "PARA": "PARA", "CCI": "CCI", "DCOL": "D-colour", "FRI": "FRI", "WK": "WICK", "X": "X", "VABS": "VABS",
       "RLH": "RL/RH", "VOL7": "VOL7", "PHYS": "⚛️ physics", "PV": "PV", "SHAPE": "SHAPE", "ECHO": "ECHO", "UDN★": "UDN★", "OVD": "OVD",
       "LVX": "L-VX", "EDGE": "EDGE", "SEQ/ENS": "SEQ/ENS", "GOG": "GOG", "WYC2": "W2 Wyckoff", "DSIG": "D-signals", "MTF": "MTF 1H/4H",
       "TURN": "turn echo", "ANAT": "▽△", "COMPOSITE": "composite", "EMA": "EMA / not-ext", "OSC": "RSI/CCI state", "LEAD": "lead-in-lag",
       "L34G": "L34 grade", "PROFILE": "profile", "WHISPER": "whisper", "U/DN": "U/DN", "P/D": "P/D", "🎨15m": "🎨 15m", "🔄%": "🔄% / 🔄+%",
       "⚖️": "⚖️", "📶": "📶", "📶W": "📶W", "CONF": "CONF", "CTX": "CTX", "RITA": "RITA", "E1": "📈E1", "⛰": "⛰", "🔄W": "🔄W / 🔄+W", "ANAT": "▽△", "UDN★": "UDN★ V/all", "LVX": "L-VX", "TURN·58": "TURN·58", "⟲ROW": "⟲ROW", "TOP·58": "TOP·58"}


def main():
    J = json.load(open(f"{H}/data/marks.json")); marks, fam = J["marks"], J["family"]
    fam = list(fam)
    for k, m in enumerate(marks):                                   # V4 bare keys → the engine family of the same signal
        if fam[k].startswith("V4:"):
            g = V2.family("sig_" + m[3:])
            fam[k] = g if not g.startswith("sig_") else ("COMBO" if m[3:] in ("conso", "um", "sq", "load", "hilo", "bias", "bb", "rocket", "buy", "sig3g", "ultra")
                                                         else "V4 other")
        elif fam[k].startswith("sig_"):
            fam[k] = "ENGINE other"
    F = dict(zip(marks, fam))
    T = pd.read_parquet(f"{H}/pairs.parquet"); T["fa"] = T.a.map(F); T["fb"] = T.b.map(F)
    # 1. aliases
    al = T[T.jaccard >= 0.98][["a", "b"]].to_numpy()
    parent = {m: m for m in marks}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]; x = parent[x]
        return x
    rank = lambda m: (3 if m.startswith("v4:") else 2 if m.startswith("T|") else 1 if ":" in m.split("_")[0] else 0, m)
    for a, b in al:
        ra, rb = find(a), find(b)
        if ra != rb:
            keep, drop = sorted((ra, rb), key=rank); parent[drop] = keep
    rep = {m: find(m) for m in marks}
    groups = pd.Series(rep).reset_index().rename(columns={"index": "mark", 0: "rep"})
    AG = groups[groups.mark != groups.rep].groupby("rep").mark.apply(list).reset_index()
    AG["rows"] = AG.apply(lambda r: sorted({ROW.get(F[x], F[x]) for x in [r.rep] + r.mark}), axis=1)
    print("alias groups:", len(AG), "marks folded:", int(AG.mark.str.len().sum()), "cross-row alias groups:", int((AG.rows.str.len() > 1).sum()))
    keep = set(groups.rep)
    U = T[T.a.isin(keep) & T.b.isin(keep)].copy()
    U["kind"] = np.where(U.fa == U.fb, "within", np.where(U[["p_b_given_a", "p_a_given_b"]].max(1) > 0.98, "nested", "cross"))
    U.to_parquet(f"{H}/pairs_clean.parquet", index=False)
    # 3. row × row
    X = U[(U.kind != "within") & (U.n_ab >= 100)].copy()
    X["r1"] = [min(ROW.get(a, a), ROW.get(b, b)) for a, b in zip(X.fa, X.fb)]; X["r2"] = [max(ROW.get(a, a), ROW.get(b, b)) for a, b in zip(X.fa, X.fb)]
    G = X.groupby(["r1", "r2"]).agg(pairs=("lift_adj", "size"), share_ge2=("lift_adj", lambda s: (s >= 2).mean()), median=("lift_adj", "median"),
                                    p90=("lift_adj", lambda s: s.quantile(.9)), top=("lift_adj", "max"), nested=("kind", lambda s: (s == "nested").sum()),
                                    stable_up=("era_side", lambda s: (s == "up").mean())).reset_index()
    G.to_csv(f"{H}/row_by_row.csv", index=False)
    rows = []
    for r in sorted(set(X.r1) | set(X.r2)):
        s = X[(X.r1 == r) | (X.r2 == r)]
        partners = G[((G.r1 == r) | (G.r2 == r)) & (G.pairs >= 20)].copy()
        partners["other"] = np.where(partners.r1 == r, partners.r2, partners.r1)
        top = partners.nlargest(3, "share_ge2")
        rows.append({"row": r, "signals": int(sum(1 for m in keep if ROW.get(F[m], F[m]) == r)), "pairs": len(s),
                     "share_ge2": round(float((s.lift_adj >= 2).mean()), 3), "share_near1": round(float(((s.lift_adj > 0.8) & (s.lift_adj < 1.25)).mean()), 3),
                     "median": round(float(s.lift_adj.median()), 3),
                     "closest": [[o, round(float(v), 2), int(p)] for o, v, p in zip(top.other, top.share_ge2, top.pairs)]})
    RI = pd.DataFrame(rows).sort_values("share_ge2"); RI.to_json(f"{H}/rows.json", orient="records", force_ascii=False)
    AG.to_json(f"{H}/aliases.json", orient="records", force_ascii=False)
    # families on the alias-free set
    V2.H = H; V2.families(U.assign(kind=np.where(U.kind == "nested", "nested/dup", U.kind)))
    print(RI[["row", "signals", "pairs", "share_ge2", "share_near1", "median"]].to_string(index=False))
    return U, G, RI, AG, F


if __name__ == "__main__":
    main()
