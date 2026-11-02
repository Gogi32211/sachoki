"""V4-U map (user 2026-11-02 "davtovot mxolod gansxvavebuli signalebi … erts scores V4, romelSIc Seva unikaluri signalebi").

From COOCCUR_V3 (research_out/cooccur_v3, 3.05 M liquid bars 2021-07..2026-10) every V4 catalogue key gets a GROUP id:
  U100  ~100 % repeats: twins (Jaccard ≥ 0.98) vote once (largest |weight|); a broad key does not vote on a bar where a
        narrower key nested in it (≥ 98 % of the narrow key's bars carry the broad one) fired — the most specific key counts.
        (Nested is directional, never unioned: close > EMA20 contains hundreds of keys.)
  UF    twins + the COOCCUR family clusters (average-linkage, mean adjusted lift ≥ 2): one vote per family
        (largest positive + most negative fired weight in the family).
V4 itself (Σ of every fired key's weight) is left untouched. Keys absent from the study are their own group.
Writes frontend/src/lib/v4UniqueMap.json + research_out/v4u_v1/map_stats.json. No returns are read.
usage: backend/.venv/bin/python research_out/v4u_v1/build_map.py"""
import json
import os
import re
from collections import defaultdict

import numpy as np
import pandas as pd

H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); CO = f"{ROOT}/research_out/cooccur_v3"
src = open(f"{ROOT}/frontend/src/lib/v4Weights.js").read()
i = src.index("export const V4_WEIGHTS"); body = src[i:src.index("\n}", i)]
W = {k: float(v) for k, v in re.findall(r"^\s*['\"]?([\w\-:]+)['\"]?\s*:\s*(-?\d+(?:\.\d+)?)", body, re.M)}
KEYS = sorted(W)

P = pd.read_parquet(f"{CO}/pairs.parquet", columns=["a", "b", "jaccard", "p_b_given_a", "p_a_given_b", "n_ab"])
V = P[P.a.str.startswith("v4:") & P.b.str.startswith("v4:")].copy()
V["ka"] = V.a.str[3:]; V["kb"] = V.b.str[3:]
V = V[V.ka.isin(W) & V.kb.isin(W)]
cover = np.maximum(V.p_b_given_a, V.p_a_given_b)
twin = V[V.jaccard >= 0.98]; nest = V[(V.jaccard < 0.98) & (cover >= 0.98)]


class UF:
    def __init__(self, ks):
        self.p = {k: k for k in ks}

    def f(self, x):
        while self.p[x] != x:
            self.p[x] = self.p[self.p[x]]; x = self.p[x]
        return x

    def u(self, a, b):
        ra, rb = self.f(a), self.f(b)
        if ra != rb:
            self.p[max(ra, rb)] = min(ra, rb)


# twins: a true equivalence (J ≥ 0.98) → union-find is safe
tw = UF(KEYS)
for a, b in twin[["ka", "kb"]].to_numpy():
    tw.u(a, b)
twin_rep = {k: tw.f(k) for k in KEYS}
# nested: NOT an equivalence (a broad key such as close > EMA20 contains hundreds of narrow ones) — keep the direction.
# implied_by[broad] = narrow keys whose bars carry the broad key ≥ 98 %; on a bar the broad key does not vote if any of
# those narrow keys fired too (the most specific fired key of a chain is the one that counts)
o = nest.p_b_given_a >= nest.p_a_given_b                       # P(b|a) high → a is the narrow one
narrow = np.where(o, nest.ka, nest.kb); broad = np.where(o, nest.kb, nest.ka)
implied_by = defaultdict(set)
for n_, b_ in zip(narrow, broad):
    implied_by[b_].add(n_)
# families: families.csv marks are alias representatives; a v4 key folded into a rep inherits the rep's cluster
fam = pd.read_csv(f"{CO}/families.csv"); cl = dict(zip(fam.mark, fam.cluster))
rep_of = {}
for g in json.load(open(f"{CO}/aliases.json")):
    for m in g["mark"]:
        rep_of[m] = g["rep"]
uF = UF(KEYS)
for a, b in twin[["ka", "kb"]].to_numpy():
    uF.u(a, b)
by_c = defaultdict(list)
for k in KEYS:
    m = f"v4:{k}"
    c = cl.get(m, cl.get(rep_of.get(m, ""), None))
    if c is not None:
        by_c[int(c)].append(k)
for ks in by_c.values():
    for k in ks[1:]:
        uF.u(ks[0], k)
fam_of = {k: uF.f(k) for k in KEYS}
nz = [k for k in KEYS if W[k] != 0]
sz = pd.Series(fam_of)[nz].value_counts()
stats = {"keys": len(KEYS), "weighted": len(nz), "twin_pairs": int(len(twin)), "nested_pairs": int(len(nest)),
         "keys_in_families": int(sum(len(v) for v in by_c.values())),
         "weighted_twin_groups": len({twin_rep[k] for k in nz}),
         "weighted_broad_keys_with_narrow": int(sum(1 for k in nz if implied_by.get(k))),
         "UF_groups_weighted": int(len(sz)), "UF_largest": sz.head(10).to_dict()}
out = {"_doc": "V4-U groups (research_out/v4u_v1/build_map.py, from COOCCUR_V3). U100 = twins + nested (≥98 %); UF = U100 + "
               "co-occurrence families. Score = Σ groups (max positive + min negative fired weight).",
       "built": pd.Timestamp.now().strftime("%Y-%m-%d"), "twin": {k: v for k, v in twin_rep.items() if k != v},
       "implied_by": {k: sorted(v) for k, v in implied_by.items()}, "family": fam_of}
json.dump(out, open(f"{ROOT}/frontend/src/lib/v4UniqueMap.json", "w"), ensure_ascii=False, separators=(",", ":"))
json.dump(stats, open(f"{H}/map_stats.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps(stats, ensure_ascii=False, indent=1))
