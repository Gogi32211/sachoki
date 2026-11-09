"""S_SIGNAL_TWINS_V1: are many saved ⭐ signals the same event described in different words? (user 2026-11-10: "bevri chveni kargi
signali ubralod bevrjer meordeba sxvadasxva enit agwerili"). Outcome-free and descriptive.

For the 196 saved signals (S{n}-{k}), fire sets = analytics.engine.rows_for rows (ticker-days, whole lake).
  overlap    containment C(a,b) = |a ∩ b| / min(|a|, |b|), and Jaccard.
  families   connected components of the graph "C ≥ 0.6" (union-find). Each family = one underlying event.
             For each family: members, the atoms most of its members share, the union fire count, and the share of the union
             carried by its largest member.
  effective  how many independent signals the 196 really are = number of families (+ singletons). Also the participation ratio of
             the eigenvalues of the Jaccard matrix as a second estimate.
usage: nice -n 15 backend/.venv/bin/python research_out/s_signal_twins_v1/run.py > research_out/s_signal_twins_v1/run.out 2>&1
"""
import json, os, sys, time, collections
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np  # noqa: E402
from scipy import sparse  # noqa: E402
from analytics.engine import Store, rows_for  # noqa: E402
from analytics.saved import favourites, code  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
st = Store.get()
CB = sorted([f for f in favourites() if f["kind"] == "combo" and f.get("terms")], key=lambda f: code(f))
codes = [code(f) for f in CB]
R = [np.unique(np.asarray(rows_for(st, f["terms"]), np.int64)) for f in CB]
n = np.array([len(r) for r in R]); log("signals", len(CB), "total fires", int(n.sum()))
allr = np.unique(np.concatenate(R)); col = [np.searchsorted(allr, r) for r in R]
M = sparse.csr_matrix((np.ones(int(n.sum()), np.float32), (np.repeat(np.arange(len(R)), n), np.concatenate(col))), shape=(len(R), len(allr)))
I = (M @ M.T).toarray()
mn = np.minimum.outer(n, n).astype(float); un = np.add.outer(n, n) - I
with np.errstate(divide="ignore", invalid="ignore"):
    Cn = np.where(mn > 0, I / mn, 0.0); J = np.where(un > 0, I / un, 0.0)
np.fill_diagonal(Cn, 0); np.fill_diagonal(J, 1)

# families: union-find on containment ≥ 0.6
par = list(range(len(R)))


def find(x):
    while par[x] != x:
        par[x] = par[par[x]]; x = par[x]
    return x


for a, b in zip(*np.nonzero(np.triu(Cn >= 0.6, 1))):
    par[find(a)] = find(b)
fam = collections.defaultdict(list)
for i in range(len(R)):
    fam[find(i)].append(i)


def atoms(f):
    return [t.get("atom") for t in f["terms"] if t.get("atom") and not t["atom"].startswith("C:")]


out = []
for root, mem in sorted(fam.items(), key=lambda kv: -len(kv[1])):
    U = np.unique(np.concatenate([R[i] for i in mem]))
    big = max(mem, key=lambda i: n[i])
    ac = collections.Counter(a for i in mem for a in set(atoms(CB[i])))
    out.append({"members": [codes[i] for i in mem], "size": len(mem), "union_fires": int(len(U)),
                "largest": codes[big], "largest_share_of_union": round(float(n[big] / max(len(U), 1)), 3),
                "shared_atoms": [[a, c] for a, c in ac.most_common(6)],
                "mean_containment_inside": round(float(Cn[np.ix_(mem, mem)][~np.eye(len(mem), dtype=bool)].mean()), 3) if len(mem) > 1 else None,
                "situations": sorted({codes[i].split("-")[0] for i in mem})})
ev = np.linalg.eigvalsh(J); ev = ev[ev > 0]; pr = float(ev.sum() ** 2 / (ev ** 2).sum())
summ = {"signals": len(CB), "families_C060": len(out), "families_size_ge2": sum(1 for f in out if f["size"] > 1),
        "signals_in_multi_families": sum(f["size"] for f in out if f["size"] > 1), "participation_ratio_jaccard": round(pr, 1),
        "pairs_C_ge_0.9": int(np.triu(Cn >= 0.9, 1).sum()), "pairs_C_ge_0.6": int(np.triu(Cn >= 0.6, 1).sum()),
        "share_of_signals_whose_parent_situation_spans_families": None}
# atom view: how many signals carry each HB15-like / edge atom
atom_cnt = collections.Counter(a for f in CB for a in set(atoms(f)))
summ["top_atoms"] = atom_cnt.most_common(15)
json.dump({"label": "descriptive, outcome-free", "summary": summ, "families": out,
           "pairs_top": sorted([{"a": codes[a], "b": codes[b], "containment": round(float(Cn[a, b]), 3), "jaccard": round(float(J[a, b]), 3)}
                                for a, b in zip(*np.nonzero(np.triu(Cn >= 0.9, 1)))], key=lambda x: -x["jaccard"])[:60]},
          open(os.path.join(H, "RESULT.json"), "w"), indent=1, ensure_ascii=False)
log("summary", json.dumps(summ, ensure_ascii=False))
for f in out[:15]:
    log(f["size"], f["union_fires"], f["largest"], f["largest_share_of_union"], f["shared_atoms"][:3], f["members"][:12])
