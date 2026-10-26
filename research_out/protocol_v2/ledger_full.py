"""Full historical ledger (Protocol v2, review point 5): research_out/*/spec.json + MASSIVE_DATA/*/SEAL.json + backend/*.json
seal/spec files. Families are de-duplicated (the same family appears in several files: ESTIMAND / SPEC / EXPOSED / RESULT;
superseded copies dropped). Families with k > 100 are SEARCH families (exploratory mining, multiplicity handled inside them);
the rest are CONFIRMATORY. Writes LEDGER_FREEZE.json with the frozen counts used by the next seals."""
import os, re, json, glob, hashlib, datetime
RO = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); BE = os.path.join(os.path.dirname(RO), "backend")
sys_path = os.path.join(RO, "protocol_v2"); import sys; sys.path.insert(0, sys_path)
fam = {}


def add(key, k, src, kind_hint=None):
    if k is None: return
    k = int(k)
    if key not in fam or fam[key]["k"] < k:
        fam[key] = {"k": k, "src": src}


L = json.load(open(f"{RO}/protocol_v2/ledger.json"))
for r in L:
    add(f"RO:{r['name']}", r["k"] if r["k"] is not None else (r["n_verdicts"] or 1), f"research_out/{r['dir']}")
for p in glob.glob("/Users/sachoki/MASSIVE_DATA/*/SEAL.json"):
    j = json.load(open(p)); d = os.path.basename(os.path.dirname(p))
    k = j.get("k")
    if k is None:
        try: k = json.load(open(os.path.join(os.path.dirname(p), "SEARCH_REGISTRY.json"))).get("multiplicity", {}).get("k")
        except Exception: k = None
    add(f"MD:{d}", k if k is not None else 1, f"MASSIVE_DATA/{d}")


def kfind(j, depth=0):
    if depth > 3 or not isinstance(j, dict): return None
    for key in ("k", "K", "n_hypotheses", "k_total", "family_k"):
        if key in j and isinstance(j[key], (int, float)): return int(j[key])
    for key in ("multiplicity", "tests", "gates", "family"):
        if isinstance(j.get(key), dict):
            r = kfind(j[key], depth + 1)
            if r: return r
    return None


for p in glob.glob(f"{BE}/*.json"):
    b = os.path.basename(p)
    if ".superseded." in b: continue
    try: j = json.load(open(p))
    except Exception: continue
    k = kfind(j) if isinstance(j, dict) else None
    if not k: continue
    stem = re.sub(r"_(CAPABILITY_RESULT|CAPABILITY_RANK_V2_RESULT|CAPABILITY_RANK_V2|ESTIMAND|HISTORICAL_EXPOSED|HISTORICAL_SPEC|HISTORICAL_V2_EXPOSED|CLAIM_ORDER_V2|CAPABILITY_Q50|CAPABILITY_SPEC|SEALED_HISTORICAL)(_V\d+)?\.json$", "", b)
    stem = re.sub(r"\.json$", "", stem); stem = re.sub(r"_V\d+$", "", stem)
    add(f"BE:{stem}", k, f"backend/{b}")
# one search family = one signal prefix (T1/T3/T5/T9) with one k: the ESTIMAND / CLAIM_ORDER / PRE_Y_GATES / ENGINE_STATE / NULL_*
# files of the same search are the same hypotheses seen from different stages
dd = {}
for key, v in fam.items():
    if v["k"] > 100:
        m = re.match(r"BE:(T\d+)", key); ck = f"{m.group(1) if m else key}|k{v['k']}"
        dd.setdefault(ck, {"k": v["k"], "src": []})["src"].append(v["src"])
    else:
        dd[key] = v
fam = dd
search = {k: v for k, v in fam.items() if v["k"] > 100}; conf = {k: v for k, v in fam.items() if v["k"] <= 100}
F = {"frozen_at": datetime.datetime.now().isoformat(timespec="seconds"),
     "CONFIRMATORY_LEDGER_K": sum(v["k"] for v in conf.values()), "n_confirmatory_families": len(conf),
     "SEARCH_LEDGER_K": sum(v["k"] for v in search.values()), "n_search_families": len(search),
     "GLOBAL_LEDGER_K": sum(v["k"] for v in fam.values()),
     "note": "families with k > 100 are exploratory search families whose multiplicity is handled inside them (placebo / funnel / FDR); "
             "the confirmatory count is the one a new sealed claim is read against; the global count is printed as the extreme bound. "
             "Studies run before seals existed (2026-06 … 2026-08 exploratory scans, the _TZ packages, Combo Lab v1) are not countable and are not included.",
     "search_families": search, "confirmatory_families": conf}
F["sha256_16"] = hashlib.sha256(json.dumps({k: F[k] for k in ("CONFIRMATORY_LEDGER_K", "SEARCH_LEDGER_K", "GLOBAL_LEDGER_K")}, sort_keys=True).encode()).hexdigest()[:16]
json.dump(F, open(f"{RO}/protocol_v2/LEDGER_FREEZE.json", "w"), indent=1)
print({k: F[k] for k in ("CONFIRMATORY_LEDGER_K", "n_confirmatory_families", "SEARCH_LEDGER_K", "n_search_families", "GLOBAL_LEDGER_K", "sha256_16")})
print("search families:", {k: v["k"] for k, v in search.items()})
