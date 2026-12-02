"""TZ_ARROWS_TF copy of tz_arrows_v2/classify.py — BATCH_RULE.md decision unchanged. usage: classify_tf.py <1w|1m> [CODE …] → <tf>/decisions.json"""
import os, sys, json
H = os.path.join(os.path.dirname(os.path.abspath(__file__)), sys.argv.pop(1))   # TZ_ARROWS_TF: <1w|1m> folder; rule unchanged
def side_stats(R, s):
    e = R["real"]["eras"]; y = R["real"].get("years", {}).get(s, {})
    E1, E2 = e["1"][s], e["2"][s]
    yrs = [v for k, v in y.items() if int(k) >= 2013]
    return E1, E2, yrs
def decide(code):
    tag = "auto"; R = json.load(open(f"{H}/RESULT_{code}_auto.json"))
    if R["threshold"] is None:
        f = f"{H}/RESULT_{code}_forced.json"
        if not os.path.exists(f): return {"tag": None, "sides": {}, "note": "selection failed, no forced run"}
        R = json.load(open(f)); tag = "forced"
    out = {"tag": tag, "threshold": R["threshold"], "selected": R["selected_atoms"], "selected_shuffled": R["selected_atoms_shuffled"],
           "n_families": R["real"]["n_families"], "sides": {}}
    for s, sg in (("up", 1), ("dn", -1)):
        E1, E2, yrs = side_stats(R, s); d = {"E1": E1 and {k: E1[k] for k in ("n", "d_mean", "d_median", "liquid_d_mean", "win", "win_none")},
                                             "E2": E2 and {k: E2[k] for k in ("n", "d_mean", "d_median", "liquid_d_mean", "win", "win_none")},
                                             "years_ok": sum(sg * v > 0 for v in yrs), "years_n": len(yrs),
                                             "share_E2": R["real"]["eras"]["2"]["share"][s]}
        ok = lambda E: E is not None and E["n"] >= 300 and sg * E["d_mean"] >= 0.19 and sg * E["d_median"] > 0 and sg * E["liquid_d_mean"] > 0
        if tag == "auto" and ok(E1) and ok(E2) and d["years_ok"] >= 9: st = "passed"
        else:
            pooled = None
            if E1 is not None and E2 is not None: pooled = (E1["d_mean"] * E1["n"] + E2["d_mean"] * E2["n"]) / (E1["n"] + E2["n"])
            elif E2 is not None: pooled = E2["d_mean"]
            st = "exploratory" if (E2 is not None and E2["n"] >= 100 and sg * E2["d_mean"] > 0 and sg * E2["d_median"] > 0 and pooled is not None and sg * pooled > 0) else "none"
            if st == "none":                                    # WEAK display tier (BATCH_RULE.md addendum 2026-12-02 13:45)
                Es = [E for E in (E1, E2) if E is not None]; nn = sum(E["n"] for E in Es)
                pm = sum(E["d_mean"] * E["n"] for E in Es) / nn if nn else None
                if nn >= 100 and sg * pm > 0 and any(sg * E["d_median"] > 0 for E in Es): st = "weak"
        d["status"] = st; out["sides"][s] = d
    return out
codes = sys.argv[1:] or sorted({f.split("_")[1] for f in os.listdir(H) if f.startswith("RESULT_") and f.endswith("_auto.json")})
D = json.load(open(f"{H}/decisions.json")) if os.path.exists(f"{H}/decisions.json") else {}
for c in codes:
    D[c] = decide(c); print(c, D[c]["tag"], {s: v["status"] for s, v in D[c]["sides"].items()})
json.dump(D, open(f"{H}/decisions.json", "w"), indent=1, ensure_ascii=False)
