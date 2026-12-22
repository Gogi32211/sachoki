"""M=90 settlement rung: I(90) = R(V90 -> V120) for 2026-08-24 (copy of massive_settlement_m60_eval.py, vintages shifted)."""
import gzip, json, hashlib, numpy as np
V = "/Users/sachoki/MASSIVE_DATA/settlement_vintages/"
LO, UP = "2026-08-24__V90__20261122T000532Z", "2026-08-24__V120__20261222T052311Z"
B = "/Users/sachoki/Desktop/sachoki-desktop/backend/"
out = {}
pay = {}
for tag, vid in (("V90", LO), ("V120", UP)):
    meta = json.load(open(V + vid + "/vintage.json")); raw = open(V + vid + "/2026-08-24.json.gz", "rb").read(); un = gzip.decompress(raw)
    out[tag] = {"vintage_id": vid, "manifest_payload_digest": meta["payload_digest"], "sha256_gz": hashlib.sha256(raw).hexdigest(), "sha256_uncompressed": hashlib.sha256(un).hexdigest(),
                "rows": meta["rows"], "truncated": meta["truncated"], "observed": meta["observed"], "unobserved": meta["unobserved"]}
    out[tag]["digest_match"] = meta["payload_digest"] in (out[tag]["sha256_gz"], out[tag]["sha256_uncompressed"])
    pay[tag] = json.loads(un)
out["byte_identical_uncompressed"] = out["V90"]["sha256_uncompressed"] == out["V120"]["sha256_uncompressed"]
P0, P1 = pay["V90"], pay["V120"]
out["CONTRACT"] = {"top_level_schema_same": sorted(P0) == sorted(P1), "adjusted_true": P0["adjusted"] is True and P1["adjusted"] is True,
                   "source_same": P0["source"] == P1["source"], "session_same": P0["session"] == P1["session"] == "2026-08-24",
                   "securities_set_same": sorted(P0["securities"]) == sorted(P1["securities"]),
                   "massive_ticker_same": all(P0["securities"][s].get("massive_ticker") == P1["securities"][s].get("massive_ticker") for s in P0["securities"]),
                   "per_security_schema_same": all(sorted(P0["securities"][s]) == sorted(P1["securities"][s]) for s in P0["securities"])}
L = json.load(open(B + "MASSIVE_TICKER_LINEAGE_V6.json"))["securities"]
coh_blob = open(B + "massive_new_family_runtime/FORWARD_COHORT_476_security_key_v1.txt", "rb").read()
assert hashlib.sha256(coh_blob).hexdigest()[:16] == "2d1ec872dcf74df4"; coh = set(x for x in coh_blob.decode().split("\n") if x)
def key(s):
    return hashlib.sha256(("CIK=" + s["cik"].zfill(10) + "|SCFIGI=" + (s.get("share_class_figi") or "__NO_SHARE_CLASS_FIGI__")).encode()).hexdigest()
tk2k = {s["current_ticker"]: key(s) for s in L}
mapped = {t: k for t, k in tk2k.items() if k in coh}
out["mapping"] = {"lineage_securities": len(tk2k), "distinct_keys": len(set(tk2k.values())), "in_cohort_tickers": len(mapped), "in_cohort_keys": len(set(mapped.values())),
                  "payload_tickers_not_in_lineage": sorted(set(P0["securities"]) - set(tk2k))}
def bars(P, tickers):
    d = {}
    for t in tickers:
        for b in P["securities"].get(t, {}).get("results", []) or []:
            d[(tk2k[t], b["t"])] = (b["o"], b["h"], b["l"], b["c"], b["v"])
    return d
def R(tickers):
    a, b = bars(P0, tickers), bars(P1, tickers); ka, kb = set(a), set(b); U = ka | kb; C = ka & kb; sd = ka ^ kb
    ch = [k for k in C if a[k] != b[k]]
    rel = np.array([abs(b[k][3] - a[k][3]) / abs(a[k][3]) for k in C if a[k][3] != 0 and np.isfinite(a[k][3]) and np.isfinite(b[k][3])])
    p95 = float(np.percentile(rel, 95)) if len(rel) else float("nan")   # numpy 'linear' = Hyndman-Fan type 7
    sec_changed = len({k[0] for k in ch} | {k[0] for k in sd})
    return {"minute_key_revision_rate": len(sd) / len(U), "common_bar_OHLCV_revision_rate": len(ch) / len(C), "p95_relative_close_revision": p95,
            "support": {"minute_keys_union": len(U), "symmetric_difference": len(sd), "added": len(kb - ka), "removed": len(ka - kb), "common": len(C), "changed": len(ch),
                        "securities_changed": sec_changed, "rel_close_max": float(rel.max()) if len(rel) else None, "rel_close_median": float(np.median(rel)) if len(rel) else None}}
out["I_M90_frozen_476"] = R(list(mapped)); out["I_M90_raw_503_report_only"] = R([t for t in P0["securities"] if t in tk2k])
r = out["I_M90_frozen_476"]
out["PASS_RULE_exact_zero"] = all(r[k] == 0 for k in ("minute_key_revision_rate", "common_bar_OHLCV_revision_rate", "p95_relative_close_revision"))
print(json.dumps(out, indent=1))
json.dump(out, open("/private/tmp/claude-501/s/420242305870/scratchpad/m90_out.json", "w"), indent=1)
