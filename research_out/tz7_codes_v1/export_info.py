"""Atlas diagnostics (descriptive only): (a) similarity sample with LL, HL and ordinary windows (60k each, 56 bytes);
(b) layer information audit on that sample — LL vs ordinary and LL vs HL AUC (HistGradientBoosting, 2-fold, categorical) for single
layers, cumulative stacks, leave-one-out, by availability (PRE / THRU [p] / THRU p+1 / FULL); (c) JS divergence LL vs HL and HH vs LH
per layer and position on the FULL data (from atlas.json full_layers)."""
import json, base64
H = "/Users/sachoki/Desktop/sachoki-desktop/research_out/tz7_codes_v1"
src = open(f"{H}/export_full.py").read()
head = src.split("# 1. full pivot table")[0]
exec(head)                                                          # build frame + FIELDS / CATS / IX / SH (same as export_full)
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score
rng2 = np.random.default_rng(20261029); m = ok7 & liq
iLL, iHL, iB = (np.flatnonzero(m & x) for x in (labs[0], labs[1], np.ones(n, bool)))
S = {k: np.sort(rng2.choice(v, 60000, replace=False)) for k, v in (("LL", iLL), ("HL", iHL), ("B", iB))}
def pack(ix): return np.stack([SH[(f, k)][ix] for k in range(-3, 4) for f in FN], 1).astype(np.uint8)
P = {k: pack(v) for k, v in S.items()}
buf = np.concatenate([P["LL"], P["HL"], P["B"]]).tobytes(); open(f"{H}/sample.txt", "w").write(base64.b64encode(buf).decode())
A = json.load(open(f"{H}/atlas.json"))
A["sample_meta"] = {"fields": FN, "n_ll": 60000, "n_hl": 60000, "n_base": 60000, "row_bytes": 56, "ll_total": int(len(iLL)), "hl_total": int(len(iHL)), "base_total": int(len(iB)),
                    "ll_ticker": tk[S["LL"]].tolist(), "ll_date": D[S["LL"]].tolist(), "hl_ticker": tk[S["HL"]].tolist(), "hl_date": D[S["HL"]].tolist()}
log("sample written", len(buf))

NF = len(FN); AV = {"PRE": [-3, -2, -1], "THRU_p": [-3, -2, -1, 0], "THRU_p1": [-3, -2, -1, 0, 1], "FULL": list(range(-3, 4))}
def cols(layers, ks): return [(k + 3) * NF + FN.index(f) for k in ks for f in layers]
def auc(Xa, Xb, cl):
    Xm = np.concatenate([Xa[:, cl], Xb[:, cl]]).astype(float); Xm[Xm == 255] = np.nan; y = np.r_[np.ones(len(Xa)), np.zeros(len(Xb))]
    idx = np.random.default_rng(7).permutation(len(y)); half = len(y) // 2; out = []
    for tr, te in ((idx[:half], idx[half:]), (idx[half:], idx[:half])):
        mdl = HistGradientBoostingClassifier(max_iter=200, learning_rate=0.1, categorical_features=list(range(len(cl))), random_state=0)
        mdl.fit(Xm[tr], y[tr]); out.append(roc_auc_score(y[te], mdl.predict_proba(Xm[te])[:, 1]))
    return round(float(np.mean(out)), 4)
INFO = {}
for pair, (a, b) in (("LL_vs_ordinary", ("LL", "B")), ("LL_vs_HL", ("LL", "HL"))):
    r = {"availability_all_layers": {av: auc(P[a], P[b], cols(FN, ks)) for av, ks in AV.items()}}
    ks = AV["THRU_p"]
    r["single_layer_thru_p"] = {f: auc(P[a], P[b], cols([f], ks)) for f in FN}
    full = auc(P[a], P[b], cols(FN, ks)); r["all_thru_p"] = full
    r["leave_one_out_drop_thru_p"] = {f: round(full - auc(P[a], P[b], cols([g for g in FN if g != f], ks)), 4) for f in FN}
    order = ["TZ", "suffix", "l5", "RSI", "gap/rng", "body/wk", "volume", "L"]
    r["cumulative_thru_p"] = [[" + ".join(order[:i + 1]), auc(P[a], P[b], cols(order[:i + 1], ks))] for i in range(len(order))]
    INFO[pair] = r; log(pair, json.dumps(r))
# JS divergence on the full data, per layer × position, LL vs HL and HH vs LH
def js(p, q):
    p, q = np.asarray(p) + 1e-12, np.asarray(q) + 1e-12; p, q = p / p.sum(), q / q.sum(); mm = (p + q) / 2
    return float(0.5 * (p * np.log2(p / mm)).sum() + 0.5 * (q * np.log2(q / mm)).sum())
INFO["js_LL_HL"] = {f: [round(js(A["full_layers"][f]["comp"][0][j], A["full_layers"][f]["comp"][1][j]), 4) for j in range(7)] for f in FN}
INFO["js_HH_LH"] = {f: [round(js(A["full_layers"][f]["comp"][2][j], A["full_layers"][f]["comp"][3][j]), 4) for j in range(7)] for f in FN}
A["info"] = INFO
s = json.dumps(A, separators=(",", ":")); open(f"{H}/atlas.json", "w").write(s); json.dump(INFO, open(f"{H}/layer_info.json", "w"), indent=1)
log(f"atlas.json {len(s)/1e6:.2f} MB · sample.txt {len(buf)*4/3/1e6:.2f} MB")
print(json.dumps({k: INFO[k] for k in ("js_LL_HL",)}, indent=0)[:1500])
