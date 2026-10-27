"""Compact JSON for the TZ7 atlas page (all four pivot types). Reuses the stitched arrays from build.py."""
import json
H = "/Users/sachoki/Desktop/sachoki-desktop/research_out/tz7_codes_v1"
exec(open(f"{H}/build.py").read().split("# ── 1. every pivot")[0])
m = ok7 & liq; Wm = W[:, m]; eraM = era[m]; TY = ["LL", "HL", "HH", "LH"]
lab = np.select([swL[m] == "LL", swL[m] == "HL"], [0, 1], -1); labH = np.select([swH[m] == "HH", swH[m] == "LH"], [2, 3], -1)
NB = int(m.sum()); E3 = {"E1": 0, "E2": 1, "E3": 2}; ei = np.vectorize(E3.get)(eraM)
def counts(keys, nk):
    """per key: n_all, n per type (4), n_all per era (3), n_LL per era (3) → int matrix (nk, 11)"""
    M = np.zeros((nk, 11), np.int64); M[:, 0] = np.bincount(keys, minlength=nk)
    for t in range(4):
        sel = (lab == t) | (labH == t); M[:, 1 + t] = np.bincount(keys[sel], minlength=nk)
    for e in range(3):
        M[:, 5 + e] = np.bincount(keys[ei == e], minlength=nk); M[:, 8 + e] = np.bincount(keys[(ei == e) & (lab == 0)], minlength=nk)
    return M
out = {"codes": CODES, "types": TY, "meta": {"bars": int(n), "liquid": NB, "tickers": int(X.ticker.nunique()), "first": str(D.min()), "last": str(D.max()),
       "n_type": {t: int(((lab == i) | (labH == i)).sum()) for i, t in enumerate(TY)}}}
# position × code: [type][pos][code] = share among pivots of that type; base[pos][code]
out["pos_share"] = [[(np.bincount(Wm[j][(lab == t) | (labH == t)], minlength=NC) / max(1, ((lab == t) | (labH == t)).sum())).round(5).tolist() for j in range(7)] for t in range(4)]
out["pos_base"] = [(np.bincount(Wm[j], minlength=NC) / NB).round(5).tolist() for j in range(7)]
# T/Z order (128) counts
tzk = np.zeros(NB, np.int64)
for j in range(7): tzk = tzk * 2 + (Wm[j] >= 12)          # bit 1 = Z
out["tz_counts"] = counts(tzk, 128).tolist()
# full-code variants within each order, top 12 per (type, order)
key7 = key[m]; uk, inv = np.unique(key7, return_inverse=True); base7 = np.bincount(inv)
var = {}
for t in range(4):
    sel = (lab == t) | (labH == t); ck = np.bincount(inv[sel], minlength=len(uk))
    idx = np.flatnonzero(ck >= 3); df = pd.DataFrame({"i": idx, "c": ck[idx], "tz": tzk[np.unique(inv, return_index=True)[1]][idx]})
    df = df.sort_values(["tz", "c"], ascending=[True, False]).groupby("tz").head(12)
    var[TY[t]] = {int(tz_): [[int(r.i), int(r.c), int(base7[r.i])] for r in g.itertuples()] for tz_, g in df.groupby("tz")}
used = sorted({i for t in var.values() for rows in t.values() for i, _, _ in rows})
dg = np.zeros((7, len(used)), np.int64); kk = uk[used].copy()
for j in range(6, -1, -1): dg[j] = kk % NC; kk //= NC
remap = {u: x for x, u in enumerate(used)}; out["seq7"] = dg.T.tolist()
out["variants"] = {t: {str(tz_): [[remap[i], c_, b] for i, c_, b in rows] for tz_, rows in d.items()} for t, d in var.items()}
# left-4 and core-3 lookups (n_all ≥ 100)
k4 = ((Wm[0].astype(np.int64) * NC + Wm[1]) * NC + Wm[2]) * NC + Wm[3]; M4 = counts(k4, NC**4); keep = np.flatnonzero(M4[:, 0] >= 100)
out["left4"] = [[int(k)] + M4[k].tolist() for k in keep]
k3 = (Wm[2].astype(np.int64) * NC + Wm[3]) * NC + Wm[4]; M3 = counts(k3, NC**3); keep3 = np.flatnonzero(M3[:, 0] >= 100)
out["core3"] = [[int(k)] + M3[k].tolist() for k in keep3]
G = pd.read_csv(f"{H}/data/code_geometry.csv"); out["geometry"] = G.to_dict("records")
s = json.dumps(out, separators=(",", ":")); open(f"{H}/atlas.json", "w").write(s)
log(f"atlas.json {len(s)/1e6:.2f} MB · left4 rows {len(keep):,} (cover {M4[keep,0].sum()/NB*100:.1f} %) · core3 rows {len(keep3):,} · seq7 {len(used):,}")
