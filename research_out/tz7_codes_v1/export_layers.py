"""Atlas descriptor layers (descriptive only): suffix (full_suffix), body/wk (bar_body_wick), l5 (bar_line5), volume (vol_bucket)
next to the TZ code, on the same stitched 2003-2026 frame and 3-3 pivots as build.py. Adds to atlas.json:
  layers[name] = {cats, pos_share[type][pos][cat], pos_base[pos][cat]}
  pfull  = [p] bar full descriptor (code, suffix, body/wk, l5, volume) cells with n_all >= 20: [ci, si, bi, li, vi, n, LL, HL, HH, LH]
  pair   = p-1 → p (code + suffix) cells with n_all >= 30: [c1, s1, c0, s0, n, LL, HL, HH, LH]"""
import json
H = "/Users/sachoki/Desktop/sachoki-desktop/research_out/tz7_codes_v1"
src = open(f"{H}/build.py").read().split("# ── 1. every pivot")[0]
src = src.replace("swing_type_3 sw_db\"", "swing_type_3 sw_db, coalesce(full_suffix,'') sfx, coalesce(bar_body_wick,'') bw, coalesce(bar_line5,'') l5, coalesce(vol_bucket,'') vol\"")
assert "full_suffix" in src
exec(src)
m = ok7 & liq; NB = int(m.sum()); TY = ["LL", "HL", "HH", "LH"]
lab = [((swL == "LL") & m), ((swL == "HL") & m), ((swH == "HH") & m), ((swH == "LH") & m)]
A = json.load(open(f"{H}/atlas.json")); A["layers"] = {}
LAY = {"code": None, "suffix": "sfx", "body/wk": "bw", "l5": "l5", "volume": "vol"}
IDX = {}
for name, col in LAY.items():
    if col is None:
        cats = CODES; ix = code.astype(np.int64)
    else:
        v = X[col].fillna("").astype(str).replace("", "·").to_numpy(); vc = pd.Series(v[m]).value_counts(); cats = vc.index.tolist()
        ix = pd.Series(v).map({c_: i for i, c_ in enumerate(cats)}).fillna(-1).astype(np.int64).to_numpy()
    IDX[name] = ix; K = len(cats); ps, pb = [[None] * 7 for _ in TY], [None] * 7
    for j, k in enumerate(range(-3, 4)):
        s = ix if k == 0 else shift(ix, k, np.int64(-1)); good = m & (s >= 0)
        pb[j] = (np.bincount(s[good], minlength=K) / good.sum()).round(5).tolist()
        for t in range(4):
            g = lab[t] & (s >= 0); ps[t][j] = (np.bincount(s[g], minlength=K) / max(1, g.sum())).round(5).tolist()
    A["layers"][name] = {"cats": cats, "pos_share": ps, "pos_base": pb}; log("layer", name, K)
def cells(keys, minn):
    df = pd.DataFrame(keys); df["n"] = 1
    for t in range(4): df[TY[t]] = lab[t][m].astype(np.int32)
    g = df.groupby(list(range(len(keys.columns))) if False else list(keys.columns)).sum().reset_index()
    tot = len(df); g = g[g.n >= minn]; return g, round(float(g.n.sum() / tot * 100), 1)
P = pd.DataFrame({k: IDX[k][m] for k in ("code", "suffix", "body/wk", "l5", "volume")})
g, cov = cells(P, 20); A["pfull"] = g.values.astype(int).tolist(); A["pfull_cover_pct"] = cov; log("pfull cells", len(g), "cover", cov)
c1 = shift(IDX["code"], -1, np.int64(-1)); s1 = shift(IDX["suffix"], -1, np.int64(-1))
Q = pd.DataFrame({"c1": c1[m], "s1": s1[m], "c0": IDX["code"][m], "s0": IDX["suffix"][m]}); Q = Q[(Q.c1 >= 0) & (Q.s1 >= 0)]
lab_keep = [x[m][(c1[m] >= 0) & (s1[m] >= 0)] for x in lab]
df = Q.copy(); df["n"] = 1
for t in range(4): df[TY[t]] = lab_keep[t].astype(np.int32)
g = df.groupby(["c1", "s1", "c0", "s0"]).sum().reset_index(); cov2 = round(float(g[g.n >= 30].n.sum() / len(df) * 100), 1); g = g[g.n >= 30]
A["pair"] = g.values.astype(int).tolist(); A["pair_cover_pct"] = cov2; log("pair cells", len(g), "cover", cov2)
s = json.dumps(A, separators=(",", ":")); open(f"{H}/atlas.json", "w").write(s); log(f"atlas.json {len(s)/1e6:.2f} MB")
