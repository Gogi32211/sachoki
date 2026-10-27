"""Atlas: the whole seven bars described (descriptive only).
  pfull7[k]  = full descriptor (code, suffix, body/wk, l5, volume) at position p+k (k = -3..3), cells n_all >= 50 → [ci, si, bi, li, vi, n, LL, HL, HH, LH]
               (type counts are those of the centre bar p)
  seq3[layer][side] = 3-bar sequence of one layer on the descent (p-3, p-2, p-1) or the ascent (p+1, p+2, p+3), cells n_all >= 30 → [a, b, c, n, LL, HL, HH, LH]"""
import json
H = "/Users/sachoki/Desktop/sachoki-desktop/research_out/tz7_codes_v1"
src = open(f"{H}/build.py").read().split("# ── 1. every pivot")[0]
src = src.replace("swing_type_3 sw_db\"", "swing_type_3 sw_db, coalesce(full_suffix,'') sfx, coalesce(bar_body_wick,'') bw, coalesce(bar_line5,'') l5, coalesce(vol_bucket,'') vol\"")
exec(src)
A = json.load(open(f"{H}/atlas.json")); m = ok7 & liq; TY = ["LL", "HL", "HH", "LH"]
labs = np.stack([(swL == "LL"), (swL == "HL"), (swH == "HH"), (swH == "LH")], 1)[m].astype(np.int32)
IDX = {}
for name, col in {"code": None, "suffix": "sfx", "body/wk": "bw", "l5": "l5", "volume": "vol"}.items():
    if col is None: IDX[name] = code.astype(np.int64)
    else:
        cats = A["layers"][name]["cats"]; v = X[col].fillna("").astype(str).replace("", "·")
        IDX[name] = v.map({c_: i for i, c_ in enumerate(cats)}).fillna(-1).astype(np.int64).to_numpy()
SH = {(nm, k): (ix if k == 0 else shift(ix, k, np.int64(-1)))[m] for nm, ix in IDX.items() for k in range(-3, 4)}


def agg(cols, minn):
    K = np.stack(cols, 1); ok = (K >= 0).all(1); K, L_ = K[ok], labs[ok]
    df = pd.DataFrame(K); df["n"] = 1; df[TY] = L_
    g = df.groupby(list(range(K.shape[1]))).sum().reset_index(); cov = round(float(g.loc[g.n >= minn, "n"].sum() / len(df) * 100), 1)
    return g[g.n >= minn].values.astype(int).tolist(), cov


A["pfull7"], A["pfull7_cover"] = {}, {}
for k in range(-3, 4):
    rows, cov = agg([SH[(nm, k)] for nm in ("code", "suffix", "body/wk", "l5", "volume")], 50); A["pfull7"][str(k)] = rows; A["pfull7_cover"][str(k)] = cov
    log("pfull7", k, len(rows), cov)
A["seq3"], A["seq3_cover"] = {}, {}
for nm in IDX:
    A["seq3"][nm], A["seq3_cover"][nm] = {}, {}
    for side, ks in (("down", (-3, -2, -1)), ("up", (1, 2, 3))):
        rows, cov = agg([SH[(nm, k)] for k in ks], 30); A["seq3"][nm][side] = rows; A["seq3_cover"][nm][side] = cov; log("seq3", nm, side, len(rows), cov)
s = json.dumps(A, separators=(",", ":")); open(f"{H}/atlas.json", "w").write(s); log(f"atlas.json {len(s)/1e6:.2f} MB")
