"""Atlas add-on: the L layer (WLNBB l_sig) and the combined L·vol token (effort / result) in sections 1, 5 and 7, for 1D or 1H.
  layers["L"], layers["L·vol"]             pos_share / pos_base (section 1)
  seq3[layer][down | into | up]            3-bar sequences p-3..p-1 · p-2..[p] (known at the close of p) · p+1..p+3, n >= 30 (section 7)
  pfull per position (dims + L)            written as <prefix>_pf_<k>.json, loaded lazily by the page (section 5); min n raised per
                                           position only if a file would exceed 14 MB (reported as pfull_min_n)
usage: python export_L.py 1D | 1H | 1W        (reads the windows parquet of that timeframe; descriptive only)"""
import os, sys, json, time
import numpy as np, duckdb
TF = sys.argv[1]; RO = "/Users/sachoki/Desktop/sachoki-desktop/research_out"
CFG = {"1D": dict(dir=f"{RO}/tz7_codes_v1", win=f"{RO}/tz7_codes_v1/data/windows/*.parquet", cats=f"{RO}/tz7_codes_v1/data/windows_cats.json", atlas="atlas.json", prefix="atlas"),
       "1H": dict(dir=f"{RO}/tz7_codes_1h_v1", win=f"{RO}/tz7_codes_1h_v1/data/windows/*.parquet", cats=f"{RO}/tz7_codes_1h_v1/data/cats.json", atlas="atlas_1h.json", prefix="atlas_1h"),
       "1W": dict(dir=f"{RO}/tz7_codes_1w_v1", win=f"{RO}/tz7_codes_1w_v1/data/windows/*.parquet", cats=f"{RO}/tz7_codes_1w_v1/data/cats.json", atlas="atlas_1w.json", prefix="atlas_1w")}[TF]
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
A = json.load(open(f"{CFG['dir']}/{CFG['atlas']}")); CJ = json.load(open(CFG["cats"])); RAW = CJ["cats"]; CODES = A["codes"]; POS = ["m3", "m2", "m1", "p0", "p1", "p2", "p3"]
FL = A["full_layers"]; FIELD_OF = {"code": "TZ", "suffix": "suffix", "body/wk": "body/wk", "l5": "l5", "volume": "volume", "hour": "hour", "L": "L"}
c = duckdb.connect(); c.execute("SET memory_limit='6GB'"); c.execute(f"SET temp_directory='{CFG['dir']}/data/duck_tmp'")
c.execute(f"CREATE VIEW W AS SELECT *, (low_lab=1)::INT LL, (low_lab=2)::INT HL, (high_lab=1)::INT HH, (high_lab=2)::INT LH FROM read_parquet('{CFG['win']}')")
col = lambda p, f: f'"f{p}_{f}"'

def lcats(layer): return CODES if layer == "code" else FL[FIELD_OF[layer]]["cats"]
def remap(layer):                          # raw window index → index in the layer's category list (by name), -1 if unknown / missing
    f = FIELD_OF[layer]; target = lcats(layer); r = np.full(256, -1, np.int64)
    for i, v in enumerate(RAW[f]):
        if v in target: r[i] = target.index(v)
    return r
# L·vol vocabulary: combos by frequency at [p]
lv = c.execute(f"SELECT {col('p0', 'L')}, {col('p0', 'volume')}, count(*) n FROM W GROUP BY 1, 2 ORDER BY n DESC").fetchall()
LVC = [f"{RAW['L'][a]}·{RAW['volume'][b]}" for a, b, _ in lv if a < 255 and b < 255]; LVI = {v: i for i, v in enumerate(LVC)}
def lv_index(a, b): return np.array([LVI.get(f"{RAW['L'][x]}·{RAW['volume'][y]}", -1) if x < 255 and y < 255 else -1 for x, y in zip(a, b)], np.int64)

def grp(dims):
    """dims = [(layer, pos)] → int array [idx per dim..., n, LL, HL, HH, LH] with unknowns dropped"""
    cols = []
    for layer, p in dims: cols += [col(p, "L"), col(p, "volume")] if layer == "L·vol" else [col(p, FIELD_OF[layer])]
    k = ", ".join(cols); r = c.execute(f"SELECT {k}, count(*), sum(LL), sum(HL), sum(HH), sum(LH) FROM W GROUP BY ALL").fetchnumpy()
    M = np.stack([np.asarray(v, np.int64) for v in r.values()], 1); out = []; j = 0
    for layer, p in dims:
        if layer == "L·vol": out.append(lv_index(M[:, j], M[:, j + 1])); j += 2
        else: out.append(np.where(M[:, j] < 255, remap(layer)[np.minimum(M[:, j], 255)], -1)); j += 1
    X = np.concatenate([np.stack(out, 1), M[:, j:]], 1); X = X[(X[:, :len(dims)] >= 0).all(1)]
    if len(X) and len(np.unique(X[:, :len(dims)], axis=0)) < len(X):            # merge rows that mapped onto the same cell
        import pandas as pd
        X = pd.DataFrame(X).groupby(list(range(len(dims)))).sum().reset_index().to_numpy(np.int64)
    return X

# section 1 layers
for layer, cats in (("L", lcats("L")), ("L·vol", LVC)):
    K = len(cats); ps, pb = [[None] * 7 for _ in range(4)], [None] * 7
    for j, p in enumerate(POS):
        g = grp([(layer, p)]); b = np.zeros(K); b[g[:, 0]] = g[:, 1]; pb[j] = (b / b.sum()).round(5).tolist()
        for t in range(4):
            s = np.zeros(K); s[g[:, 0]] = g[:, 2 + t]; ps[t][j] = (s / max(1, s.sum())).round(5).tolist()
    A["layers"][layer] = {"cats": cats, "pos_share": ps, "pos_base": pb}
log("layers L, L·vol", len(LVC))

# section 7 sequences, every layer, three windows
SEQ_LAYERS = [l for l in ("code", "suffix", "body/wk", "l5", "volume", "hour", "L", "L·vol") if l in A["layers"] or l in ("L", "L·vol")]
A["seq3"], A["seq3_cover"] = {}, {}
for layer in SEQ_LAYERS:
    A["seq3"][layer], A["seq3_cover"][layer] = {}, {}
    for side, ps_ in (("down", POS[:3]), ("into", POS[1:4]), ("up", POS[4:])):
        g = grp([(layer, p) for p in ps_]); tot = g[:, 3].sum(); g = g[g[:, 3] >= 30]
        A["seq3"][layer][side] = g.tolist(); A["seq3_cover"][layer][side] = round(float(g[:, 3].sum() / tot * 100), 1)
    log("seq3", layer, {s: len(v) for s, v in A["seq3"][layer].items()})

# section 5 full description + L, one file per position
DIMS = list(A.get("pfull_dims") or ["code", "suffix", "body/wk", "l5", "volume"]); DIMS = DIMS + ["L"] if "L" not in DIMS else DIMS
A["pfull_dims"] = DIMS; A["pfull_files"], A["pfull7_cover"], A["pfull_min_n"] = {}, {}, {}
for k, p in zip(range(-3, 4), POS):
    g = grp([(d, p) for d in DIMS]); tot = g[:, len(DIMS)].sum(); mn = 20 if k == 0 else 50
    while True:
        keep = g[g[:, len(DIMS)] >= mn]; s = json.dumps(keep.tolist(), separators=(",", ":"))
        if len(s) < 14e6: break
        mn = int(mn * 1.5)
    fn = f"{CFG['prefix']}_pf_{k}.json"; open(f"{CFG['dir']}/{fn}", "w").write(s)
    A["pfull_files"][str(k)] = fn; A["pfull7_cover"][str(k)] = round(float(keep[:, len(DIMS)].sum() / tot * 100), 1); A["pfull_min_n"][str(k)] = mn
    log("pfull", k, len(keep), "min n", mn, "cover", A["pfull7_cover"][str(k)], f"{len(s)/1e6:.1f} MB")
A["pfull"] = []; A["pfull7"] = {}; A.pop("pfull7_files", None); A["pfull_cover_pct"] = A["pfull7_cover"]["0"]
s = json.dumps(A, separators=(",", ":"), ensure_ascii=False); open(f"{CFG['dir']}/{CFG['atlas']}", "w").write(s); log(f"{CFG['atlas']} {len(s)/1e6:.2f} MB")
