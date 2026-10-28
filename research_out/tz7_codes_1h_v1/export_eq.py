"""Atlas add-on: equal pivots. The app counts a low equal to the previous pivot low as LL and a high equal to the previous pivot high as LH;
on 1H 85-98 % of the 'LL' after L2 / L4 runs are such equal lows (L-layer review 2026-10-28). This appends [LL_eq, LH_eq] to every cell row of
  section 2  tz_counts (+ seq7_eq aligned with seq7, for the variants)   section 3 left4   section 4 core3   section 5 pfull files
  section 6  pair                                                         section 7 seq3 (every layer, down / into / up)
so the page can show strict LL = LL − LL_eq, strict LH = LH − LH_eq and the EQ share. Only windows with an equal pivot are aggregated
(a few % of all), keyed exactly like the published rows (categories mapped by name). Checks: LL_eq ≤ LL and LH_eq ≤ LH in every row.
usage: python export_eq.py 1D | 1H | 1W [--clip]   (descriptive only; needs low_eq / high_eq in the windows parquet)
--clip: when the windows were rebuilt from a DB that has drifted slightly since the atlas export (1D: rows revised / removed), an
        eq count above its row's type count is clipped to that count instead of aborting; the clipped rows are listed in eq_meta."""
import sys, json, time
import numpy as np, pandas as pd, duckdb
TF = sys.argv[1]; CLIP = "--clip" in sys.argv; RO = "/Users/sachoki/Desktop/sachoki-desktop/research_out"
CFG = {"1D": dict(dir=f"{RO}/tz7_codes_v1", win=f"{RO}/tz7_codes_v1/data/windows/*.parquet", cats=f"{RO}/tz7_codes_v1/data/windows_cats.json", atlas="atlas.json"),
       "1H": dict(dir=f"{RO}/tz7_codes_1h_v1", win=f"{RO}/tz7_codes_1h_v1/data/windows/*.parquet", cats=f"{RO}/tz7_codes_1h_v1/data/cats.json", atlas="atlas_1h.json"),
       "1W": dict(dir=f"{RO}/tz7_codes_1w_v1", win=f"{RO}/tz7_codes_1w_v1/data/windows/*.parquet", cats=f"{RO}/tz7_codes_1w_v1/data/cats.json", atlas="atlas_1w.json")}[TF]
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
A = json.load(open(f"{CFG['dir']}/{CFG['atlas']}"))
if "eq_meta" in A: raise SystemExit("atlas already carries eq columns — re-run export_L.py first")
RAW = json.load(open(CFG["cats"]))["cats"]; CODES = A["codes"]; NC = len(CODES)
POS = ["m3", "m2", "m1", "p0", "p1", "p2", "p3"]; FL = A["full_layers"]
FIELD_OF = {"code": "TZ", "suffix": "suffix", "body/wk": "body/wk", "l5": "l5", "volume": "volume", "hour": "hour", "L": "L"}
c = duckdb.connect(); c.execute("SET memory_limit='3GB'")
c.execute(f"""CREATE TABLE EQ AS SELECT * EXCLUDE (low_eq, high_eq), (low_lab = 1 AND low_eq)::INT LE, (high_lab = 2 AND high_eq)::INT HE
              FROM read_parquet('{CFG['win']}') WHERE (low_lab = 1 AND low_eq) OR (high_lab = 2 AND high_eq)""")
NE = c.execute("SELECT sum(LE), sum(HE) FROM EQ").fetchone(); log("equal LL", NE[0], "equal LH", NE[1], "of LL", A["meta"]["n_type"]["LL"], "LH", A["meta"]["n_type"]["LH"])
col = lambda p, f: f'"f{p}_{f}"'
LVC = A["layers"].get("L·vol", {}).get("cats", []); LVI = {v: i for i, v in enumerate(LVC)}

def remap(layer):                                   # raw window index → index in the published category list (by name), -1 unknown / missing
    f = FIELD_OF[layer]; target = CODES if layer == "code" else FL[f]["cats"]; r = np.full(256, -1, np.int64)
    for i, v in enumerate(RAW[f]):
        if v in target: r[i] = target.index(v)
    return r

def geq(dims):
    """dims = [(layer, pos)] → DataFrame [k0.., LE, HE] in published indices, unknowns dropped, merged"""
    cols = []
    for layer, p in dims: cols += [col(p, "L"), col(p, "volume")] if layer == "L·vol" else [col(p, FIELD_OF[layer])]
    r = c.execute(f"SELECT {', '.join(cols)}, sum(LE), sum(HE) FROM EQ GROUP BY ALL").fetchnumpy()
    M = np.stack([np.asarray(v, np.int64) for v in r.values()], 1); out = []; j = 0
    for layer, p in dims:
        if layer == "L·vol":
            a, b = M[:, j], M[:, j + 1]
            out.append(np.array([LVI.get(f"{RAW['L'][x]}·{RAW['volume'][y]}", -1) if x < 255 and y < 255 else -1 for x, y in zip(a, b)], np.int64)); j += 2
        else: out.append(np.where(M[:, j] < 255, remap(layer)[np.minimum(M[:, j], 255)], -1)); j += 1
    D = pd.DataFrame(np.stack(out, 1)); D["LE"], D["HE"] = M[:, j], M[:, j + 1]
    D = D[(D.iloc[:, :len(dims)] >= 0).all(1)]
    return D.groupby(list(range(len(dims)))).sum().reset_index()

BAD = []
def attach(rows, kd, D, name, ill, ilh):
    """append [LE, HE] to every row (key = first kd values); D keyed the same way"""
    lut = {tuple(k): (le, he) for *k, le, he in D.itertuples(index=False, name=None)}; hit = 0; seen = 0
    for r in rows:
        le, he = lut.get(tuple(r[:kd]), (0, 0)); r += [int(le), int(he)]; hit += le + he > 0; seen += le + he
        if le > r[ill] or he > r[ilh]:
            BAD.append((name, r[:kd], le, r[ill], he, r[ilh]))
            if CLIP: r[-2], r[-1] = min(le, r[ill]), min(he, r[ilh])
    tot = int(D.LE.sum() + D.HE.sum()); log(name, "rows", len(rows), "with eq", hit, "eq covered", f"{seen / max(1, tot) * 100:.1f} %")

def key_codes(D, n):                                 # code-index columns 0..n-1 → base-NC key (as left4 / core3)
    return sum(D[j].astype(np.int64) * NC ** (n - 1 - j) for j in range(n))

# section 2: T/Z order grid (rows indexed by key) + seq7 (variants)
D = geq([("code", p) for p in POS]); tzk = sum((D[j] >= 12).astype(np.int64) * 2 ** (6 - j) for j in range(7))
g = pd.DataFrame({"k": tzk, "LE": D.LE, "HE": D.HE}).groupby("k").sum()
for k, r in enumerate(A["tz_counts"]):
    le, he = (int(g.LE.get(k, 0)), int(g.HE.get(k, 0))); r += [le, he]
    if le > r[1] or he > r[4]:
        BAD.append(("tz_counts", k, le, r[1], he, r[4]))
        if CLIP: r[-2], r[-1] = min(le, r[1]), min(he, r[4])
lut7 = {tuple(k): (le, he) for *k, le, he in D.itertuples(index=False, name=None)}
A["seq7_eq"] = [list(map(int, lut7.get(tuple(s), (0, 0)))) for s in A["seq7"]]; log("tz_counts + seq7_eq", len(A["seq7_eq"]))
# sections 3 / 4: left-4 and core-3 code keys
for name, ps in (("left4", POS[:4]), ("core3", POS[2:5])):
    D = geq([("code", p) for p in ps]); K = pd.DataFrame({"k": key_codes(D, len(ps)), "LE": D.LE, "HE": D.HE}).groupby("k").sum().reset_index()
    attach(A[name], 1, K, name, 2, 5)
# section 6: p-1 → [p] code + suffix
attach(A["pair"], 4, geq([("code", "m1"), ("suffix", "m1"), ("code", "p0"), ("suffix", "p0")]), "pair", 5, 8)
# section 7: 3-bar sequences, every layer
for layer, sides in A["seq3"].items():
    for side, rows in sides.items():
        ps = {"down": POS[:3], "into": POS[1:4], "up": POS[4:]}[side]
        attach(rows, 3, geq([(layer, p) for p in ps]), f"seq3 {layer} {side}", 4, 7)
# section 5: full description per position (one file each)
DIMS = A["pfull_dims"]; nd = len(DIMS); PF = {}
for k, fn in A["pfull_files"].items():
    rows = json.load(open(f"{CFG['dir']}/{fn}")); p = POS[int(k) + 3]
    attach(rows, nd, geq([(d, p) for d in DIMS]), f"pfull {k}", nd + 1, nd + 4); PF[fn] = rows
if BAD and CLIP: log(f"clipped {len(BAD)} rows", BAD[:10])
elif BAD: raise SystemExit(f"eq > type count in {len(BAD)} rows, first {BAD[:5]} — nothing written")
for fn, rows in PF.items(): open(f"{CFG['dir']}/{fn}", "w").write(json.dumps(rows, separators=(",", ":")))
A["eq_meta"] = {"LL_eq": int(NE[0]), "LH_eq": int(NE[1]), "row_tail": "[…, LL_eq, LH_eq] appended to tz_counts, left4, core3, pair, seq3, pfull rows; seq7_eq aligned with seq7",
                "rule": "equal = the pivot price equals the previous pivot of that side (app: counted as LL / LH)",
                "clipped_rows": [list(map(str, b)) for b in BAD]}
s = json.dumps(A, separators=(",", ":"), ensure_ascii=False); open(f"{CFG['dir']}/{CFG['atlas']}", "w").write(s); log(f"{CFG['atlas']} {len(s)/1e6:.2f} MB")
