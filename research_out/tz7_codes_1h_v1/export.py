"""TZ7_CODES_1H_V1 export — atlas_1h.json + sample_1h.txt (same schema as the 1D atlas.json / sample.txt, plus the 'hour' field)
and the download tables, aggregated out of core with DuckDB over data/windows/*.parquet (written by build.py). Descriptive only.
  data/pivots_7x9.parquet   every liquid 1H pivot (LL / HL / HH / LH), 7 bars × 9 fields as text, ticker / ts (UTC) / ts_et
  data/catalog_seq7.parquet every distinct 7-code sequence: n_all, n_LL / HL / HH / LH, by era
  RESULT.json               counts, top left-4 by P(LL), era rank-correlation, layer information audit (also in atlas_1h.json 'info')"""
import os, json, time, base64
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data"; WG = f"{OUT}/windows/*.parquet"
if os.environ.get("TEST"): H = OUT = os.environ["TEST"]; WG = f"{OUT}/part_*.parquet"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
CJ = json.load(open(f"{OUT}/cats.json")); FN = CJ["fields"]; RAW = CJ["cats"]; CODES = CJ["codes"]; NC = len(CODES); POS = CJ["positions"]
META = json.load(open(f"{OUT}/meta.json")); TY = ["LL", "HL", "HH", "LH"]
c = duckdb.connect(); c.execute("SET memory_limit='7GB'"); c.execute(f"SET temp_directory='{OUT}/duck_tmp'"); c.execute("SET preserve_insertion_order=false")
c.execute(f"CREATE VIEW W AS SELECT *, (low_lab=1)::INT LL, (low_lab=2)::INT HL, (high_lab=1)::INT HH, (high_lab=2)::INT LH FROM read_parquet('{WG}')")
col = lambda pos, f: f'"f{pos}_{f}"'
NB = c.execute("SELECT count(*) FROM W").fetchone()[0]; log("windows", NB)
NT = dict(zip(TY, c.execute("SELECT sum(LL), sum(HL), sum(HH), sum(LH) FROM W").fetchone()))

# ── category order: frequency at [p] on liquid windows (TZ in the 'code' layer keeps the CODES order) ──
FQ, REM = {}, {}
for f in FN:
    cnt = dict(c.execute(f"SELECT {col('p0', f)} v, count(*) FROM W GROUP BY 1").fetchall())
    seen = [i for i in range(len(RAW[f])) if cnt.get(i, 0) > 0]; seen.sort(key=lambda i: -cnt[i])
    FQ[f] = [RAW[f][i] for i in seen]; r = np.full(256, 255, np.int64); r[seen] = np.arange(len(seen)); REM[f] = r
LAYER_FIELD = {"code": "TZ", "suffix": "suffix", "body/wk": "body/wk", "l5": "l5", "volume": "volume", "hour": "hour"}
def lrem(layer): return np.arange(256) if layer == "code" else REM[LAYER_FIELD[layer]]
def lcats(layer): return CODES if layer == "code" else FQ[LAYER_FIELD[layer]]

def grp(cols, extra="", having=""):
    """counts by the given columns → int array [cols..., n, LL, HL, HH, LH]"""
    k = ", ".join(cols); r = c.execute(f"SELECT {k}, count(*) n, sum(LL), sum(HL), sum(HH), sum(LH) FROM W {extra} GROUP BY {k} {having}").fetchnumpy()
    return np.stack([np.asarray(v, np.int64) for v in r.values()], 1) if len(next(iter(r.values()))) else np.zeros((0, len(cols) + 5), np.int64)

A = {"tf": "1H", "codes": CODES, "types": TY}
A["meta"] = {"bars": META["bars"], "liquid": NB, "tickers": int(c.execute("SELECT count(DISTINCT ticker) FROM W").fetchone()[0]), "first": META["first"], "last": META["last"],
             "n_type": NT}

# ── per position composition, every field (full_layers) + the 'layers' view ──
A["full_layers"], A["layers"] = {}, {}
comp_cache = {}
for f in FN:
    K = len(FQ[f]); comp, base, trans = [[None] * 7 for _ in TY], [None] * 7, [[None] * 6 for _ in TY]
    for j, p in enumerate(POS):
        g = grp([col(p, f)]); g = g[g[:, 0] < 255]; comp_cache[(f, j)] = g
        idx = REM[f][g[:, 0]]; b = np.zeros(K); b[idx] = g[:, 1]; base[j] = (b / b.sum()).round(5).tolist()
        for t in range(4):
            s = np.zeros(K); s[idx] = g[:, 2 + t]; comp[t][j] = (s / max(1, s.sum())).round(5).tolist()
    for j in range(6):
        g = grp([col(POS[j], f), col(POS[j + 1], f)]); g = g[(g[:, 0] < 255) & (g[:, 1] < 255)]
        a_, b_ = REM[f][g[:, 0]], REM[f][g[:, 1]]
        for t in range(4):
            keep = (g[:, 3 + t] >= 20) | (g[:, 2] >= 2000)
            trans[t][j] = [[int(x), int(y), int(nt), int(nb)] for x, y, nt, nb in zip(a_[keep], b_[keep], g[keep, 3 + t], g[keep, 2])]
    A["full_layers"][f] = {"cats": FQ[f], "comp": comp, "base": base, "trans": trans}
    log("full_layer", f, K)
A["full_meta"] = {"n_type": NT, "n_base": NB}
for layer, f in LAYER_FIELD.items():
    cats = lcats(layer); K = len(cats); rem = lrem(layer); ps, pb = [[None] * 7 for _ in TY], [None] * 7
    for j in range(7):
        g = comp_cache[(f, j)]; idx = rem[g[:, 0]]; b = np.zeros(K); b[idx] = g[:, 1]; pb[j] = (b / b.sum()).round(5).tolist()
        for t in range(4):
            s = np.zeros(K); s[idx] = g[:, 2 + t]; ps[t][j] = (s / max(1, s.sum())).round(5).tolist()
    A["layers"][layer] = {"cats": cats, "pos_share": ps, "pos_base": pb}
A["pos_share"] = A["layers"]["code"]["pos_share"]; A["pos_base"] = A["layers"]["code"]["pos_base"]

# ── T/Z order grid (128) with era counts ──
tzk = " + ".join(f"({col(p, 'TZ')} >= 12)::INT * {2 ** (6 - j)}" for j, p in enumerate(POS))
r = c.execute(f"SELECT {tzk} k, era, count(*), sum(LL), sum(HL), sum(HH), sum(LH) FROM W GROUP BY 1, 2").fetchall()
TZC = np.zeros((128, 11), np.int64)
for k, e, n_, ll, hl, hh, lh in r:
    TZC[k, 0] += n_; TZC[k, 1:5] += (ll, hl, hh, lh); TZC[k, 5 + e] += n_; TZC[k, 8 + e] += ll
A["tz_counts"] = TZC.tolist(); log("tz grid")

# ── full 7-code catalog (download) + top variants per (type, T/Z order) ──
codes_list = "[" + ",".join(f"'{x}'" for x in CODES) + "]"
seqtxt = " || ' ' || ".join((f"'[' || {codes_list}[{col(p, 'TZ')} + 1] || ']'" if p == "p0" else f"{codes_list}[{col(p, 'TZ')} + 1]") for p in POS)
tzcols = ", ".join(col(p, "TZ") for p in POS)
c.execute(f"""CREATE TABLE CAT AS SELECT {tzcols}, count(*) n_all, sum(LL) n_LL, sum(HL) n_HL, sum(HH) n_HH, sum(LH) n_LH,
              sum((era=0)::INT) n_E1, sum((era=1)::INT) n_E2, sum((era=2)::INT) n_E3,
              sum(LL*(era=0)::INT) n_LL_E1, sum(LL*(era=1)::INT) n_LL_E2, sum(LL*(era=2)::INT) n_LL_E3 FROM W GROUP BY {tzcols}""")
ncat, once = c.execute("SELECT count(*), sum((n_all=1)::INT) FROM CAT").fetchone(); log("catalog distinct", ncat, "seen once", once)
c.execute(f"""COPY (SELECT {seqtxt} seq7, n_all, n_LL, n_HL, n_HH, n_LH, n_E1, n_E2, n_E3, n_LL_E1, n_LL_E2, n_LL_E3,
              round(n_LL*100.0/n_all, 2) pct_LL, round(n_HL*100.0/n_all, 2) pct_HL, round(n_HH*100.0/n_all, 2) pct_HH, round(n_LH*100.0/n_all, 2) pct_LH
              FROM CAT ORDER BY n_all DESC) TO '{OUT}/catalog_seq7.parquet' (FORMAT parquet, COMPRESSION zstd)""")
V = c.execute(f"SELECT {tzcols}, n_all, n_LL, n_HL, n_HH, n_LH FROM CAT WHERE greatest(n_LL, n_HL, n_HH, n_LH) >= 3").fetchnumpy()
V = np.stack([np.asarray(v, np.int64) for v in V.values()], 1); vtz = sum((V[:, j] >= 12).astype(np.int64) << (6 - j) for j in range(7))
var, used = {}, {}
for t in range(4):
    ct = V[:, 8 + t]; df = pd.DataFrame({"i": np.arange(len(V)), "c": ct, "tz": vtz})[ct >= 3]
    df = df.sort_values(["tz", "c"], ascending=[True, False]).groupby("tz").head(12)
    var[TY[t]] = {int(z): [[int(rw.i), int(rw.c), int(V[rw.i, 7])] for rw in g.itertuples()] for z, g in df.groupby("tz")}
ui = sorted({i for d in var.values() for rows in d.values() for i, _, _ in rows}); remap = {u: x for x, u in enumerate(ui)}
A["seq7"] = V[ui, :7].tolist(); A["variants"] = {t: {str(z): [[remap[i], cc, b] for i, cc, b in rows] for z, rows in d.items()} for t, d in var.items()}
del V; c.execute("DROP TABLE CAT"); log("variants", len(ui))

# ── left-4 / core-3 code lookups (n_all >= 100), rows [key, n, LL, HL, HH, LH, nE1, nE2, nE3, LL_E1, LL_E2, LL_E3] ──
def keyed(poss, minn):
    k = " + ".join(f"{col(p, 'TZ')}::BIGINT * {NC ** (len(poss) - 1 - j)}" for j, p in enumerate(poss))
    r = c.execute(f"""SELECT {k} k, count(*), sum(LL), sum(HL), sum(HH), sum(LH), sum((era=0)::INT), sum((era=1)::INT), sum((era=2)::INT),
                      sum(LL*(era=0)::INT), sum(LL*(era=1)::INT), sum(LL*(era=2)::INT) FROM W GROUP BY 1""").fetchnumpy()
    M = np.stack([np.asarray(v, np.int64) for v in r.values()], 1); cov = M[M[:, 1] >= minn, 1].sum() / NB * 100
    return M[M[:, 1] >= minn].tolist(), round(float(cov), 1), M
A["left4"], A["left4_cover"], M4 = keyed(POS[:4], 100); A["core3"], A["core3_cover"], _ = keyed(POS[2:5], 100); log("left4", len(A["left4"]), A["left4_cover"], "core3", len(A["core3"]))

# ── geometry ──
G = json.load(open(f"{OUT}/geometry_counts.json")); gn = np.array(G["n"])
pc = lambda k: (np.array(G[k]) / np.maximum(gn, 1) * 100).round(2)
A["geometry"] = sorted([{"code": CODES[i], "n": int(gn[i]), "green %": float(pc("green")[i]), "low<prev low %": float(pc("ll_prev")[i]), "high>prev high %": float(pc("hh_prev")[i]),
                         "gap up %": float(pc("gap_up")[i]), "gap down %": float(pc("gap_dn")[i]), "close>prev close %": float(pc("cl_up")[i]),
                         "inside bar %": float(pc("inside")[i]), "is LL %": float(pc("is_LL")[i])} for i in range(NC)], key=lambda d: -d["is LL %"])

# ── full descriptor cells: [p] (n >= 20) and every position (n >= 50); dims code, suffix, body/wk, l5, volume, hour ──
DL = ["code", "suffix", "body/wk", "l5", "volume", "hour"]
def cells(pos, minn, layers=DL):
    cols = [col(pos, LAYER_FIELD[l]) for l in layers]; g = grp(cols); ok = (g[:, :len(cols)] < 255).all(1); g = g[ok]
    tot = g[:, len(cols)].sum(); keep = g[:, len(cols)] >= minn; g = g[keep].copy()
    for j, l in enumerate(layers): g[:, j] = lrem(l)[g[:, j]]
    return g.tolist(), round(float(g[:, len(cols)].sum() / tot * 100), 1)
A["pfull_dims"] = DL; A["pfull"], A["pfull_cover_pct"] = cells("p0", 20)
A["pfull7"], A["pfull7_cover"] = {}, {}
for k, p in zip(range(-3, 4), POS): A["pfull7"][str(k)], A["pfull7_cover"][str(k)] = cells(p, 50)
log("pfull", len(A["pfull"]), A["pfull_cover_pct"], {k: len(v) for k, v in A["pfull7"].items()})
g = grp([col("m1", "TZ"), col("m1", "suffix"), col("p0", "TZ"), col("p0", "suffix")]); g = g[(g[:, :4] < 255).all(1)]; tot = g[:, 4].sum(); g = g[g[:, 4] >= 30].copy()
g[:, 1] = REM["suffix"][g[:, 1]]; g[:, 3] = REM["suffix"][g[:, 3]]; A["pair"] = g.tolist(); A["pair_cover_pct"] = round(float(g[:, 4].sum() / tot * 100), 1)
A["seq3"], A["seq3_cover"] = {}, {}
for l in DL:
    A["seq3"][l], A["seq3_cover"][l] = {}, {}
    for side, ps_ in (("down", POS[:3]), ("up", POS[4:])):
        cols = [col(p, LAYER_FIELD[l]) for p in ps_]; g = grp(cols); g = g[(g[:, :3] < 255).all(1)]; tot = g[:, 3].sum(); g = g[g[:, 3] >= 30].copy()
        for j in range(3): g[:, j] = lrem(l)[g[:, j]]
        A["seq3"][l][side] = g.tolist(); A["seq3_cover"][l][side] = round(float(g[:, 3].sum() / tot * 100), 1)
log("pair / seq3")

# ── download: every liquid pivot as text ──
dec = []
for p in POS:
    for f in FN:
        lst = "[" + ",".join("'" + v.replace("'", "''") + "'" for v in RAW[f]) + "]"
        dec.append(f"CASE WHEN {col(p, f)} = 255 THEN '' ELSE {lst}[{col(p, f)} + 1] END \"{p}_{f}\"")
c.execute(f"""COPY (SELECT ticker, ts, strftime(timezone('America/New_York', ts::TIMESTAMP AT TIME ZONE 'UTC'), '%Y-%m-%d %H:%M') ts_et,
              ['E1','E2','E3'][era + 1] era, ['', 'LL', 'HL'][low_lab + 1] low_type, ['', 'HH', 'LH'][high_lab + 1] high_type, {", ".join(dec)}
              FROM W WHERE low_lab > 0 OR high_lab > 0 ORDER BY ticker, ts) TO '{OUT}/pivots_7x9.parquet' (FORMAT parquet, COMPRESSION zstd)""")
log("pivots_7x9 written")

# ── similarity sample: 60k LL, 60k HL, 60k ordinary windows; 7 × 9 uint8 pos-major (frequency order) ──
allc = ", ".join(col(p, f) for p in POS for f in FN)
def samp(where, seed):
    d = c.execute(f"""SELECT ticker, strftime(timezone('America/New_York', ts::TIMESTAMP AT TIME ZONE 'UTC'), '%Y-%m-%d %H:%M') t, {allc}
                      FROM (SELECT * FROM W WHERE {where}) USING SAMPLE reservoir(60000 ROWS) REPEATABLE ({seed})""").fetchdf().sort_values(["ticker", "t"])
    X = d.iloc[:, 2:].to_numpy(np.int64).copy()
    for q in range(X.shape[1]): X[:, q] = REM[FN[q % len(FN)]][X[:, q]]
    return d.ticker.tolist(), d.t.tolist(), X.astype(np.uint8)
tL, dL, PL = samp("low_lab = 1", 11); tH, dH, PH = samp("low_lab = 2", 12); _, _, PB = samp("TRUE", 13)
buf = np.concatenate([PL, PH, PB]).tobytes(); open(f"{H}/sample_1h.txt", "w").write(base64.b64encode(buf).decode())
A["sample_meta"] = {"fields": FN, "n_ll": len(PL), "n_hl": len(PH), "n_base": len(PB), "row_bytes": 7 * len(FN), "ll_total": NT["LL"], "hl_total": NT["HL"], "base_total": NB,
                    "ll_ticker": tL, "ll_date": dL, "hl_ticker": tH, "hl_date": dH}
log("sample", len(buf))

# ── layer information audit (as the 1D export_info), 9 fields ──
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score
NF = len(FN); AV = {"PRE": [-3, -2, -1], "THRU_p": [-3, -2, -1, 0], "THRU_p1": [-3, -2, -1, 0, 1], "FULL": list(range(-3, 4))}
def cols_(layers, ks): return [(k + 3) * NF + FN.index(f) for k in ks for f in layers]
def auc(Xa, Xb, cl):
    Xm = np.concatenate([Xa[:, cl], Xb[:, cl]]).astype(float); Xm[Xm == 255] = np.nan; y = np.r_[np.ones(len(Xa)), np.zeros(len(Xb))]
    idx = np.random.default_rng(7).permutation(len(y)); half = len(y) // 2; out = []
    for tr, te in ((idx[:half], idx[half:]), (idx[half:], idx[:half])):
        mdl = HistGradientBoostingClassifier(max_iter=200, learning_rate=0.1, categorical_features=list(range(len(cl))), random_state=0)
        mdl.fit(Xm[tr], y[tr]); out.append(roc_auc_score(y[te], mdl.predict_proba(Xm[te])[:, 1]))
    return round(float(np.mean(out)), 4)
INFO = {}; S = {"LL": PL, "HL": PH, "B": PB}
for pair, (a, b) in (("LL_vs_ordinary", ("LL", "B")), ("LL_vs_HL", ("LL", "HL"))):
    r = {"availability_all_layers": {av: auc(S[a], S[b], cols_(FN, ks)) for av, ks in AV.items()}}; ks = AV["THRU_p"]
    r["single_layer_thru_p"] = {f: auc(S[a], S[b], cols_([f], ks)) for f in FN}
    full = auc(S[a], S[b], cols_(FN, ks)); r["all_thru_p"] = full
    r["leave_one_out_drop_thru_p"] = {f: round(full - auc(S[a], S[b], cols_([g_ for g_ in FN if g_ != f], ks)), 4) for f in FN}
    order = ["TZ", "suffix", "l5", "RSI", "gap/rng", "body/wk", "volume", "L", "hour"]
    r["cumulative_thru_p"] = [[" + ".join(order[:i + 1]), auc(S[a], S[b], cols_(order[:i + 1], ks))] for i in range(len(order))]
    INFO[pair] = r; log(pair, json.dumps(r))
def js(p, q):
    p, q = np.asarray(p) + 1e-12, np.asarray(q) + 1e-12; p, q = p / p.sum(), q / q.sum(); mm = (p + q) / 2
    return float(0.5 * (p * np.log2(p / mm)).sum() + 0.5 * (q * np.log2(q / mm)).sum())
INFO["js_LL_HL"] = {f: [round(js(A["full_layers"][f]["comp"][0][j], A["full_layers"][f]["comp"][1][j]), 4) for j in range(7)] for f in FN}
INFO["js_HH_LH"] = {f: [round(js(A["full_layers"][f]["comp"][2][j], A["full_layers"][f]["comp"][3][j]), 4) for j in range(7)] for f in FN}
A["info"] = INFO
A["notes"] = {"liquid": "close ≥ $8 და დღიური ეკვივალენტი $ ბრუნვა (წინა 140 საათობრივი ბარის საშუალო × 7) ≥ 3 მლნ",
              "catalog": f"სრული 7-კოდიანი რიგის 25⁷ შესაძლო ვარიანტიდან {ncat/1e6:.2f} მლნ გვხვდება, {once/1e6:.2f} მლნ მხოლოდ ერთხელ",
              "equal": f"ტოლი პივოტები (ზუსტად წინა ძირის / მწვერვალის ფასზე) აპის წესით LL-ად და LH-ად ითვლება: LL-ში {META.get('LL_equal', 0)/max(1, NT['LL'])*100:.1f} %, LH-ში {META.get('LH_equal', 0)/max(1, NT['LH'])*100:.1f} %",
              "pivot": "Williams 3-3 საათობრივ ბარებზე: პივოტი 3 საათის შემდეგ დასტურდება; 7-ბარიანი ფანჯარა ≈ ერთი სავაჭრო დღე და ხშირად ღამის გეპზე გადადის (იხ. hour ველი)"}
A["files"] = [f"research_out/tz7_codes_1h_v1/data/pivots_7x9.parquet: ყველა ლიკვიდური 1H ძირი და მწვერვალი ({sum(NT.values())/1e6:.1f} მლნ ტიპი), 7 ბარი × 9 ველი ტექსტად, ticker / ts (UTC) / ts_et",
              f"research_out/tz7_codes_1h_v1/data/catalog_seq7.parquet: სრული კატალოგი, {ncat/1e6:.2f} მლნ სხვადასხვა რიგი, n_all / n_LL / n_HL / n_HH / n_LH, ეპოქების მიხედვით",
              "research_out/tz7_codes_1h_v1/data/windows/part_*.parquet: ყველა ლიკვიდური 7-ბარიანი ფანჯარა, 63 uint8 კოდი (data/cats.json)"]
# pfull7 per position goes to its own file (the page fetches one when the position is chosen) — keeps every file < 16 MB
for k, rows in A["pfull7"].items(): open(f"{H}/atlas_1h_pf7_{k}.json", "w").write(json.dumps(rows, separators=(",", ":")))
A["pfull7_files"] = {k: f"atlas_1h_pf7_{k}.json" for k in A["pfull7"]}; A["pfull7"] = {}
s = json.dumps(A, separators=(",", ":"), ensure_ascii=False); open(f"{H}/atlas_1h.json", "w").write(s); log(f"atlas_1h.json {len(s)/1e6:.2f} MB")

# ── RESULT.json: summary + era stability of P(LL | left-4) ──
b = pd.DataFrame(M4, columns=["k", "n", "LL", "HL", "HH", "LH", "nE1", "nE2", "nE3", "LLE1", "LLE2", "LLE3"]); b = b[b.n >= 500].copy()
for e in ("E1", "E2", "E3"): b[f"p{e}"] = np.where(b[f"n{e}"] >= 30, b[f"LL{e}"] / b[f"n{e}"].clip(lower=1), np.nan)
b["pLL"] = b.LL / b.n; d = b.k.to_numpy()
b["left4"] = [f"{CODES[x // NC**3]} {CODES[x // NC**2 % NC]} {CODES[x // NC % NC]} [{CODES[x % NC]}]" for x in d]
R = {"windows": NB, "n_type": NT, "bars": META["bars"], "tickers": A["meta"]["tickers"], "distinct_seq7": int(ncat), "seen_once": int(once),
     "base_rate_%": {t: round(NT[t] / NB * 100, 2) for t in TY}, "left4_n500": int(len(b)),
     "era_corr_left4_pctLL": {f"{x}-{y}": round(float(b[f"p{x}"].corr(b[f"p{y}"], method="spearman")), 3) for x, y in (("E1", "E2"), ("E2", "E3"), ("E1", "E3"))},
     "top_left4_LL": b.sort_values("pLL", ascending=False).head(30)[["left4", "n", "pLL"]].round(4).to_dict("records"), "info": INFO}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); log("RESULT", {k: R[k] for k in ("windows", "base_rate_%", "era_corr_left4_pctLL")})
