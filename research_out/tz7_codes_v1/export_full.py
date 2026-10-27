"""Atlas: the seven bars with EVERY descriptor (descriptive only; LL/HL/HH/LH are hindsight labels, p+1..p+3 is future).
Fields per bar: TZ code · suffix (full_suffix) · body/wk · gap/rng · l5 · volume · RSI14 bucket · L signal.
Outputs
  data/pivots_7x8.parquet + .csv.gz : every liquid 3-3 pivot (LL / HL / HH / LH), 7 bars × 8 fields as text + ticker / date / era
  atlas.json  full_layers[field] = {cats, comp[type][pos][cat] (share), base[pos][cat], trans[type][j] = [[a, b, n_type, n_base], …]}
  sample.txt  base64 of uint8 codes: 70,000 random LL windows then 70,000 random ordinary liquid windows, 56 bytes each
              (pos-major: p-3 field0..7, …, p+3 field0..7); atlas.json sample_meta has field order, cats, LL tickers / dates"""
import json, base64
H = "/Users/sachoki/Desktop/sachoki-desktop/research_out/tz7_codes_v1"
src = open(f"{H}/build.py").read().split("# ── 1. every pivot")[0]
src = src.replace("swing_type_3 sw_db\"", "swing_type_3 sw_db, coalesce(full_suffix,'') sfx, coalesce(bar_body_wick,'') bw, coalesce(bar_gap_range,'') gr, "
                  "coalesce(bar_line5,'') l5, coalesce(vol_bucket,'') vol, coalesce(l_sig,'') lsig\"")
exec(src)
rng_ = np.random.default_rng(20261028); m = ok7 & liq; TY = ["LL", "HL", "HH", "LH"]
labs = [(swL == "LL"), (swL == "HL"), (swH == "HH"), (swH == "LH")]
rsi = X.rsi.to_numpy(float); rb = np.select([rsi < 20, rsi < 30, rsi < 40, rsi < 50, rsi < 60, rsi < 70, rsi < 80], ["<20", "20-30", "30-40", "40-50", "50-60", "60-70", "70-80"], ">=80")
rb[~np.isfinite(rsi)] = "·"
Lmain = {"L12", "L46", "L25", "L3", "L34", "L5", "L2", "L4"}
FIELDS = {"TZ": np.array([CODES[i] if i >= 0 else "·" for i in code]), "suffix": X.sfx.replace("", "·").to_numpy(), "body/wk": X.bw.replace("", "·").to_numpy(),
          "gap/rng": X.gr.replace("", "·").to_numpy(), "l5": X.l5.replace("", "·").to_numpy(), "volume": X.vol.replace("", "·").to_numpy(),
          "RSI": rb, "L": np.where(np.isin(X.lsig.to_numpy(), list(Lmain)), X.lsig.to_numpy(), np.where(X.lsig.to_numpy() == "", "·", "other"))}
FN = list(FIELDS); CATS, IX = {}, {}
for f, v in FIELDS.items():
    vc = pd.Series(v[m]).value_counts(); CATS[f] = vc.index.tolist()
    IX[f] = pd.Series(v).map({c_: i for i, c_ in enumerate(CATS[f])}).fillna(255).astype(np.uint8).to_numpy()
SH = {(f, k): (IX[f] if k == 0 else np.r_[IX[f][k:], np.full(k, 255, np.uint8)] if k > 0 else np.r_[np.full(-k, 255, np.uint8), IX[f][:k]]) for f in FN for k in range(-3, 4)}
log("fields", {f: len(CATS[f]) for f in FN})

# 1. full pivot table (text) for download
pm = m & (labs[0] | labs[1] | labs[2] | labs[3])
P = pd.DataFrame({"ticker": tk[pm], "date": D[pm], "era": era[pm], "low_type": swL[pm], "high_type": swH[pm], "close": cl[pm]})
for k, pos in zip(range(-3, 4), POS):
    for f in FN:
        v = SH[(f, k)][pm]; P[f"{pos}_{f}"] = np.where(v == 255, "", np.array(CATS[f] + [""] * (256 - len(CATS[f])))[v])
P.to_parquet(f"{H}/data/pivots_7x8.parquet", index=False); P.to_csv(f"{H}/data/pivots_7x8.csv.gz", index=False, compression="gzip"); log("pivots_7x8", len(P))

# 2. composition per position + transitions per adjacent pair, by type and base
A = json.load(open(f"{H}/atlas.json")); A["full_layers"] = {}
lm = [l_[m] for l_ in labs]
for f in FN:
    K = len(CATS[f]); comp, base, trans = [[None] * 7 for _ in TY], [None] * 7, [[None] * 6 for _ in TY]
    for j, k in enumerate(range(-3, 4)):
        s = SH[(f, k)][m]; ok = s < 255; base[j] = (np.bincount(s[ok], minlength=K)[:K] / ok.sum()).round(5).tolist()
        for t in range(4):
            g = ok & lm[t]; comp[t][j] = (np.bincount(s[g], minlength=K)[:K] / max(1, g.sum())).round(5).tolist()
    for j, k in enumerate(range(-3, 3)):
        a, b = SH[(f, k)][m].astype(np.int64), SH[(f, k + 1)][m].astype(np.int64); ok = (a < 255) & (b < 255); key = a * 256 + b
        nb = np.bincount(key[ok], minlength=65536)
        for t in range(4):
            nt = np.bincount(key[ok & lm[t]], minlength=65536); nz = np.flatnonzero((nt >= 20) | (nb >= 2000))
            trans[t][j] = [[int(z // 256), int(z % 256), int(nt[z]), int(nb[z])] for z in nz]
    A["full_layers"][f] = {"cats": CATS[f], "comp": comp, "base": base, "trans": trans}
A["full_meta"] = {"n_type": {t: int(lm[i].sum()) for i, t in enumerate(TY)}, "n_base": int(m.sum())}

# 3. similarity sample: 70k LL windows + 70k ordinary windows, 7 × 8 uint8
iLL = np.flatnonzero(m & labs[0]); iB = np.flatnonzero(m)
sLL = np.sort(rng_.choice(iLL, 70000, replace=False)); sB = np.sort(rng_.choice(iB, 70000, replace=False))
def pack(ix): return np.stack([SH[(f, k)][ix] for k in range(-3, 4) for f in FN], 1).astype(np.uint8)
buf = np.concatenate([pack(sLL), pack(sB)]).tobytes(); open(f"{H}/sample.txt", "w").write(base64.b64encode(buf).decode())
A["sample_meta"] = {"fields": FN, "n_ll": 70000, "n_base": 70000, "row_bytes": 56, "ll_ticker": tk[sLL].tolist(), "ll_date": D[sLL].tolist(),
                    "ll_total": int(len(iLL)), "base_total": int(len(iB))}
s = json.dumps(A, separators=(",", ":")); open(f"{H}/atlas.json", "w").write(s); log(f"atlas.json {len(s)/1e6:.2f} MB · sample.txt {len(buf)*4/3/1e6:.2f} MB")
