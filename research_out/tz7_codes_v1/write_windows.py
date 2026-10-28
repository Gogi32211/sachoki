"""1D windows in the 1H layout (for export_L.py): every liquid 1D bar with a complete 7-code window → data/windows/part_000.parquet
ticker, era (0/1/2), low_lab (1 LL, 2 HL), high_lab (1 HH, 2 LH), low_eq / high_eq (equal to the previous pivot), f{pos}_{field} uint8 (indices into atlas.json full_layers[field].cats; 255 missing)
+ data/windows_cats.json. Same frame, pivots and category order as export_full.py. Descriptive only."""
import json, os
H = "/Users/sachoki/Desktop/sachoki-desktop/research_out/tz7_codes_v1"
exec(open(f"{H}/export_full.py").read().split("# 1. full pivot table")[0])
POS = ["m3", "m2", "m1", "p0", "p1", "p2", "p3"]
A = json.load(open(f"{H}/atlas.json"))
# the DB grows daily: keep only windows whose p+3 bar is inside the published atlas frame (meta.last), so the rows match its counts
D3 = np.r_[D[3:], np.full(3, "9999", dtype=D.dtype)]; mi = np.flatnonzero(m & (D3 <= A["meta"]["last"]))
REM = {}
for f in FN:                                    # map by NAME onto the published atlas order (the DB has grown since; value_counts order may drift)
    ac = A["full_layers"][f]["cats"]; r_ = np.full(256, 255, np.uint8)
    for i, c_ in enumerate(CATS[f]): r_[i] = ac.index(c_) if c_ in ac else 255
    REM[f] = r_
out = {"ticker": tk[mi], "date": D[mi], "era": np.select([era[mi] == "E1", era[mi] == "E2"], [0, 1], 2).astype(np.int8),
       "low_lab": np.select([labs[0][mi], labs[1][mi]], [1, 2], 0).astype(np.int8), "high_lab": np.select([labs[2][mi], labs[3][mi]], [1, 2], 0).astype(np.int8)}
def eqf(mask, val):                             # pivot price equal to the previous pivot of that side (same ticker) — app counts it as LL / LH
    idx = np.flatnonzero(mask); v = val[idx]; t = tk[idx]; prev = np.r_[np.nan, v[:-1]]; prev[np.r_[True, t[1:] != t[:-1]]] = np.nan
    e = np.zeros(n, bool); e[idx] = v == prev; return e
out["low_eq"] = eqf(isPL, lo)[mi] & (out["low_lab"] == 1); out["high_eq"] = eqf(isPH, hi)[mi] & (out["high_lab"] == 2)
for k, p in zip(range(-3, 4), POS):
    for f in FN: out[f"f{p}_{f}"] = REM[f][SH[(f, k)][mi]]
os.makedirs(f"{H}/data/windows", exist_ok=True)
pd.DataFrame(out).to_parquet(f"{H}/data/windows/part_000.parquet", index=False, compression="zstd")
json.dump({"fields": FN, "cats": {f: A["full_layers"][f]["cats"] for f in FN}, "codes": CODES, "positions": POS}, open(f"{H}/data/windows_cats.json", "w"), ensure_ascii=False)
log("1D windows", len(mi))
