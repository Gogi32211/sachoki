"""Do the 2026 top-10 LL / LH patterns (pivots.py) pay as trades? Book21 (entry next open — the pivot is NOT known yet, so this is
the real-time version): win, A2 2004-25 and 2026 (complete 60-bar horizon), vs all bars."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21

R = json.load(open(f"{H}/RESULT.json"))
KD = f"{RO}/rare_seq_v1b/data"
dic = pd.read_parquet(f"{KD}/dict_F1.parquet")
bk = Book21(first="2004-01-02", last="2026-10-28"); el = bk.ok & np.isfinite(bk.A2)
c = duckdb.connect(); c.register("bkx", pd.DataFrame({"sym": bk.B["sym"].to_numpy(), "d": bk.D, "row": np.arange(bk.n)}))
K = c.execute(f"SELECT b.row, k.id1, k.keep1 FROM '{KD}/keys.parquet' k JOIN bkx b ON b.sym = k.ticker AND b.d = k.date").df()
row = K.row.to_numpy(np.int64); m = el[row] & K.keep1.fillna(False).to_numpy(bool) & ~pd.isna(K.id1).to_numpy()
row = row[m]; ids = K.id1.to_numpy()[m].astype(np.int64)
full = bk.in_window(row, "2004-01-02", "2026-10-28"); y26 = bk.D[row] >= "2026-01-01"
st = lambda mm: {"n": int(mm.sum()), "win": round(float((bk.R2[row[mm]] > 0).mean() * 100), 1) if mm.sum() else None,
                 "A2": round(float(bk.A2[row[mm]].mean()), 2) if mm.sum() else None, "R2_med": round(float(np.median(bk.R2[row[mm]])), 2) if mm.sum() else None}
out = {"all_bars": {"2004-25": st(~y26), "2026": st(y26 & full)}}
for kind in ("LL", "LH"):
    seqs = [r["seq"].replace(" → ", ">") for r in R[kind]["top10_precision_2026"]]
    sid = dic[dic.key.isin(seqs)].id.to_numpy()
    mm = np.isin(ids, sid)
    out[kind] = {"patterns_found": int(len(sid)), "2004-25": st(mm & ~y26), "2026": st(mm & y26 & full),
                 "per_pattern_2004_25": {k: st(np.isin(ids, dic[dic.key == k].id.to_numpy()) & ~y26) for k in seqs}}
print(json.dumps(out, indent=1, ensure_ascii=False))
json.dump(out, open(f"{H}/TRADE.json", "w"), indent=1, ensure_ascii=False)
