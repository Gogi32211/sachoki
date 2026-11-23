"""Which EDGE-row codes (data/brain_edge_fires.parquet = the app's Edge fires, 2021-09 → 2026-11) fired in the 10 sessions BEFORE a
BYY / NYY / SYY chip (research_out/zone_last_p89/data/nyy_byy_universe.parquet, Book21 eligible bars). DESCRIPTIVE.
For each code: share of BYY / SYY / NYY chips preceded by it, the base share among ALL eligible bars in the same period,
P(BYY | code before) = BYY / (BYY + SYY + NYY) vs the overall share, and Book60 raw / market-excess of those chips."""
import os, sys
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path[:0] = [f"{RO}/protocol_v2"]
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21
bk = Book21(first="2004-01-02", last="2026-11-20", hist="/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"); M = bk.market_excess()
n = bk.n; chain = np.repeat(np.arange(len(bk.starts)), np.diff(np.r_[bk.starts, n]))
F = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet")
F["row"] = bk.rows_of("sym", F.ticker.to_numpy(), F.d.to_numpy()); F = F[F.row >= 0]
codes = sorted({c for s in F.codes for c in str(s).split()})
cnt = pd.Series([c for s in F.codes for c in str(s).split()]).value_counts()
codes = [c for c in codes if cnt[c] >= 300]
fire = {c: np.zeros(n, bool) for c in codes}
for r, s in zip(F.row.to_numpy(), F.codes):
    for c in str(s).split():
        if c in fire: fire[c][r] = True
any_edge = np.zeros(n, bool); any_edge[F.row.to_numpy()] = True
fire["ANY EDGE"] = any_edge; codes = ["ANY EDGE"] + codes


def before(flag, rows, w=10):
    out = np.zeros(len(rows), bool)
    for k in range(1, w + 1):
        q = rows - k; ok = (q >= 0) & (chain[np.maximum(q, 0)] == chain[rows])
        out |= ok & flag[np.maximum(q, 0)]
    return out


E = pd.read_parquet(f"{H}/data/nyy_byy_universe.parquet")
E = E[E.ok & (E.d >= "2021-09-21") & (E.d <= "2026-11-17")].reset_index(drop=True)
r = E.row.to_numpy()
per = bk.ok & (bk.D >= "2021-09-21") & (bk.D <= "2026-11-17"); base_rows = np.flatnonzero(per)
rng = np.random.default_rng(20261124); base_rows = rng.choice(base_rows, 300_000, replace=False)
print("chips", E.chip.value_counts().to_dict(), "| period 2021-09-21 .. 2026-11-17, base = 300k random eligible bars")
rows = []
for c in codes:
    b = before(fire[c], r); bb = before(fire[c], base_rows).mean() * 100
    x = E[b]
    rec = {"code": c, "fires": int(fire[c].sum()), "base %": round(bb, 1)}
    for ch in ("BYY", "SYY", "NYY"):
        m = (E.chip == ch).to_numpy()
        rec[f"before {ch} %"] = round(b[m].mean() * 100, 1)
    rec["n chips"] = len(x)
    rec["P(BYY|code) %"] = round((x.chip == "BYY").mean() * 100, 1) if len(x) else None
    rec["BYY R60"] = round(x[x.chip == "BYY"].R60.mean(), 2) if (x.chip == "BYY").sum() >= 30 else None
    rec["BYY M"] = round(x[x.chip == "BYY"].M.mean(), 2) if (x.chip == "BYY").sum() >= 30 else None
    rec["SYY R60"] = round(x[x.chip == "SYY"].R60.mean(), 2) if (x.chip == "SYY").sum() >= 30 else None
    rec["SYY M"] = round(x[x.chip == "SYY"].M.mean(), 2) if (x.chip == "SYY").sum() >= 30 else None
    rows.append(rec)
T = pd.DataFrame(rows)
allp = (E.chip == "BYY").mean() * 100
T["BYY lift pp"] = (T["P(BYY|code) %"] - allp).round(1)
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 200)
print(f"\noverall P(BYY) among chips {allp:.1f} %;  BYY R60 {E[E.chip=='BYY'].R60.mean():.2f} M {E[E.chip=='BYY'].M.mean():.2f};  SYY R60 {E[E.chip=='SYY'].R60.mean():.2f} M {E[E.chip=='SYY'].M.mean():.2f}")
print("chips WITHOUT any edge before: BYY R60", round(E[(E.chip=='BYY') & ~before(any_edge, r)].R60.mean(), 2), "M", round(E[(E.chip=='BYY') & ~before(any_edge, r)].M.mean(), 2),
      "| SYY R60", round(E[(E.chip=='SYY') & ~before(any_edge, r)].R60.mean(), 2), "M", round(E[(E.chip=='SYY') & ~before(any_edge, r)].M.mean(), 2))
T = T.sort_values("n chips", ascending=False)
print(T.to_string(index=False))
T.to_csv(f"{H}/EDGE_BEFORE_YY.csv", index=False)
# own fire outcome of each code (entry next open after the Edge fire itself), same period, eligible bars
own = []
for c in codes[1:]:
    rr = np.flatnonzero(fire[c] & per)
    own.append({"code": c, "own n": len(rr), "own R60": round(np.nanmean(bk.R2[rr]), 2), "own M": round(np.nanmean(M[rr]), 2)})
O = pd.DataFrame(own); T2 = T.merge(O, on="code", how="left")
print("\n== the code's OWN fires vs a BYY / SYY that comes after it (≤ 10 bars)")
print(T2[T2["n chips"] >= 300][["code", "own n", "own R60", "own M", "BYY R60", "BYY M", "SYY R60", "SYY M", "P(BYY|code) %"]].to_string(index=False))
T2.to_csv(f"{H}/EDGE_BEFORE_YY.csv", index=False)
