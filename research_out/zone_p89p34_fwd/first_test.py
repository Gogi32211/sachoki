"""ZONE_P89P34_FWD — pre-seal first test, NO outcomes: event counts per year 2022-26 (liquid-500 / liquid-1000, eligible, ≥ 200 bars,
finite ret60) for F1 (P89→P34 inside an active zone) and F2 (P89→P34 with the P89 1-3 bars before). Rule: F1 < 100 / year on liquid-500
→ F1 universe = liquid-1000 (fixed before the seal). Also store vs frame P-cross agreement."""
import json, os, sys
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"; STORE = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet"
bk = Book21(first="2022-01-03", last="2026-10-28", hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); c = bk.c; o = bk.o; av = bk.B["avg_vol_20d"].to_numpy(float)
starts = np.asarray(bk.starts, np.int64); sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); pos = idx - starts[sid]
e34 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=34, adjust=False).mean()).to_numpy(); e89 = pd.Series(c).groupby(sid).transform(lambda x: x.ewm(span=89, adjust=False).mean()).to_numpy()
P34 = (o < e34) & (c > e34); P89 = (o < e89) & (c > e89)
S = pd.read_parquet(STORE, columns=["sym", "d", "p34", "p89", "zone"], filters=[("d", ">=", "2022-01-03")]); j = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy()); k_ = j >= 0
agree = float(((P34[j[k_]] == S.p34.to_numpy()[k_]) & (P89[j[k_]] == S.p89.to_numpy()[k_])).mean()); ZONE = np.zeros(n, bool); ZONE[j[k_]] = S.zone.to_numpy()[k_] >= 0


def last_before(flag):
    p = np.where(flag, idx, -1).astype(float); p[p < 0] = np.nan
    lp = pd.Series(p).groupby(sid).ffill().to_numpy(); lp = np.r_[np.nan, lp[:-1]]; lp[starts] = np.nan; return lp
lp89 = last_before(P89); lp34 = last_before(P34); age89 = idx - lp89
EVENT = P34 & ~P89 & (age89 >= 1) & (age89 <= 10) & ~(lp34 >= lp89)
c60 = np.r_[np.full(60, np.nan), c[:-60]].astype(float); c60[pos < 60] = np.nan; RET60 = c / c60 - 1
EL = bk.ok & (pos >= 200) & np.isfinite(RET60) & (D >= "2022-01-03") & (D <= "2026-10-28")
rk = pd.Series(c * av).where(bk.ok).groupby(D).rank(ascending=False).to_numpy()
yrs = pd.Series(D).str[:4].to_numpy(); R = {"store_agreement": round(agree, 6)}
for uni, U in (("liquid500", rk <= 500), ("liquid1000", rk <= 1000), ("all", np.ones(n, bool))):
    for nm, m in (("F1_in_zone", EVENT & ZONE), ("F2_fresh_1_3", EVENT & (age89 <= 3))):
        e = EL & U & m; R[f"{nm}|{uni}"] = pd.Series(yrs[e]).value_counts().sort_index().to_dict()
cnt = R["F1_in_zone|liquid500"]; full_years = [v for k, v in cnt.items() if k in ("2022", "2023", "2024", "2025")]
R["F1_liquid500_per_year_mean_2022_25"] = float(np.mean(full_years)); R["F1_universe"] = "liquid1000" if np.mean(full_years) < 100 else "liquid500"
print(json.dumps(R, indent=1)); json.dump(R, open(f"{H}/FIRST_TEST.json", "w"), indent=1)
