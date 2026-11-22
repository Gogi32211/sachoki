"""ZONE_P34_TZL — composition (NO outcomes), the P34 analog of research_out/zone_1m_anatomy/pcross_tzl.py (P89). User 2026-11-22.
Which TZ code (t_sig else z_sig), L code (l_sig) and prior-bar TZ code is the P34 candle (open < EMA34 < close), by its order k = 1, 2, 3,
4+ inside a zones_v2 box (k counted from Z0−19 through the bar, store column k34; rows d ≥ Z0 while the zone is active). Base = every
eligible P34 bar of the same universe anywhere. lift = share in the k-cell / share in the base. Store: research_features/zone_pcross.
Universes: liquid-500 and all Book21-eligible, 2004-01-02 → 2026-10-28. Also: AMD 2026 P34 bars, and P34 vs P89 side by side at k."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"; LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
bk = Book21(first="2004-01-02", last="2026-10-28", hist=LAKE); D = bk.D; c = bk.c; av = bk.B["avg_vol_20d"].to_numpy(float)
L500 = (pd.Series(c * av).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
S = pd.read_parquet(f"{ST}/daily.parquet", columns=["sym", "d", "p34", "p89", "tz", "lsig", "tz_prev", "zone", "k34", "k89", "zpos"], filters=[("d", "<=", "2026-10-28")])
S = S[S.p34 | S.p89].copy(); S["j"] = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy()); S = S[(S.j >= 0)]; S = S[bk.ok[S.j.to_numpy()]]
S["l5"] = L500[S.j.to_numpy()]
for col in ("tz", "lsig", "tz_prev"):
    S[col] = S[col].astype(object).fillna("—")
amd = S[(S.sym == "AMD") & (S.d >= "2026-02-01") & S.p34][["d", "p89", "tz", "lsig", "tz_prev", "zone", "k34", "zpos"]]
print("AMD 2026 P34 bars", amd.astype(str).values.tolist())
out = {"AMD_2026_P34": amd.astype(str).values.tolist(), "tables": {}}
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 200)
for uni in ("liquid500", "all"):
    U = S[S.l5] if uni == "liquid500" else S
    res = {}
    for sig, kcol in (("P34", "k34"), ("P89", "k89")):
        A = U[U[sig.lower()]]; base = A; z = A[A.zone >= 0].copy(); z["kk"] = np.where(z[kcol] >= 4, "4+", z[kcol].clip(lower=1).astype(str))
        R = {"n_base": int(len(base)), "n_zone": int(len(z)), "by_k_n": z.kk.value_counts().sort_index().to_dict(),
             "pos_by_k": z.groupby("kk").zpos.mean().round(2).to_dict(), "P89_same_bar_share_by_k": z.groupby("kk").p89.mean().round(3).to_dict() if sig == "P34" else None}
        for col in ("tz", "lsig", "tz_prev"):
            bs = base[col].value_counts(normalize=True); T = pd.DataFrame({"base%": (bs * 100).round(1)})
            for kk in ("1", "2", "3", "4+"):
                s = z[z.kk == kk][col].value_counts(normalize=True); T[f"k{kk}%"] = (s * 100).round(1); T[f"k{kk}_lift"] = (s / bs).round(2)
            T = T[T["base%"] >= 1.0].fillna(0).sort_values("base%", ascending=False); R[col] = T.reset_index().rename(columns={"index": col}).to_dict("records")
            print(f"\n=== {uni} · {sig} · {col} (base {len(base):,}, in-zone by k {R['by_k_n']}, pos {R['pos_by_k']})"); print(T.to_string())
        res[sig] = R
    out["tables"][uni] = res
json.dump(out, open(f"{H}/P34_TZL_COMPOSITION.json", "w"), indent=1, default=str, ensure_ascii=False)
