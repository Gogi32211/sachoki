"""WICK_TRAP_V1 — the sealed test (spec.json / SPEC.md). Needs data/trap.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/wick_trap_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                              # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2; HO = WIN["HOLDOUT_descriptive"]
bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2
EL = bk.ok & np.isfinite(A2)
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}; W["HOLDOUT"] = bk.in_window(idx, *HO); MV = W["MINE"] | W["VERIFY"]
F = pd.read_parquet(f"{H}/data/trap.parquet")
r = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.astype(str).to_numpy())
log("trap rows", len(F), "on frame", round(float((r >= 0).mean()), 4))
F = F[r >= 0]; r = r[r >= 0]
X = {}
for c in F.columns:
    if c not in ("ticker", "d"):
        a = np.zeros(n, bool); a[r] = F[c].to_numpy(bool); X[c] = a
del F
log("eligible", int(EL.sum()), {k: int((v & EL).sum()) for k, v in X.items()})
Y = pd.Series(D).str[:4].to_numpy()

# SPY regime (close vs EMA200): hist 1h ≤ 2021 + app DB (read-only) 2022+
S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
_a = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
S2 = _a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); _a.close()
S = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").reset_index(drop=True)
REG = pd.Series(np.where(S.close.to_numpy() > S.close.ewm(span=200, adjust=False).mean().to_numpy(), "bull", "bear"), index=S.d).reindex(pd.Series(D)).to_numpy()


def cooldown(m, gap=20):
    rows = np.flatnonzero(m); keep = np.zeros(n, bool); last_t, last_i = None, -10**9
    for r_ in rows:
        if tk[r_] != last_t or r_ - last_i > gap:
            keep[r_] = True; last_t, last_i = tk[r_], r_
    return keep


def pc_of(arm, ctrl):
    c = EL & ctrl & ~arm
    cm = pd.Series(A2[c]).groupby(D[c]).mean()
    out = np.full(n, np.nan); ar = np.flatnonzero(arm); out[ar] = A2[ar] - cm.reindex(D[ar]).to_numpy()
    return out


def stats(m, x=None):
    x = A2[m] if x is None else x[m]; x = x[np.isfinite(x)]
    return {"n": int(len(x)), "mean": round(float(np.mean(x)), 3) if len(x) else None, "median": round(float(np.median(x)), 3) if len(x) else None}


def dcell(m, x):
    v = x[m]; f = np.isfinite(v); v = v[f]; d = D[m][f]
    if len(v) < 30:
        return None
    dm = pd.Series(v).groupby(d).mean(); se = dm.std(ddof=1) / np.sqrt(len(dm)) if len(dm) > 1 else np.nan
    return {"n": int(len(v)), "days": int(len(dm)), "mean": round(float(dm.mean()), 2), "lo": round(float(dm.mean() - 1.96 * se), 2), "hi": round(float(dm.mean() + 1.96 * se), 2)}


def by_year(m):
    """required year read: day-mean A2 per year with CI, eras, SPY regime, persistence."""
    yrs = {y: dcell(m & (Y == y), A2) for y in sorted(set(Y[m]))}
    v = np.array([c["mean"] for c in yrs.values() if c]); ks = [y for y, c in yrs.items() if c]
    era = lambda a, b: round(float(np.mean([yrs[y]["mean"] for y in ks if a <= y <= b])), 2) if any(a <= y <= b for y in ks) else None
    return {"years": yrs, "pos_years": f"{int((v > 0).sum())}/{len(v)}",
            "ci_excl_0": sum(1 for c in yrs.values() if c and (c["lo"] > 0 or c["hi"] < 0)),
            "same_sign_next": round(float(np.mean(np.sign(v[:-1]) == np.sign(v[1:]))), 2) if len(v) > 2 else None,
            "lag1_r": round(float(np.corrcoef(v[:-1], v[1:])[0, 1]), 2) if len(v) > 3 else None,
            "eras": {"2004-07": era("2004", "2007"), "2008-14": era("2008", "2014"), "2015-21": era("2015", "2021"), "2022-26": era("2022", "2026")},
            "spy": {g: dcell(m & (REG == g), A2) for g in ("bull", "bear")}}


def arm_report(name, raw, c1, c2):
    raw = raw & EL; m = cooldown(raw)
    p1, p2 = pc_of(raw, c1), pc_of(raw, c2)
    rec = {w: {"A2": stats(m & W[w]), "PC1": stats(m & W[w], p1), "PC2": stats(m & W[w], p2)} for w in ("MINE", "VERIFY", "HOLDOUT")}
    mm = m & MV
    rec["MINE+VERIFY"] = verdict_v2(A2[mm], D[mm], tk[mm], ALPHA, mine_sign=np.sign(rec["MINE"]["A2"]["mean"] or 0), side=+1)
    rec["MINE+VERIFY_PC1"], rec["MINE+VERIFY_PC2"] = stats(mm, p1), stats(mm, p2)
    m1, m2 = rec["MINE"]["PC1"]["mean"], rec["MINE"]["PC2"]["mean"]
    stop = m1 is None or m2 is None or m1 < 0.25 or m2 < 0.25
    rec["first_test"] = {"MINE_PC1": m1, "MINE_PC2": m2, "MINE_A2": rec["MINE"]["A2"]["mean"], "STOP": bool(stop)}
    v = rec["MINE+VERIFY"]["verdict"]
    if v == "SUPPORTED" and (rec["VERIFY"]["A2"]["mean"] or 0) <= 0:
        v = "NULL"
    ok = all((rec["MINE+VERIFY_" + p]["mean"] or 0) >= 0.25 and (rec["MINE"][p]["mean"] or 0) > 0 and (rec["VERIFY"][p]["mean"] or 0) > 0 for p in ("PC1", "PC2"))
    rec["control_condition"] = bool(ok)
    rec["verdict"] = "STOP" if stop else (v if (v == "NULL" or ok) else "CONTROL_ONLY")
    rec["bands"] = {b: {"A2": stats(mm & (bk.band == j)), "PC1": stats(mm & (bk.band == j), p1)} for j, b in enumerate(("<21", "21-89", ">=89"))}
    rec["by_year"] = by_year(m)
    log(name, {w: rec[w] for w in ("MINE", "VERIFY", "HOLDOUT")})
    log(name, rec["MINE+VERIFY"], "PC1", rec["MINE+VERIFY_PC1"], "PC2", rec["MINE+VERIFY_PC2"], "→", rec["verdict"], "first", rec["first_test"])
    by = rec["by_year"]
    log(name, "by year", by["pos_years"], "CI≠0", by["ci_excl_0"], "same-sign-next", by["same_sign_next"], "lag1", by["lag1_r"], "eras", by["eras"], "spy", by["spy"])
    return rec


R = {"seal": SEAL, "wrc_agreement": json.load(open(f"{H}/data/wrc_agreement.json"))}
R["H1_TRAP"] = arm_report("H1_TRAP", X["wcu_dn"], X["wcu_up"], X["bo_up"])
R["H2_TRAP_WRC"] = arm_report("H2_TRAP_WRC", X["wcu_dn"] & X["wrc4"], X["wcu_up"] & X["wrc4"], X["bo_up"] & X["wrc4"])

DS = {}
def desc(name, raw):
    m = cooldown(raw & EL)
    DS[name] = {**{w: stats(m & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}, "by_year": by_year(m)}
    b = DS[name]["by_year"]
    log("desc", name, {w: DS[name][w] for w in ("MINE", "VERIFY", "HOLDOUT")}, "years", b["pos_years"], "same-sign-next", b["same_sign_next"], "eras", b["eras"])
desc("bull trap: WC↓ after WP↑ (veto side)", X["wcd_up"]); desc("WC↓ after WP↓", X["wcd_dn"])
desc("screenshot chain W2↑↓ → WP↓ → WC↑", X["chain"]); desc("WRC on the bar", X["wrc"])
desc("WC↑ after WP↑ (control 1)", X["wcu_up"]); desc("plain breakout bo_up (control 2)", X["bo_up"])
R["descriptive"] = DS
R["k_pass"] = sum(R[h]["verdict"] == "SUPPORTED" for h in ("H1_TRAP", "H2_TRAP_WRC"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h: R[h]["verdict"] for h in ("H1_TRAP", "H2_TRAP_WRC")})
