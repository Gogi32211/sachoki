"""CLUSTER_CAP_V1 — 10-slot book_equal account with a correlation-cluster cap (spec.json). Candidate stream, frame, fills and exits
as CORE_ACCOUNT_HIST_V1 (the 'ALL' live-registry stream).
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/cluster_cap_v1/run.py <seal16> > research_out/cluster_cap_v1/run.out 2>&1"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); P2 = f"{RO}/phase2_hist_v1"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert len(sys.argv) > 1 and SEAL == sys.argv[1], SEAL
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd  # noqa: E401
from scipy.cluster.hierarchy import linkage, fcluster
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
import edge_replay as er  # noqa: E402
from brain import live  # noqa: E402
from hbook import HBook, S_  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]
HDATA = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/hist_data"
Bk = HBook(seed=20261113, first="2004-01-02", last="2021-09-30")
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
GF = pd.read_parquet(f"{P2}/gates_hist.parquet")
GF["i"] = pos.reindex(pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); GF = GF[GF.i.notna()].copy(); GF["i"] = GF.i.astype(np.int64)
EV = pd.read_parquet(f"{HDATA}/evidence.parquet", columns=["ticker", "date", "ev_n"]); EV["d"] = EV.date.astype(str).str[:10]
GF["ev_n"] = pd.Series(EV.ev_n.to_numpy(float), index=pd.MultiIndex.from_arrays([EV.ticker, EV.d])).reindex(
    pd.MultiIndex.from_arrays([GF.ticker, GF.d])).to_numpy(); del EV
M = pd.read_parquet(f"{HDATA}/mtf_rev_signals.parquet"); R15 = pd.read_parquet(f"{HDATA}/rev_15m.parquet"); revset = set(); cov = set()
for df, cols in ((M, ("rev_4h", "rev_1h")), (R15, ("rev_15m",))):
    ds = df.date.astype(str).str[:10].to_numpy(); tkk = df.ticker.to_numpy(); cov |= set(tkk)
    for col in cols:
        m = df[col].fillna(False).astype(bool).to_numpy(); revset |= set(zip(tkk[m], ds[m]))
del M, R15
prevd = pd.Series(Bk.D).groupby(Bk.tk).shift(1).to_numpy(); GF["prev"] = prevd[GF.i.to_numpy()]
GF["echo"] = [((t, d) in revset) or ((t, p) in revset) for t, d, p in zip(GF.ticker, GF.d, GF.prev)]
GF["covered"] = GF.ticker.isin(cov)
veto = (GF.G1_sub200.astype(bool) | GF.G3_vol_extreme.astype(bool) | GF.G4_hurst_smooth.astype(bool) | GF.G5_pinned.astype(bool)
        | (GF.covered & ~GF.echo) | (GF.ev_n <= 1))
GV = GF[~veto].copy(); log("fires", len(GF), "after vetoes", len(GV))
lab = {col: nm for nm, col in er.SETUPS}; sig = {}
for e in live.er_registry_cols():
    nm = lab.get(e["col"])
    if nm and nm not in sig:
        sig[nm] = (0 if e.get("tier") == "core" else 1, -float((e.get("stats") or {}).get("median") or -99))
A = GV[GV.setup.isin(sig)].copy(); A["tier"] = A.setup.map(lambda s: sig[s][0]); A["negmed"] = A.setup.map(lambda s: sig[s][1])
A["negev"] = -A.ev_n.fillna(0)
log("ALL stream fires", len(A), "setups", A.setup.nunique())

o, h, l, c, atrp = Bk.o, Bk.h, Bk.l, Bk.c, Bk.atrp; ends_of = Bk.ends_of; D = Bk.D
start_of = np.repeat(Bk.starts, np.diff(np.r_[Bk.starts, Bk.n]))
CALALL = np.unique(D[(D >= "2004-01-02") & (D <= "2021-09-30")])


def exit_path(q0, b):
    e = c[q0] * (1 + S_); tr = min(max(atrp[b] * 12.0, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(q0 + 61, ends_of[b])
    for q in range(q0 + 1, end):
        if o[q] <= hd: return q, o[q] / e - 1 - S_
        if l[q] <= hd: return q, -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if o[q] <= ts: return q, o[q] / e - 1 - S_
        if l[q] <= ts: return q, ts / e - 1 - S_
    return end - 1, c[end - 1] / e - 1 - S_


def rets(row_last):
    """60 close-to-close returns ending at frame row row_last (same ticker), as a date-indexed Series."""
    a = max(start_of[row_last] + 1, row_last - 59)
    if row_last - a < 39:
        return None
    rr = c[a:row_last + 1] / c[a - 1:row_last] - 1
    return pd.Series(rr, index=D[a:row_last + 1])


def cluster_full(cand_row, open_rows):
    """True when the candidate's average-linkage cluster (ρ >= 0.5) already holds >= 2 open positions."""
    if len(open_rows) < 2:
        return False
    S = [rets(cand_row - 1)] + [rets(r) for r in open_rows]
    if S[0] is None:
        return False
    n = len(S); Dm = np.ones((n, n))
    for i in range(n):
        Dm[i, i] = 0
        for j in range(i + 1, n):
            if S[i] is None or S[j] is None:
                continue
            x = pd.concat([S[i], S[j]], axis=1, join="inner").dropna()
            if len(x) >= 40:
                rho = float(np.corrcoef(x.iloc[:, 0], x.iloc[:, 1])[0, 1])
                if np.isfinite(rho):
                    Dm[i, j] = Dm[j, i] = 1 - rho
    Z = linkage(Dm[np.triu_indices(n, 1)], method="average")
    lab_ = fcluster(Z, t=0.5, criterion="distance")
    return int((lab_[1:] == lab_[0]).sum()) >= 2


def simulate(CAND, lo, hi, mode, p_skip=0.0, rng=None):
    cash = 100_000.0; openp = {}; pend = []; eq_curve = []; att = skip = 0
    for t in CALALL[(CALALL >= lo) & (CALALL <= hi)]:
        keep = []
        for od in pend:
            tk, b, k = od
            if tk in openp or b + k >= ends_of[b]:
                continue
            q = b + k
            if D[q] != t:
                keep.append(od); continue
            if l[q] <= l[b] and c[q] > o[q]:
                if len(openp) < 10:
                    att += 1
                    if mode == "CAP" and cluster_full(q, [p["j"] for p in openp.values()]):
                        skip += 1; continue
                    if mode == "PLACEBO" and rng.random() < p_skip:
                        skip += 1; continue
                    eq = cash + sum(p["sh"] * c[p["j"]] for p in openp.values()); val = min(eq / 10, cash); e = c[q] * (1 + S_)
                    if val > 0:
                        xq, r = exit_path(q, b); cash -= val
                        openp[tk] = {"sh": val / e, "xq": xq, "xd": D[xq], "r": r, "val": val, "j": q}
                continue
            if k < 5:
                keep.append((tk, b, k + 1))
        pend = keep
        for tk in [k_ for k_, p in openp.items() if p["xd"] == t]:
            p = openp.pop(tk); cash += p["val"] * (1 + p["r"])
        for p in openp.values():
            j = p["j"]
            while j + 1 <= p["xq"] and D[j + 1] <= t:
                j += 1
            p["j"] = j
        eq_curve.append((t, cash + sum(p["sh"] * c[p["j"]] for p in openp.values()), len(openp)))
        if t in CAND:
            held = set(openp) | {x[0] for x in pend}; room = 20 - len(pend)
            for tk, b in CAND[t]:
                if room <= 0:
                    break
                if tk in held:
                    continue
                pend.append((tk, int(b), 1)); held.add(tk); room -= 1
    E = pd.DataFrame(eq_curve, columns=["d", "eq", "n_open"]); s = E.set_index("d")["eq"]; r = s.pct_change().dropna()
    yr = s.groupby(s.index.str[:4]).agg(lambda x: x.iloc[-1]); yr = (yr / yr.shift(1).fillna(s.iloc[0]) - 1) * 100
    return {"cagr": float(((s.iloc[-1] / s.iloc[0]) ** (252 / len(s)) - 1) * 100), "max_dd": float((s / s.cummax() - 1).min() * 100),
            "sharpe": float(r.mean() / r.std() * np.sqrt(252)), "skip_share": skip / max(att, 1), "attempts": att,
            "avg_open": float(E.n_open.mean()), "worst_year": float(yr.min()), "y2008": float(yr.get("2008", np.nan)), "y2020": float(yr.get("2020", np.nan))}


def cand(seed):
    S2 = A.assign(rk=np.random.default_rng(seed).random(len(A))).sort_values(["d", "tier", "negmed", "negev", "rk"]).drop_duplicates(["ticker", "d"])
    return {d: g[["ticker", "i"]].to_numpy() for d, g in S2.groupby("d", sort=False)}


def q(x, p):
    return round(float(np.percentile(x, p)), 3)


OUT = {"seal": SEAL, "windows": {}}
CANDS = {sd: cand(sd) for sd in range(1, 26)}
for w, (lo, hi) in WIN.items():
    per = []
    for sd in range(1, 26):
        b = simulate(CANDS[sd], lo, hi, "BASE"); cp = simulate(CANDS[sd], lo, hi, "CAP")
        pl = simulate(CANDS[sd], lo, hi, "PLACEBO", p_skip=cp["skip_share"], rng=np.random.default_rng(1000 + sd))
        per.append({"seed": sd, "BASE": b, "CAP": cp, "PLACEBO": pl})
        log(w, "seed", sd, "BASE dd/sh/cagr", round(b["max_dd"], 1), round(b["sharpe"], 2), round(b["cagr"], 1),
            "CAP", round(cp["max_dd"], 1), round(cp["sharpe"], 2), round(cp["cagr"], 1), "skip", round(cp["skip_share"], 3),
            "PLC", round(pl["max_dd"], 1), round(pl["sharpe"], 2), round(pl["cagr"], 1))
        if w == "MINE" and sd == 5:   # first test on the first 5 seeds
            sk = np.median([x["CAP"]["skip_share"] for x in per]); dd = np.median([x["CAP"]["max_dd"] - x["BASE"]["max_dd"] for x in per])
            OUT["first_test"] = {"seeds": 5, "skip_share_median": round(float(sk), 4), "dMaxDD_median": round(float(dd), 2),
                                 "STOP": bool(sk < 0.05 or dd < 3.0)}
            log("first test", OUT["first_test"])
            if OUT["first_test"]["STOP"]:
                break
    W = {}
    for arm in ("BASE", "CAP", "PLACEBO"):
        W[arm] = {m: {"median": q([x[arm][m] for x in per], 50), "p10": q([x[arm][m] for x in per], 10), "p90": q([x[arm][m] for x in per], 90)}
                  for m in ("max_dd", "sharpe", "cagr", "skip_share", "avg_open", "worst_year", "y2008", "y2020")}
    for arm in ("CAP", "PLACEBO"):
        W[f"d_{arm}"] = {m: q([x[arm][m] - x["BASE"][m] for x in per], 50) for m in ("max_dd", "sharpe", "cagr")}
    W["n_seeds"] = len(per); OUT["windows"][w] = W
    if OUT.get("first_test", {}).get("STOP"):
        break
if not OUT.get("first_test", {}).get("STOP"):
    m, v = OUT["windows"]["MINE"], OUT["windows"]["VERIFY"]
    h1 = all(x["d_CAP"]["max_dd"] >= 5 and x["d_CAP"]["max_dd"] > x["d_PLACEBO"]["max_dd"] for x in (m, v))
    h2 = all(x["d_CAP"]["sharpe"] >= -0.05 and x["d_CAP"]["cagr"] >= -1 for x in (m, v))
    OUT["tests"] = {"H1": "PASS" if h1 else "FAIL", "H2": "PASS" if h2 else "FAIL"}
    OUT["verdict"] = "SUPPORTED" if h1 and h2 else "NULL"
else:
    OUT["verdict"] = "NULL (first-test STOP)"
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
log("verdict", OUT["verdict"], OUT.get("tests"), {w: {k: OUT["windows"][w].get(k) for k in ("d_CAP", "d_PLACEBO")} for w in OUT["windows"]})
