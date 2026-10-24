"""WEEKLY_CTX_V1 — does the previous week's context change a daily EDGE fire? (k=3) See spec.json."""
import os, sys, json, hashlib, runpy, datetime as dt
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import numpy as np, pandas as pd, duckdb
from common import Book, edge_fires, ci_mean, ci_diff, window, MINE, VERIFY, R, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
import turn_pct as TP, edge_replay as ER
from tc_events import weekly_bars

LVL = 100 - 5 / 3
Bk = Book(); rng = Bk.rng; D = Bk.D
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i").reset_index(drop=True)
F["adj"] = Bk.adj(F.i.to_numpy()); F = F[np.isfinite(F.adj)].reset_index(drop=True)


def wkey(dates):
    iso = pd.to_datetime(pd.Series(dates)).dt.isocalendar()
    return (iso.year.astype(int) * 100 + iso.week.astype(int)).to_numpy()


fd = pd.to_datetime(F.d)
F["ctx"] = wkey(fd - pd.to_timedelta(fd.dt.weekday, unit="D") - pd.Timedelta(days=7))      # previous ISO week
log("fires", len(F))

# ── A: 🔄+W rank of the context week (TURN_W_V1 MINE-only fit) ───────────────────────────────────────────
sys.argv = ["run.py", "0f555ee59c7a9208"]
g = runpy.run_path(os.path.join(RO, "turn_w_v1", "run.py"))
Mw = g["model"]; edges = Mw["pos20_edges"]
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
DB = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v FROM bars
    WHERE universe<>'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
W = []
for tk, gg in DB.groupby("ticker", sort=False):
    w = weekly_bars(gg.d.to_numpy(), gg.o.to_numpy(float), gg.h.to_numpy(float), gg.l.to_numpy(float), gg.c.to_numpy(float), gg.v.to_numpy(float))
    if len(w) < 25: continue
    X = TP.weekly_inputs(w)
    st = TP.w_location_codes(X.h, X.l, X.c, edges)
    p1 = TP.w_turn_p(st, TP.w_state_codes(X.vrel, X.v, X.vprev), Mw)
    p2 = TP.plus_p(st, p1, TP.w_features(X), Mw["plus"])
    ok = (st >= 0) & np.isfinite(p1)
    dv = (pd.Series(gg.c.to_numpy(float) * gg.v.to_numpy(float)).groupby(wkey(gg.d.to_numpy())).mean())
    k = wkey(X.d)
    W.append(pd.DataFrame({"ticker": tk, "k": k, "d": X.d, "c": X.c, "dv": dv.reindex(k).to_numpy(), "p2": np.where(ok, p2, np.nan)}))
W = pd.concat(W, ignore_index=True); del DB
mine_p = W.p2[(W.c >= 5) & (W.dv >= 5e6) & (W.d >= MINE[0]) & (W.d <= MINE[1]) & W.p2.notna()]
redges = np.quantile(mine_p, np.arange(0.1, 1.0, 0.1))
W["rank"] = np.where(W.p2.notna(), np.digitize(W.p2, redges) + 1, np.nan)
F = F.merge(W[["ticker", "k", "rank"]].rename(columns={"k": "ctx"}), on=["ticker", "ctx"], how="left")
log("A ranks attached", int(F["rank"].notna().sum()))

# ── B: ⚖️W of the context week (union of stored window letters over the week's sessions) ───────────────────
EV = pd.read_parquet(f"{R}/data/evidence.parquet", columns=["ticker", "date", "ev_ax"])
EV["k"] = wkey(EV.date.astype(str).str[:10]); EV["ev_ax"] = EV.ev_ax.fillna("")
EW = EV.groupby(["ticker", "k"]).ev_ax.agg(lambda s: len(set("".join(s)))).rename("evw").reset_index()
F = F.merge(EW.rename(columns={"k": "ctx"}), on=["ticker", "ctx"], how="left"); del EV
log("B evw attached", int(F.evw.notna().sum()))

# ── C: the fire's own code(s) on the context week's weekly bar ────────────────────────────────────────────
M = pd.read_parquet(f"{H}/weekly_edge_masks.parquet")
M["k"] = wkey(pd.to_datetime(M.date) + pd.Timedelta(days=1))      # studio_1w stamps the Sunday BEFORE the week
codes_w = {}
for code, col in ER.DISPLAY_SETUPS:
    if col in M.columns:
        m = M[col].fillna(False).astype(bool).to_numpy()
        for tk, k in zip(M.ticker.to_numpy()[m], M.k.to_numpy()[m]):
            codes_w.setdefault((tk, int(k)), []).append(code)
codes_w = {key: set(ER._collapse_codes(v)) for key, v in codes_w.items()}
weekly_codes = set().union(*codes_w.values()) if codes_w else set()
fc = F.codes.str.split()
F["c_elig"] = [bool(set(x) & weekly_codes) for x in fc]
F["c_hit"] = [bool(set(x) & codes_w.get((tk, int(k)), set())) for x, tk, k in zip(fc, F.ticker, F.ctx)]
log("C eligible", int(F.c_elig.sum()), "hits", int(F.c_hit.sum()))


def contrast(sub, flag):
    d, x, f = sub.d.to_numpy(), sub.adj.to_numpy(), flag
    out = {}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w); lvl = LVL if nm == "VERIFY" else 95
        out[nm] = dict(diff_ci=ci_diff(rng, x[m & f], d[m & f], x[m & ~f], d[m & ~f], lvl),
                       with_=ci_mean(rng, x[m & f], d[m & f]), without=ci_mean(rng, x[m & ~f], d[m & ~f]),
                       n_with=int((m & f).sum()), n_without=int((m & ~f).sum()))
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["VERIFY_years"] = {y: round(float(np.nanmean(x[mv & f & (y4 == y)]) - np.nanmean(x[mv & ~f & (y4 == y)])), 3) for y in ("2024", "2025", "2026")}
    b = Bk.band[sub.i.to_numpy()]
    out["VERIFY_bands"] = {lab: ci_diff(rng, x[mv & f & (b == k)], d[mv & f & (b == k)], x[mv & ~f & (b == k)], d[mv & ~f & (b == k)])
                           for k, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+"))}
    v = out["VERIFY"]["diff_ci"]; s = np.sign(v[0]); excl = v[1] > 0 or v[2] < 0
    out["verdict"] = dict(PASS=bool(excl and np.sign(out["MINE"]["diff_ci"][0]) == s and sum(np.sign(z) == s for z in out["VERIFY_years"].values()) >= 2),
                          direction="+" if s > 0 else "−", verify_ci_excludes_0=bool(excl))
    return out


res = {"seal": SEAL, "n_fires": len(F)}
A = F[F["rank"].notna()].reset_index(drop=True); res["A"] = contrast(A, (A["rank"] >= 8).to_numpy())
Bs = F[F.evw.notna()].reset_index(drop=True); res["B"] = contrast(Bs, (Bs.evw >= 5).to_numpy())
C = F[F.c_elig].reset_index(drop=True); res["C"] = contrast(C, C.c_hit.to_numpy())
# descriptive ladders (VERIFY)
V = F[F.d >= VERIFY[0]]
res["A_ladder_verify"] = {int(r): ci_mean(rng, s.adj.to_numpy(), s.d.to_numpy()) + [len(s)] for r, s in V[V["rank"].notna()].groupby("rank")}
res["B_ladder_verify"] = {int(r): ci_mean(rng, s.adj.to_numpy(), s.d.to_numpy()) + [len(s)] for r, s in V[V.evw.notna()].groupby("evw")}
fam = C.assign(code=C.codes.str.split()).explode("code"); fam = fam[(fam.d >= VERIFY[0]) & fam.code.isin(weekly_codes)]
res["C_family_verify"] = {c_: dict(n=len(s), hit_share=round(float(s.c_hit.mean()), 3),
                                   diff=ci_diff(rng, s.adj.to_numpy()[s.c_hit.to_numpy()], s.d.to_numpy()[s.c_hit.to_numpy()],
                                                s.adj.to_numpy()[~s.c_hit.to_numpy()], s.d.to_numpy()[~s.c_hit.to_numpy()]))
                          for c_, s in fam.groupby("code") if len(s) >= 2000}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for t in ("A", "B", "C"):
    r = res[t]; print(f"\n## {t}  {r['verdict']}")
    for k_, v_ in r.items():
        if k_ != "verdict": print(f"   {k_}: {v_}")
for k_ in ("A_ladder_verify", "B_ladder_verify", "C_family_verify"):
    print(f"\n## {k_}"); [print(f"   {a_}: {b_}") for a_, b_ in res[k_].items()]
