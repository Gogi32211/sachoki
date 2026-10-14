"""PD_SEQ_V1 — sealed spec; VERIFY read once."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); S = os.path.dirname(H); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend")
from studio.paths import db_path
from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
END = "2026-09-10"; cache = f"{H}/frame.parquet"
CODES = ["PU", "PUP", "PUU", "DU", "DUU", "DUP"]; BULL = {"PU", "PUP", "PUU"}

@njit(cache=True)
def pathsim(o, h, l, c, atrp, starts, ends, short, S_):
    n = len(o); ps = np.full(n, np.nan)
    for k in range(len(starts)):
        i, j = starts[k], ends[k] - 1
        for b in range(i, j):
            e = o[b + 1]
            if not (e > 0): continue
            tr = atrp[b] * 12.0
            if not (tr == tr): continue
            tr = min(max(tr, 0.15), 0.60)
            end = min(b + 61, j + 1); r = np.nan; done = False
            if not short:
                e2 = e * (1 + S_); pk = e2; hd = e2 * 0.85
                for q in range(b + 1, end):
                    if q > b + 1 and o[q] <= hd: r = o[q] / e2 - 1 - S_; done = True; break
                    if l[q] <= hd: r = -0.15 - S_; done = True; break
                    pk = max(pk, h[q]); ts = pk * (1 - tr)
                    if q > b + 1 and o[q] <= ts: r = o[q] / e2 - 1 - S_; done = True; break
                    if l[q] <= ts: r = ts / e2 - 1 - S_; done = True; break
                ps[b] = r if done else c[end - 1] / e2 - 1 - S_
            else:
                e2 = e * (1 - S_); tr_ = e2; hd = e2 * 1.15
                for q in range(b + 1, end):
                    if q > b + 1 and o[q] >= hd: r = 1 - o[q] / e2 - S_; done = True; break
                    if h[q] >= hd: r = -0.15 - S_; done = True; break
                    tr_ = min(tr_, l[q]); ts = tr_ * (1 + tr)
                    if q > b + 1 and o[q] >= ts: r = 1 - o[q] / e2 - S_; done = True; break
                    if h[q] >= ts: r = 1 - ts / e2 - S_; done = True; break
                ps[b] = r if done else 1 - c[end - 1] / e2 - S_
    return ps

if not os.path.exists(cache):
    a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, rsi_14 rsi
        FROM bars WHERE universe<>'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf(); a.close()
    log("db", len(B)); tk = B.ticker.to_numpy(); n = len(B)
    o = B.o.to_numpy(float); h = B.h.to_numpy(float); l = B.l.to_numpy(float); c = B.c.to_numpy(float); atr = B.atr.to_numpy(float)
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
    def sh(x, k, fill):
        y = np.full(n, fill, dtype=float); ok = np.r_[tk[k:] == tk[:-k], [False] * k]; y[:-k] = np.where(ok[:-k], x[k:], fill); return y
    first_up = np.full(n, 99); first_dn = np.full(n, 99); valid = np.ones(n, bool)
    for k in range(1, 21):
        hk = sh(h, k, np.nan); lk = sh(l, k, np.nan); valid &= np.isfinite(hk)
        first_up = np.where((first_up == 99) & (hk >= c + 2 * atr), k, first_up); first_dn = np.where((first_dn == 99) & (lk <= c - 2 * atr), k, first_dn)
    y = ((first_up < first_dn) & (first_up < 99)).astype(float); y[~valid | ~(atr > 0)] = np.nan
    c20 = sh(c, 20, np.nan); r20 = (c20 - c) / atr
    atrp = atr / c
    ps_l = pathsim(o, h, l, c, atrp, starts, ends, False, 0.0015); ps_s = pathsim(o, h, l, c, atrp, starts, ends, True, 0.0015); log("path-sims done")
    g = B.groupby("ticker", sort=False)
    hi20 = g.c.transform(lambda s: s.rolling(20, min_periods=20).max()).to_numpy(); lo20 = g.l.transform(lambda s: s.rolling(20, min_periods=20).min()).to_numpy()
    e20 = g.c.transform(lambda s: s.ewm(span=20, adjust=False).mean()).to_numpy(); e50 = g.c.transform(lambda s: s.ewm(span=50, adjust=False).mean()).to_numpy(); e89 = g.c.transform(lambda s: s.ewm(span=89, adjust=False).mean()).to_numpy()
    ctx = np.where(e50 <= e89, 0, np.where(e20 > e50, 1, 2))   # 0 trend down · 1 up intact · 2 up pullback (U context); for bear codes mirrored meaning
    F = pd.DataFrame({"ticker": tk, "d": B.d.to_numpy(), "c": c, "o": o, "l": l, "atr": atr, "rsi": B.rsi.to_numpy(float), "y": y, "r20": r20, "ps_l": ps_l, "ps_s": ps_s,
                      "pos20": (c - lo20) / (hi20 - lo20), "atrp": atrp, "body": (c - o) / atr, "ctx": ctx})
    P = pd.read_parquet(f"{R}/data/pd_seq.parquet"); P = P.rename(columns={"date": "d"})
    F = F.merge(P, on=["ticker", "d"], how="left")
    E = pd.read_parquet(f"{R}/data/evidence.parquet", columns=["ticker", "date", "ev_n"]).rename(columns={"date": "d"})
    F = F.merge(E, on=["ticker", "d"], how="left")
    CS = pd.read_parquet(f"{S}/conf_oos/scored_tk.parquet", columns=["ticker", "d", "hav", "xbook"]); CS["d"] = CS.d.astype(str).str[:10]
    F = F.merge(CS[CS.hav][["ticker", "d", "xbook"]], on=["ticker", "d"], how="left")
    # same-day mean removal for the path-sims (day-level excess, like xbook)
    for col in ("ps_l", "ps_s"):
        F[col + "_x"] = F[col] - F.groupby("d")[col].transform("mean")
    F = F[(F.c >= 21) & (F.d >= "2021-10-01") & (F.d <= END) & F.y.notna()].reset_index(drop=True)
    F.to_parquet(cache, index=False); log("frame", F.shape)
F = pd.read_parquet(cache)
d = F.d.to_numpy(); yr = np.array([x[:4] for x in d]); MINE = d <= "2023-12-31"; VER = ~MINE
pq_ = np.quantile(F.pos20[MINE].dropna(), [.2, .4, .6, .8]); bq = np.quantile(F.body[MINE].dropna(), [.25, .5, .75]); aq = np.quantile(F.atrp[MINE].dropna(), [1/3, 2/3])
st = (np.digitize(F.pos20.fillna(0), pq_) * 1000 + np.digitize(F.body.fillna(0), bq) * 100 + np.digitize(F.atrp.fillna(0), aq) * 10 + (yr.astype(int) - 2021)).astype(int)
y = F.y.to_numpy(); r20 = F.r20.to_numpy(); tk = F.ticker.to_numpy(); days, dix = np.unique(d, return_inverse=True)
for k_ in CODES: F[k_] = (F.pd_bull.fillna("").str.contains(k_) if k_ in BULL else F.pd_bear.fillna("").str.contains(k_)).to_numpy()
log("rows", len(F), "fires VERIFY", {k_: int((F[k_] & VER).sum()) for k_ in CODES}, "P(UP) base MINE %.3f VER %.3f" % (y[MINE].mean(), y[VER].mean()))
K = 12; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(1019)
def base_of(win): e = pd.Series(y[win]).groupby(st[win]).mean(); return pd.Series(st).map(e).to_numpy()
def lift(m, e): s = m & np.isfinite(e); return y[s].sum() / max(e[s].sum(), 1e-9)
def lift_ci(m, e):
    s = m & np.isfinite(e); ys = np.bincount(dix[s], weights=y[s], minlength=len(days)); es = np.bincount(dix[s], weights=e[s], minlength=len(days))
    keep = es > 0; ys, es = ys[keep], es[keep]; I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / es[I].sum(1); return np.percentile(bs, [Q, 100 - Q])
def est(Sx, Nx):
    mA = Sx[..., 1] / np.maximum(Nx[..., 1], 1); mB = Sx[..., 0] / np.maximum(Nx[..., 0], 1)
    w = np.where((Nx[..., 1] > 0) & (Nx[..., 0] > 0), Nx[..., 1] * Nx[..., 0] / np.maximum(Nx[..., 1] + Nx[..., 0], 1), 0)
    return ((mA - mB) * w).sum(-1) / np.maximum(w.sum(-1), 1e-12)
def sdiff(m, win, val, nboot=300):
    ok = win & np.isfinite(val); sc, sidx = np.unique(st[ok], return_inverse=True); dd, ddx = np.unique(dix[ok], return_inverse=True)
    gg = m[ok].astype(int); ss = np.zeros((len(dd), len(sc), 2)); nn = np.zeros_like(ss)
    np.add.at(ss, (ddx, sidx, gg), val[ok]); np.add.at(nn, (ddx, sidx, gg), 1); pt = est(ss.sum(0), nn.sum(0))
    if nboot == 0: return pt, np.nan, np.nan
    I = rng.integers(0, len(ss), (nboot, len(ss))); bs = np.array([est(ss[i].sum(0), nn[i].sum(0)) for i in I]); return pt, *np.percentile(bs, [Q, 100 - Q])
eV = base_of(VER); eM = base_of(MINE); eY = {yy: base_of(yr == yy) for yy in ("2022", "2023", "2024", "2025", "2026")}
rows = []
xb = F.xbook.to_numpy(); psl = F.ps_l_x.to_numpy(); pss = F.ps_s_x.to_numpy()
for k_ in CODES:
    m = F[k_].to_numpy(); bull = k_ in BULL; nV = int((m & VER).sum()); flood = pd.Series(tk[m & VER]).value_counts(normalize=True).iloc[0]
    lv = lift(m & VER, eV); lo, hi = lift_ci(m & VER, eV); yrs = {yy: lift(m & (yr == yy), eY[yy]) for yy in eY}
    side_ok = sum((v > 1) == bull for v in yrs.values()) >= 4
    rows.append({"code": k_, "test": "P(UP first) lift", "nM": int((m & MINE).sum()), "nV": nV, "rawV": y[m & VER].mean(), "MINE": lift(m & MINE, eM), "VERIFY": lv, "lo": lo, "hi": hi, **yrs, "flood": flood,
                 "PASS": bool(((lo > 1) if bull else (hi < 1)) and side_ok and nV >= 500 and flood <= 0.2)})
    pt = sdiff(m, MINE, r20, 0)[0]; pv, lo2, hi2 = sdiff(m, VER, r20); yrs2 = {yy: sdiff(m, yr == yy, r20, 0)[0] for yy in eY}
    side_ok2 = sum((v > 0) == bull for v in yrs2.values()) >= 4
    rows.append({"code": k_, "test": "r20/ATR diff", "nM": int((m & MINE).sum()), "nV": nV, "rawV": np.nanmean(r20[m & VER]), "MINE": pt, "VERIFY": pv, "lo": lo2, "hi": hi2, **yrs2, "flood": flood,
                 "PASS": bool(((lo2 > 0) if bull else (hi2 < 0)) and side_ok2 and nV >= 500 and flood <= 0.2)})
    # descriptive path-sims (VERIFY)
    rows.append({"code": k_, "test": "xbook LONG pp (desc)", "nV": int((m & VER & np.isfinite(xb)).sum()), "VERIFY": np.nanmean(xb[m & VER]) * 100, "MINE": np.nanmean(xb[m & MINE]) * 100})
    rows.append({"code": k_, "test": "SHORT path-sim excess pp (desc)", "nV": int((m & VER & np.isfinite(pss)).sum()), "VERIFY": np.nanmean(pss[m & VER]) * 100, "MINE": np.nanmean(pss[m & MINE]) * 100,
                 "win%": float((pss[m & VER] > 0).mean() * 100)})
T = pd.DataFrame(rows); T.to_parquet(f"{H}/result.parquet", index=False)
pd.set_option("display.width", 260); pd.set_option("display.max_rows", 200); print(T.round(3).to_string(index=False)); print("PASS", int(T.PASS.fillna(False).sum()), "/", K)
# descriptive cuts (VERIFY): raw P(UP) and lift by context / RSI band / ev_n
rsi = F.rsi.to_numpy(float); ctx = F.ctx.to_numpy(); evn = F.ev_n.to_numpy(float)
rb = np.select([rsi < 35, rsi < 50, rsi < 65], [0, 1, 2], 3); eb = np.select([evn <= 1, evn <= 3], [0, 1], 2)
print("--- VERIFY lift by cut (n in brackets)")
for k_ in CODES:
    m = F[k_].to_numpy() & VER; line = f"{k_:4s}"
    for name, arr, labs in (("ctx", ctx, ["dn", "up", "pb"]), ("rsi", rb, ["<35", "35-50", "50-65", ">65"]), ("ev", eb, ["0-1", "2-3", "4+"])):
        line += f" | {name}: " + " ".join(f"{lab}={lift(m & (arr == i), eV):.2f}[{int((m & (arr == i)).sum())}]" for i, lab in enumerate(labs))
    print(line)
# PU delay and travel since DU
Fv = F[VER]; g = Fv.groupby("ticker", sort=False)
du_idx = np.where(Fv.DU.to_numpy(), np.arange(len(Fv)), -1); last_du = pd.Series(du_idx).groupby(Fv.ticker.to_numpy()).cummax().to_numpy()
pu = Fv.PU.to_numpy(); ok = pu & (last_du >= 0)
delay = (np.arange(len(Fv)) - last_du)[ok]
lo_since = np.array([Fv.l.to_numpy()[s:i + 1].min() for s, i in zip(last_du[ok], np.flatnonzero(ok))])
travel = (Fv.c.to_numpy()[ok] - lo_since) / Fv.atr.to_numpy()[ok]
print("PU after DU: n", int(ok.sum()), "delay bars median", float(np.median(delay)), "q25/q75", np.percentile(delay, [25, 75]).tolist(), "| travel from the lowest low since DU to the PU close, ATR: median %.2f q25 %.2f q75 %.2f" % tuple(np.percentile(travel, [50, 25, 75])))
