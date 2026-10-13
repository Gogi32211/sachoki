"""SEQ3_TURN_V1 — sealed spec; VERIFY read once."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); S = os.path.dirname(H); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend")
from studio.paths import db_path
from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
cache = f"{H}/frame.parquet"
if not os.path.exists(cache):
    a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, high h, low l, close c, atr_14 atr,
        coalesce(t_sig,'') t, coalesce(z_sig,'') z, coalesce(rsi2_state,'') r2, coalesce(bar_gap_range,'') gr
        FROM bars WHERE universe<>'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
    Kf = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d FROM bars WHERE close>=5 AND universe<>'index'
      QUALIFY row_number() OVER (PARTITION BY ticker,date ORDER BY {U})=1 ORDER BY ticker,date""").fetchdf(); a.close()
    log("db", len(B))
    tk = B.ticker.to_numpy(); n = len(B); h = B.h.to_numpy(float); l = B.l.to_numpy(float); c = B.c.to_numpy(float); atr = B.atr.to_numpy(float)
    def sh(x, k, fill):  # x[t+k] within ticker, else fill
        y = np.full(n, fill, dtype=float)
        if k > 0: ok = np.r_[tk[k:] == tk[:-k], [False] * k]; y[:-k] = np.where(ok[:-k], x[k:], fill)
        else: k2 = -k; ok = np.r_[[False] * k2, tk[k2:] == tk[:-k2]]; y[k2:] = np.where(ok[k2:], x[:-k2], fill)
        return y
    up = c + 2 * atr; dn = c - 2 * atr
    first_up = np.full(n, 99); first_dn = np.full(n, 99); valid = np.ones(n, bool)
    for k in range(1, 21):
        hk = sh(h, k, np.nan); lk = sh(l, k, np.nan); valid &= np.isfinite(hk)
        first_up = np.where((first_up == 99) & (hk >= up), k, first_up); first_dn = np.where((first_dn == 99) & (lk <= dn), k, first_dn)
    y = ((first_up < first_dn) & (first_up < 99)).astype(float); y[~valid | ~np.isfinite(atr) | (atr <= 0)] = np.nan
    g = B.groupby("ticker", sort=False)
    prev10l = g.l.transform(lambda s: s.shift(1).rolling(10, min_periods=10).min()).to_numpy(); prev10h = g.h.transform(lambda s: s.shift(1).rolling(10, min_periods=10).max()).to_numpy()
    nl = l < prev10l; nh = h > prev10h
    nl3 = nl | (sh(nl.astype(float), -1, 0) > 0) | (sh(nl.astype(float), -2, 0) > 0); nh3 = nh | (sh(nh.astype(float), -1, 0) > 0) | (sh(nh.astype(float), -2, 0) > 0)
    hi20 = g.c.transform(lambda s: s.rolling(20, min_periods=20).max()).to_numpy(); lo20 = g.l.transform(lambda s: s.rolling(20, min_periods=20).min()).to_numpy()
    pos20 = (c - lo20) / (hi20 - lo20)
    d_ = np.where(B.t.to_numpy() != "", "T", np.where(B.z.to_numpy() != "", "Z", ""))
    r2 = B.r2.to_numpy().astype(str); r2 = np.where(np.isin(r2, ["R2L", "R2X", "R2H", "R2D"]), r2, "-")
    gp = np.where(pd.Series(B.gr).str.startswith(("G2", "G3")).to_numpy(), "G", "-")
    tok = pd.Series(d_).astype(str) + "." + r2 + "." + gp; tok = np.where(d_ == "", "", tok.to_numpy())
    tok1 = np.r_[[""], tok[:-1]]; tok2 = np.r_[["", ""], tok[:-2]]
    same2 = np.r_[[False, False], tk[2:] == tk[:-2]]
    seq = np.where(same2 & (tok != "") & (tok1 != "") & (tok2 != ""), pd.Series(tok2).astype(str) + "|" + tok1 + "|" + tok, "")
    F = pd.DataFrame({"ticker": tk, "d": B.d.to_numpy(), "c": c, "atr": atr, "y": y, "pos20": pos20, "nl3": nl3, "nh3": nh3, "seq": seq, "last": tok})
    F = F[(F.c >= 21) & (F.d >= "2021-10-01") & F.y.notna() & (F.seq != "") & (F.nl3 | F.nh3)].reset_index(drop=True)
    CS = pd.read_parquet(f"{S}/conf_oos/scored.parquet", columns=["d", "hav", "xbook"])
    ix = CS.index.to_numpy(); ix = ix[ix < len(Kf)]; CS = CS.iloc[:len(ix)]
    align = (Kf.d.to_numpy()[ix] == CS.d.astype(str).str[:10].to_numpy()).mean(); log("xbook alignment", round(align, 4))
    if align > 0.999:
        CS["ticker"] = Kf.ticker.to_numpy()[ix]; CS["d"] = CS.d.astype(str).str[:10]
        F = F.merge(CS[CS.hav & CS.xbook.notna()][["ticker", "d", "xbook"]], on=["ticker", "d"], how="left")
    else:
        F["xbook"] = np.nan; log("xbook SKIPPED: scored.parquet index no longer aligns with the DB (nightly update added rows)")
    F.to_parquet(cache, index=False); log("frame", F.shape)
F = pd.read_parquet(cache)
d = F.d.to_numpy(); yr = np.array([x[:4] for x in d]); MINE = d <= "2023-12-31"; VER = ~MINE
F["atrp"] = F.atr / F.c
pq_ = np.quantile(F.pos20[MINE].dropna(), [.2, .4, .6, .8]); aq = np.quantile(F.atrp[MINE], [1/3, 2/3])
st = (np.digitize(F.pos20.fillna(0), pq_) * 1000 + F.nl3.astype(int) * 500 + F.nh3.astype(int) * 250 + np.digitize(F.atrp, aq) * 10 + (yr.astype(int) - 2021)).to_numpy()
y = F.y.to_numpy(); xb = F.xbook.to_numpy(); tk = F.ticker.to_numpy(); seqv = F.seq.to_numpy(); lastv = F["last"].to_numpy()
days, dix = np.unique(d, return_inverse=True)
blocks = {"BOTTOM": F.nl3.to_numpy(), "TOP": F.nh3.to_numpy()}
log("rows", len(F), "MINE", int(MINE.sum()), "VER", int(VER.sum()), "P(UP) MINE %.3f VER %.3f" % (y[MINE].mean(), y[VER].mean()))
cells = []
for bn, bm in blocks.items():
    vc = pd.Series(seqv[bm & MINE]).value_counts(); cells += [(bn, s) for s, n_ in vc.items() if n_ >= 300]
k = len(cells); Q = 0.05 / k / 2 * 100; rng = np.random.default_rng(1017); log("k =", k, {b: sum(1 for c_ in cells if c_[0] == b) for b in blocks})
def base_map(mask, keys):
    e = pd.Series(y[mask]).groupby(keys[mask]).mean(); return pd.Series(keys).map(e).to_numpy()
WIN = {"MINE": MINE, "VER": VER, **{yy: yr == yy for yy in ("2022", "2023", "2024", "2025", "2026")}}
base = {}; base_last = {}
for bn, bm in blocks.items():
    kl = pd.Series(st).astype(str).str.cat(pd.Series(lastv), sep="#").to_numpy()
    for wn, wm in WIN.items():
        base[(bn, wn)] = base_map(bm & wm, st); base_last[(bn, wn)] = base_map(bm & wm, kl)
def lift(mask, e):
    s = mask & np.isfinite(e); return y[s].sum() / max(e[s].sum(), 1e-9)
def lift_ci(mask, e):
    s = mask & np.isfinite(e); ys = np.bincount(dix[s], weights=y[s], minlength=len(days)); es = np.bincount(dix[s], weights=e[s], minlength=len(days))
    keep = es > 0; ys, es = ys[keep], es[keep]; I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / es[I].sum(1)
    return np.percentile(bs, [Q, 100 - Q])
def xdiff(mask, bm, win):
    ok = bm & win & np.isfinite(xb); Z = pd.DataFrame({"st": st[ok], "g": mask[ok].astype(int), "x": xb[ok], "dd": dix[ok]})
    scs, sidx = np.unique(Z.st, return_inverse=True); dd, ddx = np.unique(Z.dd, return_inverse=True)
    ss = np.zeros((len(dd), len(scs), 2)); nn = np.zeros_like(ss); np.add.at(ss, (ddx, sidx, Z.g), Z.x); np.add.at(nn, (ddx, sidx, Z.g), 1)
    def est(Sx, Nx):
        mA = Sx[..., 1] / np.maximum(Nx[..., 1], 1); mB = Sx[..., 0] / np.maximum(Nx[..., 0], 1)
        w = np.where((Nx[..., 1] > 0) & (Nx[..., 0] > 0), Nx[..., 1] * Nx[..., 0] / np.maximum(Nx[..., 1] + Nx[..., 0], 1), 0)
        return ((mA - mB) * w).sum(-1) / np.maximum(w.sum(-1), 1e-12)
    return est(ss.sum(0), nn.sum(0)) * 100
rows = []
for bn, s in cells:
    bm = blocks[bn]; m = bm & (seqv == s); nM, nV = int((m & MINE).sum()), int((m & VER).sum())
    r = {"block": bn, "seq": s, "nM": nM, "nV": nV, "pM": y[m & MINE].mean(), "liftM": lift(m & MINE, base[(bn, "MINE")])}
    if nV >= 20:
        lo, hi = lift_ci(m & VER, base[(bn, "VER")]); lv = lift(m & VER, base[(bn, "VER")])
        yrs = {yy: lift(m & (yr == yy), base[(bn, yy)]) if (m & (yr == yy)).sum() >= 20 else np.nan for yy in ("2022", "2023", "2024", "2025", "2026")}
        side = np.sign(lv - 1); ys_ = [v for v in yrs.values() if np.isfinite(v)]
        flood = pd.Series(tk[m & VER]).value_counts(normalize=True).iloc[0]
        r.update(pV=y[m & VER].mean(), liftV=lv, lo=lo, hi=hi, **yrs, flood=flood)
        r["PASS"] = bool((lo > 1 or hi < 1) and sum(np.sign(v - 1) == side for v in ys_) >= 4 and nV >= 200 and flood <= 0.2)
        if r["PASS"]:
            ll = lift(m & VER, base_last[(bn, "VER")]); lo2, hi2 = lift_ci(m & VER, base_last[(bn, "VER")])
            r.update(vs_last=ll, vl_lo=lo2, vl_hi=hi2, ADDS=bool(lo2 > 1 or hi2 < 1), xdV=xdiff(m, bm, VER))
    rows.append(r)
T = pd.DataFrame(rows); T.to_parquet(f"{H}/result.parquet", index=False)
pd.set_option("display.width", 280); pd.set_option("display.max_rows", 500)
P = T[T.PASS == True].sort_values(["block", "liftV"], ascending=[True, False])
print(P.round(3).to_string(index=False)); print("k", k, "PASS", int(T.PASS.sum()), "ADDS", int(P.ADDS.sum()) if len(P) else 0)
