"""BASE_MANIP_V1 — sealed spec; VERIFY read once."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015

@njit(cache=True)
def trail_ret(o, h, l, c, atrp, b, jend, floor_stop):
    """entry at open[b+1]; returns (ret, exit_idx, stopped_by_floor)."""
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan, b + 1, False
    tr = atrp[b] * 12.0
    if not (tr == tr): return np.nan, b + 1, False
    tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend)
    for q in range(b + 1, end):
        if floor_stop == floor_stop and c[q] < floor_stop:
            return c[q] / e - 1 - S_, q, True
        if q > b + 1 and o[q] <= hd: return o[q] / e - 1 - S_, q, False
        if l[q] <= hd: return -0.15 - S_, q, False
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - S_, q, False
        if l[q] <= ts: return ts / e - 1 - S_, q, False
    return c[end - 1] / e - 1 - S_, end - 1, False

@njit(cache=True)
def episode(o, h, l, c, atr, t0, jend):
    """returns outcome(1 BO,-1 BD,0 TO), end_idx, n_spring, n_up, first_spring_rec, first_up, first_spring_bar"""
    s = max(0, t0 - 25); floor = l[s:t0 + 1].min(); ceil = h[s:t0 + 1].max(); a = atr[t0]
    n_sp = 0; n_up = 0; fsr = -1; fup = -1; fsb = -1; pend_sp = -1
    end = min(t0 + 61, jend); outcome = 0; endi = end - 1
    for q in range(t0 + 1, end):
        if c[q] > ceil + 0.5 * a:
            outcome = 1; endi = q; break
        if c[q] < floor - a:
            ok = False
            for r in range(q + 1, min(q + 4, jend)):
                if c[r] >= floor: ok = True; break
            if not ok:
                outcome = -1; endi = q; break
        if pend_sp >= 0:
            if c[q] >= floor:
                n_sp += 1
                if fsr < 0: fsr = q; fsb = pend_sp
                pend_sp = -1
            elif q - pend_sp >= 3:
                pend_sp = -1
        if l[q] < floor and pend_sp < 0:
            if c[q] >= floor:
                n_sp += 1
                if fsr < 0: fsr = q; fsb = q
            else:
                pend_sp = q
        if h[q] > ceil and c[q] <= ceil:
            n_up += 1
            if fup < 0: fup = q
    return outcome, endi, n_sp, n_up, fsr, fup, fsb, floor, ceil

a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr FROM bars WHERE universe<>'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; ends_of = np.repeat(ends, ends - starts)
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
pos = pd.Series(np.arange(n), index=(tk + "|" + B.d.to_numpy()))
O = pd.read_parquet(f"{R}/data/opportunities_pprtv_fixed_2026-10-11.parquet", columns=["ticker", "sig_date", "sig_close", "family"])
O = O[(O.sig_close >= 21) & (O.sig_date >= "2021-10-01") & (O.sig_date <= "2026-09-10")]
O["anchor"] = np.where(O.family.isin(["🧊Coil-Floor", "coil_floor"]), "CF", np.where(O.family == "🎯Confluence≥3", "C3", ""))
O = O[O.anchor != ""].drop_duplicates(["ticker", "sig_date", "anchor"]); O["key"] = O.ticker + "|" + O.sig_date.astype(str).str[:10]
O["idx"] = O.key.map(pos); O = O[O.idx.notna()].reset_index(drop=True); O["idx"] = O.idx.astype(int)
E = pd.read_parquet(f"{R}/data/evidence.parquet", columns=["ticker", "date", "ev_n"]); evmap = pd.Series(E.ev_n.to_numpy(), index=(E.ticker + "|" + E.date).to_numpy()); del E
rows = []
for r in O.itertuples():
    t = r.idx; jend = ends_of[t]
    if t + 2 >= jend: continue
    out, endi, nsp, nup, fsr, fup, fsb, floor, ceil = episode(o, h, l, c, atr, t, jend)
    rA, xA, _ = trail_ret(o, h, l, c, atrp, t, jend, np.nan)
    rB = rC = rD = np.nan
    if fsr >= 0 and fsr + 1 < jend: rB, _, _ = trail_ret(o, h, l, c, atrp, fsr, jend, np.nan)
    if fup >= 0 and fup + 1 < jend: rC, _, _ = trail_ret(o, h, l, c, atrp, fup, jend, np.nan)
    if out == 1 and endi + 1 < jend: rD, _, _ = trail_ret(o, h, l, c, atrp, endi, jend, np.nan)
    rS, xS, stopped = trail_ret(o, h, l, c, atrp, t, jend, floor - atr[t])
    rSR = rS + (rB if (stopped and fsr >= 0 and fsr > xS and np.isfinite(rB)) else 0.0)
    rHALF = 0.5 * rA + (0.5 * rB if np.isfinite(rB) else 0.0)
    ev_sp = evmap.get(f"{r.ticker}|{B.d.iat[fsb]}", np.nan) if fsb >= 0 else np.nan
    rows.append({"anchor": r.anchor, "ticker": r.ticker, "d": r.key[-10:], "outcome": out, "bars": endi - t, "n_sp": nsp, "n_up": nup,
                 "rA": rA, "rB": rB, "rC": rC, "rD": rD, "rS": rS, "stopped": stopped, "rSR": rSR, "rHALF": rHALF, "ev_sp": ev_sp,
                 "sp_bar": (fsb - t) if fsb >= 0 else np.nan, "bo_bar": (endi - t) if out == 1 else np.nan})
F = pd.DataFrame(rows); F.to_parquet(f"{H}/episodes.parquet", index=False)
F["yr"] = F.d.str[:4]; MINE = F.d <= "2023-12-31"; VER = ~MINE
log("episodes", len(F), F.anchor.value_counts().to_dict(), "| outcomes VERIFY %:", (F[VER].outcome.value_counts(normalize=True) * 100).round(1).to_dict())
K = 5; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(1024)
def boot_mean(x, dd):
    days, ix = np.unique(dd, return_inverse=True); ys = np.bincount(ix, weights=x); ns = np.bincount(ix)
    I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / ns[I].sum(1); return float(x.mean()), *np.percentile(bs, [Q, 100 - Q])
def boot_ratio(xa, da, xb, db):
    A = np.unique(da, return_inverse=True); Bq = np.unique(db, return_inverse=True)
    ya = np.bincount(A[1], weights=xa); na = np.bincount(A[1]); yb = np.bincount(Bq[1], weights=xb); nb = np.bincount(Bq[1])
    I = rng.integers(0, len(ya), (1000, len(ya))); J = rng.integers(0, len(yb), (1000, len(yb)))
    bs = (ya[I].sum(1) / na[I].sum(1)) / (yb[J].sum(1) / nb[J].sum(1)); return float(xa.mean() / xb.mean()), *np.percentile(bs, [Q, 100 - Q])
res = {}
for anc in ("CF", "C3", "ALL"):
    G = F if anc == "ALL" else F[F.anchor == anc]; V = G[VER]; bo = (V.outcome == 1).to_numpy(float); dd = V.d.to_numpy()
    print(f"\n===== anchor {anc}: VERIFY episodes {len(V)} | P(BO) {bo.mean():.3f} P(BD) {(V.outcome==-1).mean():.3f} | springs mean {V.n_sp.mean():.2f} upthrusts {V.n_up.mean():.2f} | bars to BO median {np.nanmedian(V.bo_bar):.0f}, first spring at bar {np.nanmedian(V.sp_bar):.0f}")
    for col, lab in (("n_sp", "springs"), ("n_up", "upthrusts")):
        b = np.select([V[col] == 0, V[col] == 1], [0, 1], 2); line = f"  Q1 P(BO) by {lab}: "
        for i, name in enumerate(("0", "1", "2+")):
            m = b == i; line += f"{name}={bo[m].mean():.3f}[{int(m.sum())}] "
        rr = boot_ratio(bo[b == 2], dd[b == 2], bo[b == 0], dd[b == 0]) if (b == 2).sum() >= 30 else (np.nan, np.nan, np.nan)
        yrs = {yy: float(bo[(b == 2) & (V.yr == yy).to_numpy()].mean() / max(bo[(b == 0) & (V.yr == yy).to_numpy()].mean(), 1e-9)) for yy in ("2024", "2025", "2026")}
        print(line + f"| ratio 2+/0 {rr[0]:.3f} [{rr[1]:.3f}, {rr[2]:.3f}] years {dict((k, round(v, 2)) for k, v in yrs.items())}")
    for lab, col in (("B spring−A", "rB"), ("C upthrust−A", "rC"), ("D breakout−A", "rD"), ("HALF−A", "rHALF"), ("STOP_REENTER−A", "rSR")):
        m = V[col].notna() & V.rA.notna(); x = (V[col] - V.rA).to_numpy()[m] * 100; d_ = dd[m]
        if len(x) < 30: print(f"  {lab}: n {len(x)} (thin)"); continue
        pt, lo, hi = boot_mean(x, d_); yrs = {yy: round(float(x[(V.yr.to_numpy()[m] == yy)].mean()), 2) for yy in ("2024", "2025", "2026")}
        base = V[col].to_numpy()[m].mean() * 100; abase = V.rA.to_numpy()[m].mean() * 100
        print(f"  Q2/3 {lab:16s} n {len(x):6d} | {col} {base:+.2f} vs A {abase:+.2f} | Δ {pt:+.2f} [{lo:+.2f}, {hi:+.2f}] years {yrs} | stop-out rate {V.stopped.to_numpy()[m].mean()*100:.1f}%")
    ev = V.ev_sp.to_numpy(float); eb = np.select([ev <= 1, ev <= 3], [0, 1], 2); m = np.isfinite(ev)
    print("  Q5 P(BO) by ⚖️ at the first spring bar:", {name: f"{bo[m & (eb == i)].mean():.3f}[{int((m & (eb == i)).sum())}]" for i, name in enumerate(("0-1", "2-3", "4+"))})
    print("  Q4 MINE check — P(BO) by springs (MINE):", {name: round(float((G[MINE].outcome == 1)[np.select([G[MINE].n_sp == 0, G[MINE].n_sp == 1], [0, 1], 2) == i].mean()), 3) for i, name in enumerate(("0", "1", "2+"))})
