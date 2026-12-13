"""QM_BREAKOUT_V1 — features only. NO trade result is computed here (no return, no R, no Book21 R2 / M2 / A2 is touched).
Plan approved by the user 2026-12-14 ("ki, daiwye"): the Qullamaggie breakout system, mechanised from the video summary.
Stage A (daily, Book21 stitched frame, decision bar t, all inputs known at the close of t):
  universe  close >= 8, close x avg_vol_20d >= $10 M, >= 130 bars of history, no seam / bad print within -60..+22 bars
  leader    max(return 21, 63, 126 bars) >= +30 %
  ADR       mean(high / low - 1, 20 bars) >= 5 % (H1) / 4 % (H2)
  pause     bars since the 40-bar highest high: 10..40 (H1) / 5..40 (H2); close >= 0.75 x that high
            tight: mean(high / low - 1, last 5) <= 0.75 x ADR;  higher lows: min low last 5 > min low of the 5 before
            surfing: |close / SMA10 - 1| <= ADR, SMA20 >= SMA50, and close >= SMA20 and SMA10 >= SMA20 (H1)
                     / close >= 0.98 SMA20 and SMA10 >= 0.99 SMA20 (H2).  H1 is a subset of H2.
  level     highest high of the last 5 bars (t included).  Entry day = t+1 (same series) with daily high > level.
  groups    SETUP (H2 pause, flag h1) · CTRL = NOT a leader, same day x ATR quintile x price band as a SETUP trigger, also above its own
            5-bar high that day (up to 6 per cell, seeded) · LNB = leader (ADR >= 4 %) WITHOUT the pause, same day (up to 2 per SETUP).
Stage B (1m archive, regular session 09:30-16:00 ET of the entry day; 1m prices converted to the frame basis by f = frame close / 1m close;
  basis guard |1m open x f / frame open - 1| <= 0.5 %, >= 150 session minutes with a trade): first-5-minute high, trigger = max(level, that high), the first 1m bar from 09:35
  whose high exceeds the trigger (its time and open), the session low BEFORE that bar, and two neutral path facts of the same session
  that the sealed simulator needs to book a same-day stop: the lowest low after that bar and the open of the first later bar trading at
  or below the earlier session low.  → data/cands.parquet, data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/qm_breakout_v1/features.py"""
import os, sys, json, time, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
M1 = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"
SEED = 20261214
bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B; n = bk.n
o, h, l, c = bk.o, bk.h, bk.l, bk.c; av = B.avg_vol_20d.to_numpy(float)
D = bk.D.astype(str); tk = bk.tk; ser = B.series.astype(str).to_numpy(); sym = B.sym.astype(str).to_numpy()
idx = np.arange(n); sof = np.repeat(bk.starts, np.diff(np.r_[bk.starts, n])); ends = bk.ends_of
S_ = pd.Series
roll = lambda x, w, fn: getattr(S_(x).rolling(w, min_periods=w), fn)().to_numpy()
lag = lambda x, k: np.r_[np.full(k, np.nan), x[:-k]]
SE = pd.read_csv(f"{RO}/stitched_seam_audit/seams.csv")
bad = np.zeros(n, bool); bad[SE.row[SE.cls.isin(["SPLIT_RECORDED", "STITCH", "BASIS_PROBABLE"])].to_numpy()] = True
bad[SE.bad_row[(SE.cls == "BADPRINT") & (SE.bad_row >= 0)].to_numpy()] = True
cb = np.r_[0, np.cumsum(bad)]; badw = (cb[np.minimum(idx + 22, ends)] - cb[np.maximum(idx - 60, sof)]) > 0
with np.errstate(invalid="ignore", divide="ignore"):
    hist_ok = (idx - sof) >= 130
    uni = hist_ok & (c >= 8) & (c * av >= 10e6) & ~badw & ~bk.bad_window & (idx + 1 < ends)
    ret = lambda k: c / lag(c, k) - 1
    mom = np.fmax(np.fmax(ret(21), ret(63)), ret(126))
    leader = mom >= 0.30
    rng_ = h / l - 1; adr = roll(rng_, 20, "mean")
    s10, s20, s50 = roll(c, 10, "mean"), roll(c, 20, "mean"), roll(c, 50, "mean")
    hh40 = roll(h, 40, "max")
    pos = S_(h).rolling(40, min_periods=40).apply(lambda x: 39 - int(np.argmax(x)), raw=True).to_numpy()
    tight = roll(rng_, 5, "mean") <= 0.75 * adr
    hlow = roll(l, 5, "min") > lag(roll(l, 5, "min"), 5)
    near = (np.abs(c / s10 - 1) <= adr) & (s20 >= s50) & (c >= hh40 * 0.75)
    base1 = (pos >= 10) & (pos <= 40) & tight & hlow & near & (c >= s20) & (s10 >= s20)
    base2 = (pos >= 5) & (pos <= 40) & tight & hlow & near & (c >= s20 * 0.98) & (s10 >= s20 * 0.99)
    level = roll(h, 5, "max")
    brk1 = np.r_[h[1:] > level[:-1], False]                               # the NEXT bar trades above the level (the entry event itself)
setup2 = uni & leader & (adr >= 0.04) & base2
setup1 = uni & leader & (adr >= 0.05) & base1
assert not (setup1 & ~setup2).any()
atrq = np.searchsorted(bk.qs, bk.atrp); band = bk.band
hk = lambda a, b_: int(hashlib.sha256(f"{SEED}|{a}|{b_}".encode()).hexdigest()[:12], 16)

T = np.flatnonzero(setup2 & brk1)
C = pd.DataFrame({"grp": "SETUP", "h1": setup1[T], "row_t": T})
d1 = D[T + 1]; cell_keys = set(zip(d1, atrq[T], band[T]))
# controls: not a leader, same universe, above their own level on the same entry day, same ATR quintile x price band
cand = np.flatnonzero(uni & ~leader & np.isfinite(mom) & np.isfinite(adr) & brk1)
ck = pd.DataFrame({"row_t": cand, "d1": D[cand + 1], "q": atrq[cand], "b": band[cand]})
ck = ck[[k in cell_keys for k in zip(ck.d1, ck.q, ck.b)]]
ck["hk"] = [hk(sym[r], D[r]) for r in ck.row_t]
ck = ck.sort_values("hk").groupby(["d1", "q", "b"]).head(6)
C = pd.concat([C, pd.DataFrame({"grp": "CTRL", "h1": False, "row_t": ck.row_t.to_numpy()})], ignore_index=True)
# leaders without the pause (descriptive): same entry day, up to 2 per SETUP trigger of that day
lnb = np.flatnonzero(uni & leader & (adr >= 0.04) & ~base2 & brk1)
lk = pd.DataFrame({"row_t": lnb, "d1": D[lnb + 1]}); nday = pd.Series(d1).value_counts()
lk = lk[lk.d1.isin(nday.index)]; lk["hk"] = [hk(sym[r], D[r]) for r in lk.row_t]
lk["rk"] = lk.sort_values("hk").groupby("d1").cumcount(); lk = lk[lk.rk < 2 * lk.d1.map(nday)]
C = pd.concat([C, pd.DataFrame({"grp": "LNB", "h1": False, "row_t": lk.row_t.to_numpy()})], ignore_index=True)
r = C.row_t.to_numpy(); r1 = r + 1
C["row1"] = r1; C["ticker"] = tk[r]; C["series"] = ser[r1]; C["sym"] = sym[r1]; C["d_t"] = D[r]; C["d1"] = D[r1]
C["level"] = level[r]; C["adr"] = adr[r]; C["atrq"] = atrq[r]; C["band"] = band[r]; C["mom"] = mom[r]; C["pos40"] = pos[r]
C["o1"] = o[r1]; C["c1"] = c[r1]
C["yr"] = C.d1.str[:4].astype(int)
log("daily candidates", C.grp.value_counts().to_dict(), "SETUP h1", int(C.h1.sum()))

SQL = """
WITH b AS (SELECT regexp_extract(filename, '/([^/]+)/[0-9]{4}\\.parquet$', 1) AS key, t, o, h, l, c,
                  timezone('America/New_York', to_timestamp(t / 1000)) AS ts FROM read_parquet(?, filename = true)),
m AS (SELECT b.key, CAST(ts AS DATE) d, hour(ts) * 60 + minute(ts) mi, t, o, h, l, c FROM b
      WHERE hour(ts) * 60 + minute(ts) >= 570 AND hour(ts) * 60 + minute(ts) < 960),
mc AS (SELECT m.*, q.cid, q.lvl, q.c1, q.o1 FROM m JOIN q ON m.key = q.key AND m.d = q.d),
day AS (SELECT cid, any_value(lvl) lvl, any_value(c1) c1, any_value(o1) o1, arg_min(o, t) m_open, arg_max(c, t) m_close, count(*) n_rth,
               max(h) FILTER (WHERE mi < 575) orh5, count(*) FILTER (WHERE mi < 575) n_or FROM mc GROUP BY 1),
tr AS (SELECT *, c1 / m_close AS f, greatest(lvl / (c1 / m_close), orh5) AS trig FROM day WHERE n_or > 0 AND m_close > 0),
ent AS (SELECT mc.cid, min(mc.t) te FROM mc JOIN tr ON mc.cid = tr.cid WHERE mc.mi >= 575 AND mc.h > tr.trig GROUP BY 1),
e2 AS (SELECT ent.cid, ent.te, any_value(mc.o) eo, any_value(mc.mi) emi FROM ent JOIN mc ON mc.cid = ent.cid AND mc.t = ent.te GROUP BY 1, 2),
pre AS (SELECT e2.cid, min(mc.l) lod FROM e2 JOIN mc ON mc.cid = e2.cid AND mc.t < e2.te GROUP BY 1),
post AS (SELECT e2.cid, min(mc.l) post_lo, min(mc.t) FILTER (WHERE mc.l <= pre.lod) tx FROM e2 JOIN pre ON pre.cid = e2.cid
         JOIN mc ON mc.cid = e2.cid AND mc.t > e2.te GROUP BY 1),
px AS (SELECT post.cid, any_value(mc.o) x_open FROM post JOIN mc ON mc.cid = post.cid AND mc.t = post.tx GROUP BY 1)
SELECT tr.cid, tr.m_open, tr.m_close, tr.n_rth, tr.orh5, tr.f, tr.trig, e2.emi, e2.eo, pre.lod, post.post_lo, px.x_open
FROM tr LEFT JOIN e2 ON e2.cid = tr.cid LEFT JOIN pre ON pre.cid = tr.cid LEFT JOIN post ON post.cid = tr.cid LEFT JOIN px ON px.cid = tr.cid
"""
con = duckdb.connect(); con.execute("SET TimeZone='UTC'"); con.execute("SET threads=6"); con.execute("SET memory_limit='6GB'")
C["cid"] = np.arange(len(C)); out = []
for yr in sorted(C.yr.unique()):
    Y = C[C.yr == yr]; files = {}; rows = []
    for store in (("A",) if yr <= 2021 else ("B", "C")):
        for k in sorted(set(Y.series) | set(Y.sym)):
            if k not in files and os.path.exists(f"{M1}/{store}/{k}/{yr}.parquet"):
                files[k] = f"{M1}/{store}/{k}/{yr}.parquet"
    for r_ in Y.itertuples(index=False):                                  # series first, then the day's raw symbol
        k = r_.series if r_.series in files else (r_.sym if r_.sym in files else None)
        if k is not None:
            rows.append((r_.cid, k, r_.d1, r_.level, r_.c1, r_.o1))
    if not rows:
        log(yr, "no 1m files"); continue
    q = pd.DataFrame(rows, columns=["cid", "key", "d", "lvl", "c1", "o1"]); q["d"] = pd.to_datetime(q.d).dt.date
    con.register("q", q)
    df = con.execute(SQL, [sorted(set(files[k] for k in q.key.unique()))]).df(); con.unregister("q")
    out.append(df); log(yr, "candidates", len(Y), "with a 1m file", len(q), "days read", len(df), "with a trigger bar", int(df.emi.notna().sum()))
X = pd.concat(out, ignore_index=True)
C = C.merge(X, on="cid", how="left")
C["has_1m"] = C.m_close.notna()
C["basis_ok"] = (np.abs(C.m_open * C.f / C.o1 - 1) <= 0.005) & (C.n_rth >= 150)      # 150, not 300: a thin tape is part of the setup (see SPEC.md)
keep = ["cid", "grp", "h1", "row_t", "row1", "ticker", "series", "sym", "d_t", "d1", "yr", "level", "adr", "atrq", "band", "mom", "pos40",
        "o1", "c1", "has_1m", "basis_ok", "n_rth", "m_open", "f", "orh5", "trig", "emi", "eo", "lod", "post_lo", "x_open"]
C[keep].to_parquet(f"{H}/data/cands.parquet", index=False)
ok_ = C.has_1m & C.basis_ok
meta = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "seed": SEED, "candidates": C.grp.value_counts().to_dict(), "setup_h1": int(C.h1.sum()),
        "with_1m": C[C.has_1m].grp.value_counts().to_dict(), "basis_ok": C[ok_].grp.value_counts().to_dict(),
        "with_trigger_bar": C[ok_ & C.emi.notna()].grp.value_counts().to_dict(),
        "dropped_thin_session_%": {g: round(100 * float((x.n_rth < 150).mean()), 1) for g, x in C[C.has_1m].groupby("grp")},
        "dropped_open_mismatch_%": {g: round(100 * float((np.abs(x.m_open * x.f / x.o1 - 1) > 0.005).mean()), 1) for g, x in C[C.has_1m].groupby("grp")},
        "match_rate_1m_by_era_%": {e: round(100 * float(C.has_1m[(C.yr >= a) & (C.yr <= b_)].mean()), 1) for e, (a, b_) in
                                   {"2004-12": (2004, 2012), "2013-21": (2013, 2021), "2022-26": (2022, 2026)}.items()},
        "setup_trigger_by_year": {int(k): int(v) for k, v in C[ok_ & C.emi.notna() & (C.grp == "SETUP")].yr.value_counts().sort_index().items()}}
json.dump(meta, open(f"{H}/data/meta.json", "w"), indent=1)
print(json.dumps(meta, indent=1)); log("done")
