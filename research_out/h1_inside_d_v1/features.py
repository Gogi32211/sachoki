"""H1_INSIDE_D_V1 — features only (NO outcomes are read). usage (repo root): nice -n 15 backend/.venv/bin/python research_out/h1_inside_d_v1/features.py

Candidate days: Book21.ok rows where the app's daily 🏛 TR (backend/tr_range.compute on the Book21 frame, causal) has a LIVE box
built after a fall (tr_dir == DOWN) in Wyckoff phase C or D (the C test already happened).
1H: backend/tr_range.compute run on the stock's own 1H series (causal per 1H bar):
  2004-2021  hist_1d/intraday/1h/<series>.parquet   (joined by Book21 series + day)
  2022-2026  massive/bars_from_1m/1h/<sym>.parquet  (joined by Book21 raw symbol + day; 1H warm-up: >= 60 1H days before the day)
For candidate day t (= 1H day k), with the 10 1H days k-9..k (must equal the Book21 sessions t-9..t, else 'not known'):
  sc10     a 1H 'SC' event in those 10 days
  sc_low   min 1H low from the LAST such SC bar through the last 1H bar of day t (raw 1H prices)
  utb10    number of 1H 'UT(B)' events in a 1H box with tr_dir DOWN in those 10 days
  scale    Book21 close(t) / last 1H close of day t (1H → daily basis)
  H1 = sc10 and sc_low * scale > daily tr_lo(t)     (1H capitulation low ABOVE the daily box floor = a higher low)
  H2 = utb10 >= 2                                   (1H box ceiling pushed up at least twice)
  H3 = H1 and H2
Output data/feat.parquet: row, d, src, known, sc10, sc_low_s, tr_lo, utb10, H1, H2, H3."""
import os, sys, time
import multiprocessing as mp
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path[:0] = [f"{ROOT}/backend", f"{RO}/protocol_v2"]
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21

HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h"
NEW = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/1h"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-11-20"); n = bk.n; D = bk.D
starts = bk.starts; ends = np.r_[starts[1:], n]
SER = bk.B["series"].to_numpy(); SYM = bk.B["sym"].to_numpy()
log("frame", n, "ok", int(bk.ok.sum()))


def daily(rng):
    from tr_range import compute
    out = []
    for s, e in zip(starts[rng[0]:rng[1]], ends[rng[0]:rng[1]]):
        if e - s < 60:
            continue
        r = compute(bk.h[s:e], bk.l[s:e], bk.c[s:e])
        for i, x in enumerate(r):
            if x and x.get("tr_dir") == "DOWN" and x.get("tr_phase") in ("C", "D") and x.get("tr_id") and bk.ok[s + i]:
                out.append((s + i, x["tr_phase"], float(x["tr_lo"]), x.get("tr_type") or ""))
    return out


def one(job):
    from tr_range import compute
    src, key, rows = job
    try:
        if src == "hist":
            f = f"{HIST}/{key}.parquet"
            if not os.path.exists(f):
                return None
            a = pd.read_parquet(f, columns=["date", "high", "low", "close"]).drop_duplicates("date").sort_values("date")
            a["day"] = a.date.dt.strftime("%Y-%m-%d")
        else:
            f = f"{NEW}/{key}.parquet"
            if not os.path.exists(f):
                return None
            a = pd.read_parquet(f, columns=["day", "b", "high", "low", "close"]).drop_duplicates(["day", "b"]).sort_values(["day", "b"])
            a["day"] = a.day.astype(str)
        a = a.reset_index(drop=True)
        hi, lo, cl = (a[k].to_numpy(np.float64) for k in ("high", "low", "close"))
        r = compute(hi, lo, cl)
        ev = [(x or {}).get("tr_ev") or [] for x in r]
        is_sc = np.array(["SC" in e for e in ev]); is_utb = np.array([("UT(B)" in e) and (x or {}).get("tr_dir") == "DOWN" for e, x in zip(ev, r)])
        days, first = np.unique(a.day.to_numpy(), return_index=True); last = np.r_[first[1:], len(a)] - 1
        utb_day = np.add.reduceat(is_utb.astype(int), first)
        sc_idx = np.flatnonzero(is_sc)
        out = []
        for rw in rows:
            d = D[rw]; k = np.searchsorted(days, d)
            known = k < len(days) and days[k] == d and k >= 9 and rw - 9 >= 0 and days[k - 9] == D[rw - 9] and (src == "hist" or k >= 60)
            if not known:
                out.append((rw, src, False, False, np.nan, 0, np.nan)); continue
            b0, b1 = first[k - 9], last[k]
            j = sc_idx[(sc_idx >= b0) & (sc_idx <= b1)]
            sc10 = len(j) > 0
            sl = float(np.nanmin(lo[j[-1]:b1 + 1])) if sc10 else np.nan
            out.append((rw, src, True, sc10, sl, int(utb_day[k - 9:k + 1].sum()), float(cl[b1])))
        return out
    except Exception as ex:                                     # a broken file must not kill the run; reported in the log
        print("ERR", src, key, repr(ex)[:120], flush=True)
        return None


if __name__ == "__main__":
    ctx = mp.get_context("fork")
    cuts = np.linspace(0, len(starts), 49).astype(int)
    with ctx.Pool(6) as p:
        res = p.map(daily, list(zip(cuts[:-1], cuts[1:])))
    C = pd.DataFrame([x for r in res for x in r], columns=["row", "ph", "tr_lo", "tr_type"]).sort_values("row").reset_index(drop=True)
    C["d"] = D[C.row]; C["src"] = np.where(C.d <= "2021-12-31", "hist", "new")
    log("candidate days (DOWN box, phase C/D, ok)", len(C), C.groupby("src").size().to_dict(), C.ph.value_counts().to_dict())
    jobs = [("hist", s, g.row.to_numpy()) for s, g in C[C.src == "hist"].groupby(SER[C[C.src == "hist"].row]) ] + \
           [("new", s, g.row.to_numpy()) for s, g in C[C.src == "new"].groupby(SYM[C[C.src == "new"].row])]
    log("1H jobs", len(jobs))
    out = []
    with ctx.Pool(6) as p:
        for i, r in enumerate(p.imap_unordered(one, jobs, chunksize=8)):
            if r:
                out.extend(r)
            if i % 1000 == 0:
                log("job", i)
    F = pd.DataFrame(out, columns=["row", "src", "known", "sc10", "sc_low", "utb10", "h_close"])
    F = C.merge(F.drop(columns="src"), on="row", how="left")
    F["known"] = F.known.fillna(False).astype(bool); F["sc10"] = F.sc10.fillna(False).astype(bool); F["utb10"] = F.utb10.fillna(0).astype(int)
    F["sc_low_s"] = F.sc_low * bk.c[F.row] / F.h_close
    F["H1"] = F.known & F.sc10 & (F.sc_low_s > F.tr_lo); F["H2"] = F.known & (F.utb10 >= 2); F["H3"] = F.H1 & F.H2
    F["ticker"] = bk.tk[F.row]
    os.makedirs(f"{H}/data", exist_ok=True)
    F[["row", "d", "ticker", "src", "ph", "tr_type", "tr_lo", "known", "sc10", "sc_low_s", "utb10", "H1", "H2", "H3"]].to_parquet(f"{H}/data/feat.parquet", index=False)
    K = F[F.known]
    log("known", len(K), "of", len(F), "| by src", K.groupby("src").size().to_dict())
    for w, (a_, b_) in {"2004-12": ("2004", "2012-12-31"), "2013-21": ("2013", "2021-12-31"), "2022-26": ("2022", "2027")}.items():
        g = K[(K.d >= a_) & (K.d <= b_)]
        log(w, "n", len(g), "share H1 %.1f%% H2 %.1f%% H3 %.1f%%" % (g.H1.mean() * 100, g.H2.mean() * 100, g.H3.mean() * 100),
            "days H3", g[g.H3].d.nunique(), "tickers H3", g[g.H3].ticker.nunique())
    am = F[(SYM[F.row] == "AMD") & (F.d >= "2026-03-12") & (F.d <= "2026-04-08")]
    print(am[["d", "ph", "tr_type", "tr_lo", "known", "sc10", "sc_low_s", "utb10", "H1", "H2", "H3"]].to_string(), flush=True)
