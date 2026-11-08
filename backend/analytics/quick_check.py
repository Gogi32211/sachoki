"""⚡ Quick signal check (user 2026-11-08: "minda ubralod pythonit shevamowmo xolme chemi signalebi" → "analytics-shi chadebi forma").
The form version of research_out/tools/check_signal.py: a WHERE condition on the app's 1D bars table → RAW forward returns
(entry = next day's open, exit = close after h bars; no stop, no excess, no Book exit), % up · mean · median, vs all bars on the
signal's days, vs random same-size picks from the same days (200×), by year, last examples. Read-only DuckDB.
Guard: columns that look into the future (fwd_*, mfe_*, mae_*, hit_*, drop_*, next-pivot / pivot-stamp fields) are refused in the
condition — they would make any signal look perfect."""
import re, time
import numpy as np, pandas as pd

DB = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
FUTURE = re.compile(r"\b(fwd_\w*|mfe_\w*|mae_\w*|hit_\w*|drop_\w*|next_pivot\w*|bars_to_next\w*|pct_to_next\w*|is_pivot_\w*)\b", re.I)
BANNED = re.compile(r";|--|/\*|\b(attach|copy|install|load|pragma|export|import|create|insert|update|delete|drop\s+table|alter|call|set)\b", re.I)


def columns():
    import duckdb
    con = duckdb.connect(DB, read_only=True)
    try:
        rows = con.execute("select column_name, data_type from information_schema.columns where table_name = 'bars' order by ordinal_position").fetchall()
    finally:
        con.close()
    return [{"name": n, "type": t} for n, t in rows if not FUTURE.search(n) and n not in ("id",)]


def run(where, horizons=(5, 10, 20), lo="2018-01-01", hi="2099-12-31", liquid=False, show=20, log=None, stop=None):
    import duckdb
    t0 = time.time()

    def say(p, m):
        if stop is not None and stop.is_set():
            raise RuntimeError("შეჩერდა")
        if log:
            log(p, f"[{time.time() - t0:4.1f}s] {m}")
    where = (where or "").strip()
    if not where:
        return {"error": "პირობა ცარიელია"}
    if BANNED.search(where):
        return {"error": "პირობაში მხოლოდ შედარებები / AND / OR / LIKE და მსგავსი შეიძლება (; -- ATTACH COPY … აკრძალულია)"}
    f = FUTURE.search(where)
    if f:
        return {"error": f"„{f.group(0)}“ მომავალს უყურებს (შედეგის სვეტია) — პირობაში ვერ გამოიყენება"}
    H = sorted({int(h) for h in horizons if 1 <= int(h) <= 60}) or [10]
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", lo or "") or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", hi or ""):
        return {"error": "თარიღები YYYY-MM-DD ფორმატში"}
    leads = ", ".join(f"lead(close, {h}) over w AS c{h}" for h in H)
    sql = f"""
    with b as (select * from (select *, row_number() over (partition by ticker, date order by universe) rn from bars) where rn = 1),
    x as (select ticker, date, open, close, avg_vol_20d, ({where}) AS sig, lead(open, 1) over w AS o1, {leads}
          from b window w as (partition by ticker order by date))
    select * from x where date between DATE '{lo}' and DATE '{hi}' and o1 > 0"""
    say(5, "ბარების წაკითხვა")
    con = duckdb.connect(DB, read_only=True)
    try:
        df = con.execute(sql).fetchdf()
    except Exception as e:
        return {"error": f"პირობის შეცდომა: {str(e).splitlines()[0][:300]}"}
    finally:
        con.close()
    df["sig"] = df.sig.fillna(False).astype(bool)
    if liquid:
        df = df[(df.close >= 5) & (df.close * df.avg_vol_20d >= 3e6)]
    df = df.reset_index(drop=True)
    for h in H:
        df[f"r{h}"] = (df[f"c{h}"] / df.o1 - 1) * 100
    S = df[df.sig]
    say(40, f"{len(S):,} სიგნალის ბარი")
    out = {"where": where, "liquid": liquid, "from": lo, "to": hi, "n_bars": int(len(df)), "n": int(len(S)), "tickers": int(S.ticker.nunique()),
           "first": str(S.date.min())[:10] if len(S) else None, "last": str(S.date.max())[:10] if len(S) else None, "horizons": []}
    if len(S) < 20:
        out["error"] = f"მხოლოდ {len(S)} სიგნალის ბარი — გასაზომად ცოტაა (≥ 20)"
        return out
    rng = np.random.default_rng(1); by_day = {d: g.index.to_numpy() for d, g in df.groupby("date")}; cnt = S.groupby("date").size()
    for i, h in enumerate(H):
        say(45 + 45 * i // len(H), f"{h} ბარი")
        col = f"r{h}"; r = S[col].dropna()
        if len(r) < 20:
            out["horizons"].append({"h": h, "n": int(len(r))}); continue
        base = df.groupby("date")[col].mean(); upd = (df[col] > 0).groupby(df.date).mean()
        vs = (S[col] - S.date.map(base)).dropna()
        rnd = []
        for _ in range(200):
            pick = np.concatenate([rng.choice(by_day[d], size=min(k, len(by_day[d])), replace=False) for d, k in cnt.items()])
            rnd.append(np.nanmean(df.loc[pick, col].to_numpy()))
        rnd = np.array(rnd)
        yr = S.assign(y=S.date.astype(str).str[:4]).groupby("y")[col]
        years = [{"year": y, "n": int(g.notna().sum()), "up": round(float((g > 0).mean() * 100), 1), "mean": round(float(g.mean()), 2),
                  "median": round(float(g.median()), 2)} for y, g in yr if g.notna().sum()]
        out["horizons"].append({"h": h, "n": int(len(r)), "up": round(float((r > 0).mean() * 100), 1), "mean": round(float(r.mean()), 2),
                                "median": round(float(r.median()), 2), "p10": round(float(r.quantile(0.1)), 2), "p90": round(float(r.quantile(0.9)), 2),
                                "day_up": round(float(S.date.map(upd).mean() * 100), 1), "day_mean": round(float(S.date.map(base).mean()), 2),
                                "vs_day_mean": round(float(vs.mean()), 2), "vs_day_median": round(float(vs.median()), 2),
                                "rand_mean": round(float(rnd.mean()), 2), "rand_lo": round(float(np.percentile(rnd, 2.5)), 2),
                                "rand_hi": round(float(np.percentile(rnd, 97.5)), 2), "rand_p": round(float((rnd >= r.mean()).mean() * 100), 1),
                                "years_pos": f"{sum(y['mean'] > 0 for y in years)}/{len(years)}", "years": years})
    h = H[len(H) // 2]
    ex = S.sort_values("date").tail(int(show or 0))[["ticker", "date", "close", "o1", f"c{h}", f"r{h}"]]
    out["examples_h"] = h
    out["examples"] = [{"ticker": t, "date": str(d)[:10], "close": round(float(c), 2), "entry": round(float(o), 2),
                        "exit": None if pd.isna(x) else round(float(x), 2), "ret": None if pd.isna(rr) else round(float(rr), 2)}
                       for t, d, c, o, x, rr in ex.itertuples(index=False)]
    out["secs"] = round(time.time() - t0, 1)
    say(100, "მზადაა")
    return out


# ───────────── 🧩 Superchart-signal mode (user 2026-11-08: "rogorc superchartze vxedav iseve rom iyos, yvela ojaxi da signali") ─────────────
# The same check on the Analytics lake: terms = Superchart marks / Edge fires (lake atoms, the miner's catalogue) + context bins,
# AND / NOT / "within the last n bars" exactly like the 🧪 console (engine.rows_for). Universe = the lake's eligible bars (≥ $8, ≥ $3M
# a day), 2004 → today; outcome = RAW % (lake R_h*: next open → close of bar h; Book60 = the Book exit), vs same-day eligible average,
# vs random same-size picks from the same days (normal approximation of the per-day sample mean), by year and by era (Protocol v3).
_Q = {}


def catalogue():
    from .engine import Store
    from .bar_atoms import DENSE_LABEL, STATE
    st = Store.get()
    if _Q.get("cat_built") != st.built:                              # first date an atom fires (the meta 'coverage' is not that)
        day = np.asarray(st.day); days = np.asarray(st.days)
        _Q["first"] = {n: str(days[day[np.asarray(st.atom_rows(n))].min()]) for n, r in zip(st.meta["names"], st.nrows) if int(r) >= 50}
        _Q["cat_built"] = st.built
    atoms = [{"name": n, "family": f, "kind": k, "rows": int(r), "first": _Q["first"].get(n)}
             for n, k, f, r in zip(st.meta["names"], st.meta["kind"], st.meta["family"], st.nrows) if int(r) >= 50]
    dense = [{"name": n, "label": DENSE_LABEL.get(n, n), "values": STATE.get(n) or [f"q{i + 1}" for i in range(5)]} for n in st.meta["dense"] if n in DENSE_LABEL]
    return {"atoms": atoms, "dense": dense, "built": st.built}


def _outcomes():
    from .engine import Store
    st = Store.get()
    if _Q.get("built") == st.built:
        return _Q
    import pyarrow.parquet as pq
    from . import paths
    cols = ["R_h5", "R_h10", "R_h20", "R_book60", "matured_h5", "matured_h10", "matured_h20", "matured_book60"]
    O = pq.read_table(paths.OUTCOMES, columns=cols).to_pandas()
    today = time.strftime("%Y-%m-%d"); elig = np.asarray(st.elig); day = np.asarray(st.day).astype(np.int64); ND = len(st.days)
    _Q.clear(); _Q["built"] = st.built
    for h in ("h5", "h10", "h20", "book60"):
        r = O[f"R_{h}"].to_numpy(np.float64); mat = O[f"matured_{h}"]
        ok = elig & np.isfinite(r) & mat.notna().to_numpy() & (mat.fillna("9999").astype(str).to_numpy() <= today)
        n = np.bincount(day[ok], minlength=ND).astype(float); s = np.bincount(day[ok], r[ok], minlength=ND); s2 = np.bincount(day[ok], r[ok] ** 2, minlength=ND)
        up = np.bincount(day[ok], (r[ok] > 0).astype(float), minlength=ND)
        with np.errstate(invalid="ignore", divide="ignore"):
            mu = s / n; var = s2 / n - mu ** 2
        _Q[h] = {"r": r, "ok": ok, "mu": mu, "var": var, "n": n, "up": up / np.maximum(n, 1)}
    t = pq.read_table(paths.BARS, columns=["sym"], read_dictionary=["sym"]).column("sym").combine_chunks()
    _Q["sym_dict"] = np.asarray(t.dictionary.to_pylist(), dtype=object); _Q["sym_idx"] = np.asarray(t.indices).astype(np.int64)
    return _Q


def run_terms(terms, horizons=("h5", "h10", "h20"), lo="2004-01-01", hi="2099-12-31", show=20, log=None, stop=None):
    from .engine import Store, rows_for
    t0 = time.time()

    def say(p, m):
        if stop is not None and stop.is_set():
            raise RuntimeError("შეჩერდა")
        if log:
            log(p, f"[{time.time() - t0:4.1f}s] {m}")
    if not terms:
        return {"error": "აირჩიე ერთი სიგნალი მაინც"}
    st = Store.get(); say(5, "შედეგების ჩატვირთვა"); Q = _outcomes()
    days = np.asarray(st.days); day_all = np.asarray(st.day).astype(np.int64)
    say(25, "სიგნალის ბარები")
    try:
        R0 = rows_for(st, terms, lo, hi)
    except Exception as e:
        return {"error": f"პირობის შეცდომა: {str(e)[:200]}"}
    H = [h for h in horizons if h in ("h5", "h10", "h20", "book60")] or ["h10"]
    out = {"terms": terms, "n": int(len(R0)), "tickers": int(len(np.unique(np.asarray(st.tid)[R0]))) if len(R0) else 0,
           "first": str(days[day_all[R0].min()]) if len(R0) else None, "last": str(days[day_all[R0].max()]) if len(R0) else None, "horizons": []}
    if len(R0) < 20:
        out["error"] = f"მხოლოდ {len(R0)} სიგნალის ბარი — გასაზომად ცოტაა (≥ 20)"
        return out
    rng = np.random.default_rng(1); YR = np.array([int(x[:4]) for x in days], np.int16)
    ERAS = (("2004-07", 2004, 2007), ("2008-12", 2008, 2012), ("2013-17", 2013, 2017), ("2018-21", 2018, 2021), ("2022-26", 2022, 2099))
    for i, h in enumerate(H):
        say(40 + 50 * i // len(H), HZ_KA.get(h, h))
        q = Q[h]; R = R0[q["ok"][R0]]
        if len(R) < 20:
            out["horizons"].append({"h": h, "n": int(len(R))}); continue
        r = q["r"][R]; d = day_all[R]; mu = q["mu"][d]; vs = r - mu
        ud, k = np.unique(d, return_counts=True); m_d, v_d = q["mu"][ud], np.nan_to_num(q["var"][ud])
        sims = (k[None, :] * (m_d[None, :] + np.sqrt(v_d / k)[None, :] * rng.standard_normal((2000, len(ud))))).sum(1) / k.sum()
        yrs = []
        for y in np.unique(YR[d]):
            mm = YR[d] == y; yrs.append({"year": str(int(y)), "n": int(mm.sum()), "up": round(float((r[mm] > 0).mean() * 100), 1),
                                         "mean": round(float(r[mm].mean()), 2), "median": round(float(np.median(r[mm])), 2), "vs_day": round(float(pd.Series(vs[mm]).groupby(d[mm]).mean().mean()), 2)})
        eras = []
        for en, a, b in ERAS:
            mm = (YR[d] >= a) & (YR[d] <= b)
            if mm.sum() >= 20:
                x = pd.Series(vs[mm]).groupby(d[mm]).mean(); t = x.mean() / (x.std(ddof=1) / np.sqrt(len(x))) if len(x) > 2 else 0
                eras.append({"era": en, "n": int(mm.sum()), "up": round(float((r[mm] > 0).mean() * 100), 1), "mean": round(float(r[mm].mean()), 2),
                             "vs_day": round(float(x.mean()), 2), "state": "works" if x.mean() > 0 and t > 1.96 else ("against" if x.mean() < 0 and t < -1.96 else "flat")})
        dser = pd.Series(vs).groupby(d).mean(); se = dser.std(ddof=1) / np.sqrt(len(dser))
        out["horizons"].append({"h": h, "n": int(len(r)), "days": int(len(ud)), "up": round(float((r > 0).mean() * 100), 1), "mean": round(float(r.mean()), 2),
                                "median": round(float(np.median(r)), 2), "p10": round(float(np.percentile(r, 10)), 2), "p90": round(float(np.percentile(r, 90)), 2),
                                "day_up": round(float(q["up"][d].mean() * 100), 1), "day_mean": round(float(mu.mean()), 2),
                                "vs_day_mean": round(float(dser.mean()), 2), "vs_day_median": round(float(np.median(vs)), 2), "t": round(float(dser.mean() / se), 2),
                                "rand_mean": round(float(sims.mean()), 2), "rand_lo": round(float(np.percentile(sims, 2.5)), 2), "rand_hi": round(float(np.percentile(sims, 97.5)), 2),
                                "rand_p": round(float((sims >= r.mean()).mean() * 100), 1), "years_pos": f"{sum(y['vs_day'] > 0 for y in yrs)}/{len(yrs)}",
                                "years": yrs, "eras": eras,
                                "v3": "SUPPORTED" if dser.mean() >= 0.19 and dser.mean() / se > 1.96 and len(ud) >= 200 else ("WEAK" if dser.mean() >= 0.095 and dser.mean() / se > 1.96 else "NULL")})
    h = H[len(H) // 2]; q = Q[h]; ex = R0[np.argsort(day_all[R0])][-int(show or 0):] if show else []
    out["examples_h"] = h
    out["examples"] = [{"ticker": str(Q["sym_dict"][Q["sym_idx"][x]]).split("~")[0], "date": str(days[day_all[x]]),
                        "ret": round(float(q["r"][x]), 2) if q["ok"][x] else None} for x in ex]
    out["secs"] = round(time.time() - t0, 1); say(100, "მზადაა")
    return out


HZ_KA = {"h5": "5 დღე", "h10": "10 დღე", "h20": "20 დღე", "book60": "Book60"}
