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
