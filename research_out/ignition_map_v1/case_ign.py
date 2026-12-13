import duckdb, pandas as pd, numpy as np, json, sys
TK = sys.argv[1]; S = "/private/tmp/claude-501/s/420242305870/scratchpad"
con = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
B = con.execute(f"""select date, any_value("open") o, any_value("high") h, any_value("low") l, any_value("close") c, any_value("volume") v
                   from bars where ticker='{TK}' group by date order by date""").df()
o, h, l, c, v = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "v")); D = B.date.astype(str).str[:10].to_numpy(); n = len(c)
pc = np.r_[c[0], c[:-1]]; tr = np.maximum(h - l, np.maximum(abs(h - pc), abs(l - pc))); atr = pd.Series(tr).ewm(alpha=1 / 14, adjust=False, min_periods=14).mean().to_numpy()
av = pd.Series(v).rolling(20).mean().to_numpy()
bs = {r["date"][:10]: r for r in json.load(open(f"{S}/{TK}_bs.json"))}
def marks(d):
    r = bs.get(d, {}); m = []
    if r.get("vol_bucket") == "VB": m.append("VB")
    if r.get("rocket"): m.append("ROCKET")
    if (r.get("cci") or 0) >= 200: m.append("CCI≥200")
    if r.get("sig_vol_5x") or r.get("vol_spike_5x"): m.append("vol5×")
    if r.get("bc") or r.get("sig_bc"): m.append("BC")
    if r.get("sig_3g"): m.append("3G")
    for x in (r.get("vabs") or []):
        if x in ("NS", "ND"): m.append(x)
    return m
start = int(np.searchsorted(D, "2024-07-24")) + 20
ev, li = [], -99
for t in range(max(start, 11), n - 4):
    if c[t] <= c[t - 10:t + 1].min() and c[t + 1:t + 4].min() >= c[t] and t - li >= 10:
        ev.append(t); li = t
rows = []
for t in ev:
    e = o[t + 4]; stop = l[t:t + 4].min(); risk = e - stop
    if t + 4 >= n: continue
    end = min(t + 24, n); r = np.nan; how = "20d"
    for q in range(t + 4, end):
        if q > t + 4 and o[q] <= stop: r = o[q] - e; how = f"stop {D[q]}"; break
        if l[q] <= stop: r = stop - e; how = f"stop {D[q]}"; break
    if r != r:
        r = c[end - 1] - e; how = "20d" if end == t + 24 else "open"
    mfe = (h[t + 4:end].max() / e - 1) * 100
    ig = [marks(D[t + k]) for k in (1, 2, 3)]
    allm = sorted({x for m in ig for x in m})
    vol3 = v[t + 1:t + 4] / av[t - 1]
    rows.append({"low_day": D[t], "low": round(c[t], 2), "ign_ret3_%": round((c[t + 3] / c[t] - 1) * 100, 1),
                 "vol_d1/d2/d3_x": "/".join(f"{x:.1f}" for x in vol3), "sustain": round(v[t + 3] / max(v[t + 1:t + 4]), 2),
                 "marks_d1-3": " ".join(allm) or "—", "entry": round(e, 2), "stop_%": round(-risk / e * 100, 1),
                 "R": round(r / risk, 2) if risk > 0 else None, "ret_%": round(r / e * 100, 1), "max_up20_%": round(mfe, 1), "exit": how})
pd.set_option("display.width", 250); pd.set_option("display.max_colwidth", 40)
R = pd.DataFrame(rows); print(R.to_string(index=False)); R.to_csv(f"{S}/{TK.lower()}_ign.csv", index=False)
v_ = R.R.notna()
print("n", len(R), "mean R", round(R.R[v_].mean(), 2), "win %", round(100 * (R["ret_%"][v_] > 0).mean()), "mean %", round(R["ret_%"].mean(), 1))
loud = R["marks_d1-3"].str.contains("VB|ROCKET|CCI|vol5|3G|BC")
print("loud ignition:", int(loud.sum()), "mean R", round(R.R[loud].mean(), 2), "| quiet:", int((~loud).sum()), "mean R", round(R.R[~loud].mean(), 2))
