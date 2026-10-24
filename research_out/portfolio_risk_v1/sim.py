"""PORTFOLIO_RISK_V1 — shared simulator.

Two engines over the SAME frozen candidate stream (candidates.parquet, built by build.py):

  simulate_original(T, DAYS, slots, rule, seed)   verbatim copy of backend/portfolio_sim2.py simulate() — used only to
                                                  reproduce the published baseline. Its mark-to-market term is
                                                  identically zero (see README), so its curve is BOOKED equity.
  Sim.run(...)                                    the study engine. Same grid, same entry/exit indices, same
                                                  best-edge-first ordering, same equal-weight sizing (booked equity /
                                                  slots), same one-position-per-ticker rule — plus a real daily
                                                  close-to-close mark-to-market, a seeded tie-break, a start offset,
                                                  and the four pre-registered risk rules (off by default).
"""
import os, json
import numpy as np, pandas as pd

H = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(H))


def load():
    T = pd.read_parquet(f"{H}/candidates.parquet")
    P = pd.read_parquet(f"{H}/closes.parquet")
    DAYS = pd.DatetimeIndex(sorted(T["d_in"].unique()))
    day_ix = {d: i for i, d in enumerate(DAYS)}
    T["i_in"] = T["d_in"].map(day_ix)
    T["i_out"] = np.searchsorted(DAYS.values, T["d_out"].values, side="left")
    T["i_out"] = np.minimum(T["i_out"], len(DAYS) - 1)
    T["i_out"] = np.maximum(T["i_out"], T["i_in"] + 1)
    return T, P, DAYS


# ───────────────────────── verbatim copy of portfolio_sim2.simulate (T, DAYS passed in) ─────────────────────────
def simulate_original(T, DAYS, slots, rule="best", seed=0, one_per_ticker=True):
    rng = np.random.default_rng(seed)
    order = {"best": ["d_in", "edge_med"], "earliest": ["d_in"], "random": ["d_in"]}[rule]
    asc = [True, False] if rule == "best" else [True]
    D = T.sort_values(order, ascending=asc, kind="stable")
    if rule == "random":
        D = D.assign(_r=rng.random(len(D))).sort_values(["d_in", "_r"], kind="stable")
    by_day = {i: g for i, g in D.groupby("i_in", sort=True)}

    eq = 1.0
    open_pos = []
    held_tk = set()
    taken = skipped = 0
    curve = np.empty(len(DAYS)); booked = np.empty(len(DAYS)); mtm_term = np.empty(len(DAYS))
    for i in range(len(DAYS)):
        still = []
        for p in open_pos:
            if p["exit_i"] <= i:
                eq += p["size"] * p["ret"]
                held_tk.discard(p["ticker"])
            else:
                still.append(p)
        open_pos = still
        for _, row in by_day.get(i, pd.DataFrame()).iterrows():
            if len(open_pos) >= slots:
                skipped += 1; continue
            if one_per_ticker and row["ticker"] in held_tk:
                skipped += 1; continue
            open_pos.append(dict(exit_i=int(row["i_out"]), size=eq / slots,
                                 ret=float(row["ret"]), ticker=row["ticker"]))
            held_tk.add(row["ticker"]); taken += 1
        mtm = 0.0
        for p in open_pos:
            span = max(p["exit_i"] - (p["exit_i"] - 1), 1)
            frac = 1.0 if p["exit_i"] <= i else (i - (p["exit_i"] - max(1, p["exit_i"] - i))) / max(1, p["exit_i"])
            mtm += p["size"] * p["ret"] * min(max(frac, 0.0), 1.0)
        curve[i] = eq + mtm; booked[i] = eq; mtm_term[i] = mtm
    for p in open_pos:
        eq += p["size"] * p["ret"]
    C = pd.Series(curve, index=DAYS)
    peak = C.cummax()
    dd = float((C / peak - 1).min() * 100)
    yrs = (DAYS[-1] - DAYS[0]).days / 365.25
    cagr = (eq ** (1 / yrs) - 1) * 100 if yrs > 0 and eq > 0 else np.nan
    r = C.pct_change().replace([np.inf, -np.inf], np.nan).dropna()
    shp = float(r.mean() / r.std() * np.sqrt(252)) if r.std() > 0 else np.nan
    return dict(slots=slots, rule=rule, final=eq, cagr=cagr, maxdd=dd, sharpe=shp,
                taken=taken, capture=100 * taken / max(taken + skipped, 1), curve=C,
                max_abs_mtm_term=float(np.abs(mtm_term).max()))


# ───────────────────────────────────────────── study engine ─────────────────────────────────────────────
class Sim:
    def __init__(self, T, P, DAYS, sector_map):
        self.T, self.DAYS = T, DAYS
        cal = P.index                                            # every DB session (SPY + all stream tickers)
        self.tk_list = list(P.columns); self.tk_ix = {t: k for k, t in enumerate(self.tk_list)}
        # MTM closes on the grid, forward-filled (a missing session marks at the last known close)
        self.CL = P.ffill().reindex(DAYS).to_numpy(float)
        # daily simple returns on the full session calendar (NaN where either close missing; NOT ffilled)
        Pa = P.to_numpy(float)
        self.RET = np.full_like(Pa, np.nan); self.RET[1:] = Pa[1:] / Pa[:-1] - 1
        # decision session for grid day i = last DB session strictly before DAYS[i]
        self.dec = np.searchsorted(cal.values, DAYS.values, side="left") - 1
        spy = P["SPY"].astype(float)
        ema = spy.ffill().ewm(span=200, adjust=False).mean()
        self.spy_bear = (spy.ffill() < ema).to_numpy()           # per session
        self.bear_dec = self.spy_bear[np.clip(self.dec, 0, None)]   # per grid day, known at the prior close
        self.spy_grid = spy.ffill().reindex(DAYS).to_numpy(float)
        self.bear_grid = pd.Series(self.spy_bear, index=cal).reindex(DAYS).ffill().to_numpy(bool)
        sec = [(sector_map.get(t) or "") for t in self.tk_list]
        self.sector = np.array([s if s else "Unknown" for s in sec], dtype=object)
        # candidate arrays
        self.c_tk = T["ticker"].map(self.tk_ix).to_numpy(np.int64)
        self.c_in = T["i_in"].to_numpy(np.int64); self.c_out = T["i_out"].to_numpy(np.int64)
        self.c_ret = T["ret"].to_numpy(float); self.c_ep = T["ep"].to_numpy(float)
        self.c_med = T["edge_med"].to_numpy(float); self.c_ord = T["orig_ord"].to_numpy(np.int64)

    def corr(self, a, b, j, win=60, min_obs=40):
        """Pearson correlation of daily returns of tickers a,b over the `win` sessions ending at session j
        (inclusive). NaN when fewer than min_obs paired observations."""
        if j - win + 1 < 1: return np.nan
        x = self.RET[j - win + 1:j + 1, a]; y = self.RET[j - win + 1:j + 1, b]
        m = np.isfinite(x) & np.isfinite(y)
        if m.sum() < min_obs: return np.nan
        x = x[m]; y = y[m]; sx = x.std(); sy = y.std()
        if sx == 0 or sy == 0: return np.nan
        return float(((x - x.mean()) * (y - y.mean())).mean() / (sx * sy))

    def order(self, seed):
        """best-edge-first: d_in asc, edge_med desc. Ties: seed None -> the original's row order (orig_ord);
        seed k -> a seeded random permutation inside each (d_in, edge_med) tie."""
        if seed is None: tb = self.c_ord.astype(float)
        else: tb = np.random.default_rng(int(seed)).random(len(self.c_ord))
        return np.lexsort((tb, -self.c_med, self.c_in))

    def run(self, slots=10, seed=None, offset=0, sector_cap=None, corr_max=None, bear_slots=None,
            dd_gov=None, dd_size=0.5, mtm=True, log_positions=False):
        n = len(self.DAYS); o = self.order(seed)
        ci = self.c_in[o]; starts = np.searchsorted(ci, np.arange(n + 1), side="left")
        eq = 1.0; open_ = []          # [tk, exit_i, size, ret, ep, entry_i, cand_row]
        held = set(); taken = 0; skipped_rule = {"sector": 0, "corr": 0, "bear": 0, "dd_half": 0}
        curve = np.full(n, np.nan); npos = np.zeros(n, np.int64); gross = np.zeros(n)
        peak = -np.inf; log = []
        for i in range(offset, n):
            still = []
            for p in open_:
                if p[1] <= i:
                    eq += p[2] * p[3]; held.discard(p[0])
                    if log_positions: log.append((p[6], p[5], p[1], p[2], p[3]))
                else: still.append(p)
            open_ = still
            j = int(self.dec[i])
            cap = slots
            if bear_slots is not None and self.bear_dec[i]: cap = bear_slots
            half = False
            if dd_gov is not None and i > offset and np.isfinite(curve[i - 1]) and curve[i - 1] <= (1 - dd_gov) * peak:
                half = True
            for r in o[starts[i]:starts[i + 1]]:
                if len(open_) >= cap: break
                t = self.c_tk[r]
                if t in held: continue
                if sector_cap is not None:
                    s = self.sector[t]
                    if s != "Unknown" and sum(1 for p in open_ if self.sector[p[0]] == s) >= sector_cap:
                        skipped_rule["sector"] += 1; continue
                if corr_max is not None and open_:
                    bad = False
                    for p in open_:
                        c = self.corr(t, p[0], j)
                        if c == c and c > corr_max: bad = True; break
                    if bad: skipped_rule["corr"] += 1; continue
                size = eq / slots
                if half: size *= dd_size; skipped_rule["dd_half"] += 1
                open_.append([t, int(self.c_out[r]), size, float(self.c_ret[r]), float(self.c_ep[r]), i, int(r)])
                held.add(t); taken += 1
            if bear_slots is not None and self.bear_dec[i] and len(open_) >= cap and starts[i + 1] > starts[i]:
                skipped_rule["bear"] += 1
            m = 0.0; g = 0.0
            if mtm:
                for p in open_:
                    c = self.CL[i, p[0]]
                    if c == c and p[4] > 0: m += p[2] * (c / p[4] - 1)
                    g += p[2]
            curve[i] = eq + m; npos[i] = len(open_); gross[i] = g
            peak = max(peak, curve[i])
        for p in open_:
            eq += p[2] * p[3]
            if log_positions: log.append((p[6], p[5], p[1], p[2], p[3]))
        out = metrics(self.DAYS, curve, eq, offset)
        out.update(taken=taken, skips=skipped_rule, slots=slots, seed=seed, offset=offset)
        if log_positions:
            out["curve"] = pd.Series(curve, index=self.DAYS).iloc[offset:]
            out["npos"] = pd.Series(npos, index=self.DAYS).iloc[offset:]
            out["gross"] = pd.Series(gross, index=self.DAYS).iloc[offset:]
            out["log"] = pd.DataFrame(log, columns=["cand", "i_entry", "i_exit", "size", "ret"])
        return out


def metrics(DAYS, curve, final_eq, offset=0):
    C = pd.Series(curve, index=DAYS).iloc[offset:]
    dd = float((C / C.cummax() - 1).min() * 100)
    yrs = (C.index[-1] - C.index[0]).days / 365.25
    cagr = (final_eq ** (1 / yrs) - 1) * 100 if final_eq > 0 else np.nan
    r = C.pct_change().replace([np.inf, -np.inf], np.nan).dropna()
    shp = float(r.mean() / r.std() * np.sqrt(252)) if r.std() > 0 else np.nan
    y21 = C[C.index <= "2021-12-31"]; y22 = C[C.index <= "2022-12-31"]
    base = float(y21.iloc[-1]) if len(y21) else 1.0
    r22 = (float(y22.iloc[-1]) / base - 1) * 100 if len(y22) else np.nan
    return dict(cagr=float(cagr), maxdd=dd, sharpe=shp, ret2022=float(r22), final=float(final_eq),
                start=str(C.index[0])[:10], end=str(C.index[-1])[:10])


def sector_map():
    return json.load(open(os.path.join(R, "data", "sector_map.json")))
