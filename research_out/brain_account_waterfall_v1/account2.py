"""BRAIN_ACCOUNT_WATERFALL_V1 — account engine.

A copy of research_out/exit_compare_v1/account.py (Account, identical arithmetic and order of operations, so S3/S4/S5
reproduce EXIT_COMPARE X3 B / X3 L / X2_nothrottle L run for run) with five additions, all off by default:
  * dd_cut   : the drawdown-throttle table is a parameter (EXIT_COMPARE hard-coded the OLD {.05:.75,.10:.50,.15:0}).
  * cost     : entry-cost basis multiplier is a parameter (the cost-0 re-run).
  * same-day exits: a next-open entry (kernel mode 1) can stop out on its own entry bar. The original engine would never
               close such a position. Here its P&L is booked at the end of that session's entry loop (the slot is used
               intraday only), so it does not change that session's sizing.
  * throttle_style="live": descriptive copy of brain/live.py run_universe after the 2026-10-24 fix — the unthrottled
               order must FULLY fit every cap, then the throttled order (shares x m) must fit the book budgets shrunk
               to m x the risk cap and m x the 90 % gross/cash cap.
  * returns the taken-candidate mask, the daily MTM curve and per-year returns.
"""
import numpy as np

RISK_PCT, MAX_POS = 0.01, 0.12                       # brain/sizing.py SizingConfig
MAX_RISK, MAX_GROSS, CASH_RES, MAX_SEC = 0.10, 1.00, 0.10, 0.40   # brain/portfolio.py PortfolioConfig
DD_OLD = {0.05: 0.75, 0.10: 0.50, 0.15: 0.0}        # EXIT_COMPARE_V1 (before commit 35f5a59)
DD_NEW = {0.05: 0.75, 0.10: 0.50, 0.15: 0.25}       # brain/portfolio.py today (commit 35f5a59, 2026-10-24)
YEARS = ["2021", "2022", "2023", "2024", "2025", "2026"]


def dd_mult(dd, table):
    m = 1.0
    for d in sorted(table):                           # portfolio_check: last threshold reached wins
        if dd >= d:
            m = table[d]
    return m


class Account:
    def __init__(self, cal, c, cal_of_bar, tk_id, sec_id, core, ent_day, E, q):
        self.cal = cal; self.c = c; self.cal_of_bar = cal_of_bar
        self.tk_id = tk_id; self.sec_id = sec_id; self.core = core
        self.ent_day = ent_day; self.E = E; self.q = q
        self.n = len(cal)

    def order(self, seed):
        tb = np.random.default_rng(int(seed)).random(len(self.ent_day))
        o = np.lexsort((tb, ~self.core, self.ent_day))   # day asc, core first, random tie-break
        starts = np.searchsorted(self.ent_day[o], np.arange(self.n + 1), side="left")
        return o, starts

    def run(self, exit_day, xbar, stop, ret, seed, offset, mode="brain", throttle=True, slots=10,
            dd_cut=DD_OLD, cost=0.0015, throttle_style="engine"):
        o, starts = self.order(seed)
        n = self.n
        booked = 1.0; peak = 1.0
        open_ = {}
        by_exit = {}
        held = set()
        took = np.zeros(len(self.ent_day), bool)
        curve = np.full(n, np.nan); gross_frac = np.full(n, np.nan); npos = np.zeros(n, np.int64)
        taken = 0; last_entry = None
        skipped = {"ticker": 0, "risk": 0, "gross": 0, "sector": 0, "halt": 0, "slots": 0, "size": 0, "shrunk_book": 0}
        sec_val = {}; tot_risk = 0.0; tot_val = 0.0
        for t in range(offset, n):
            for r in by_exit.pop(t, ()):                       # 1) exits booked
                p = open_.pop(r)
                booked += p[1] * ret[r] / 100.0
                tot_risk -= p[2]; tot_val -= p[3]; sec_val[p[4]] -= p[3]
                held.discard(p[5])
            if booked > peak:
                peak = booked
            dd = (peak - booked) / peak if peak > 0 else 0.0
            m = dd_mult(dd, dd_cut) if (mode == "brain" and throttle) else 1.0
            sameday = 0.0
            for r in o[starts[t]:starts[t + 1]]:               # 2) entries at the close
                tk = self.tk_id[r]
                if tk in held:
                    skipped["ticker"] += 1; continue
                E = self.E[r]; s = self.sec_id[r]
                if mode == "brain":
                    if m <= 0.0:
                        skipped["halt"] += 1; continue
                    sd = E - stop[r]
                    if not (sd > 0):
                        skipped["size"] += 1; continue
                    sh = RISK_PCT * booked / sd
                    if sh * E > MAX_POS * booked:                # 12 % position cap
                        sh = MAX_POS * booked / E
                    if throttle_style == "engine":
                        sh *= m                                 # EXIT_COMPARE: size x m, caps unchanged
                        risk = sh * sd; val = sh * E
                        if tot_risk + risk > MAX_RISK * booked + 1e-12:
                            skipped["risk"] += 1; continue
                        if tot_val + val > min(MAX_GROSS, 1 - CASH_RES) * booked + 1e-12:
                            skipped["gross"] += 1; continue
                        if sec_val.get(s, 0.0) + val > MAX_SEC * booked + 1e-12:
                            skipped["sector"] += 1; continue
                    else:                                       # live.run_universe (descriptive)
                        risk0 = sh * sd; val0 = sh * E
                        if tot_risk + risk0 > MAX_RISK * booked + 1e-12:
                            skipped["risk"] += 1; continue
                        if tot_val + val0 > min(MAX_GROSS, 1 - CASH_RES) * booked + 1e-12:
                            skipped["gross"] += 1; continue
                        if sec_val.get(s, 0.0) + val0 > MAX_SEC * booked + 1e-12:
                            skipped["sector"] += 1; continue
                        sh *= m; risk = sh * sd; val = sh * E
                        if m < 1.0 and (tot_risk + risk > m * MAX_RISK * booked + 1e-12 or
                                        tot_val + val > m * min(MAX_GROSS, 1 - CASH_RES) * booked + 1e-12):
                            skipped["shrunk_book"] += 1; continue
                else:
                    if len(open_) >= slots:
                        skipped["slots"] += 1; continue
                    val = booked / slots; sh = val / E; risk = sh * (E - stop[r])
                    if sec_val.get(s, 0.0) + val > MAX_SEC * booked + 1e-12:
                        skipped["sector"] += 1; continue
                basis = sh * E * (1 + cost)
                took[r] = True; taken += 1; last_entry = t
                if exit_day[r] <= t:                           # next-open entry stopped out on its entry bar
                    sameday += basis * ret[r] / 100.0
                    continue
                open_[r] = [sh, basis, risk, val, s, tk, self.q[r], xbar[r]]
                by_exit.setdefault(int(exit_day[r]), []).append(r)
                held.add(tk); tot_risk += risk; tot_val += val; sec_val[s] = sec_val.get(s, 0.0) + val
            booked += sameday
            mv = 0.0; basis_sum = 0.0                          # 3) mark to market
            for r, p in open_.items():
                j = p[6]
                while j < p[7] and self.cal_of_bar[j + 1] <= t:
                    j += 1
                p[6] = j
                mv += p[0] * self.c[j]; basis_sum += p[1]
            eq = booked - basis_sum + mv
            curve[t] = eq; gross_frac[t] = mv / eq if eq > 0 else np.nan; npos[t] = len(open_)
        assert not open_, "positions left open past the calendar end"
        return metrics(self.cal, curve, offset) | {"trades": taken, "skipped": skipped, "took": took,
                                                   "mean_gross": float(np.nanmean(gross_frac[offset:])),
                                                   "mean_npos": float(npos[offset:].mean()),
                                                   "final_booked": booked, "curve": curve,
                                                   "last_entry": str(self.cal[last_entry]) if last_entry is not None else None}


def metrics(cal, curve, offset):
    C = curve[offset:]; d = cal[offset:]
    dd = float((C / np.maximum.accumulate(C) - 1).min() * 100)
    yrs = (np.datetime64(d[-1]) - np.datetime64(d[0])).astype(int) / 365.25
    cagr = ((C[-1] / C[0]) ** (1 / yrs) - 1) * 100 if C[-1] > 0 else np.nan
    r = C[1:] / C[:-1] - 1
    shp = float(r.mean() / r.std() * np.sqrt(252)) if r.std() > 0 else np.nan
    e21 = np.flatnonzero(d <= "2021-12-31"); e22 = np.flatnonzero(d <= "2022-12-31")
    base = C[e21[-1]] if len(e21) else C[0]
    r22 = (C[e22[-1]] / base - 1) * 100 if len(e22) else np.nan
    yr = {}
    prev = C[0]
    for y in YEARS:                                   # calendar-year returns; 2021 = Q4 from the run start
        e = np.flatnonzero(d <= f"{y}-12-31")
        if not len(e):
            yr[y] = np.nan; continue
        yr[y] = float((C[e[-1]] / prev - 1) * 100); prev = C[e[-1]]
    return {"cagr": float(cagr), "maxdd": dd, "sharpe": shp, "ret2022": float(r22), "start": str(d[0]), "end": str(d[-1]),
            **{f"y{y}": v for y, v in yr.items()}}
