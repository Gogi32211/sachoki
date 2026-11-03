"""SPIKE_RETEST_V1 detector — the ↩️ Spike-Retest tab (backend/ai_journal/spike_zones.py _retest_frame, 1D defaults), made
strictly causal: at bar t only bars ≤ t are used; the trade enters next open (Book21).

  spike    = volume ≥ VOL_X × avg_vol_20d and high > low
  episode  = spikes ≤ GAP bars apart; the candle = the episode's biggest volume-multiple bar SO FAR (a bigger later spike in
             the same episode replaces it and the scan restarts from it — the tab picks the max of the finished episode)
  zone     = candle [low, high] (range) or [min(o,c), max(o,c)] (body)
  scan     bars after the candle, while t ≤ last spike of the episode + WITHIN (a bar that starts a NEW episode can still be
           the retest of the previous one — tab parity):
             RETEST  = 'left' (an earlier close > top) and t > last spike and low_t ≤ top and close_t > top and
                       run = max high since the candle / top − 1 ≥ MIN_RUN   → event, the episode is done
             a close < bottom → the zone is broken, the episode is done (no event)
             ABOVE   = (control for H3) same conditions but low_t > top (held above, no touch) — every such bar until the retest
  The run filter is checked at the event; a retest with run < MIN_RUN ends the episode without an event (as the tab: first
  retest only, the UI hides it)."""
import numpy as np
from numba import njit

VOL_X, GAP, WITHIN, MIN_RUN = 3.0, 2, 10, 0.02


K = 32          # concurrently tracked episodes per series (each older episode keeps its own scan, as in the tab)


@njit(cache=True)
def detect(o, h, l, c, v, av, body, ev, ab, f_mult, f_depth, f_under, f_run):
    n = len(c)
    S = np.full(K, -1); LAST = np.full(K, -100); TOP = np.zeros(K); BOT = np.zeros(K); LEFT = np.zeros(K, np.bool_)
    PEAK = np.zeros(K); DONE = np.ones(K, np.bool_)
    cur = -1                                                          # slot of the most recent episode
    for t in range(n):
        sp = av[t] > 0 and v[t] >= VOL_X * av[t] and h[t] > l[t]
        ext = sp and cur >= 0 and t - LAST[cur] <= GAP                # t joins the most recent episode
        bigger = ext and v[t] / av[t] > v[S[cur]] / av[S[cur]]        # … and replaces its candle
        for e in range(K):
            if S[e] < 0 or DONE[e] or (e == cur and bigger):
                continue
            if t > LAST[e] + WITHIN:
                DONE[e] = True
                continue
            inep = e == cur and ext                                  # t is part of this episode → cannot be its retest
            top = TOP[e]; bot = BOT[e]
            if LEFT[e] and not inep and c[t] > top:
                run = PEAK[e] / top - 1.0
                if l[t] <= top:
                    if run >= MIN_RUN:
                        m = v[S[e]] / av[S[e]]
                        if not ev[t] or m > f_mult[t]:
                            ev[t] = True; f_mult[t] = m; f_run[t] = run
                            f_depth[t] = min((top - l[t]) / (top - bot), 9.99); f_under[t] = l[t] < bot
                    DONE[e] = True
                    continue
                elif run >= MIN_RUN:
                    ab[t] = True
            if c[t] < bot:
                DONE[e] = True
                continue
            if c[t] > top:
                LEFT[e] = True
            if h[t] > PEAK[e]:
                PEAK[e] = h[t]
        if sp:
            if not ext:                                               # a new episode → a free slot
                cur = -1
                for e in range(K):
                    if S[e] < 0 or DONE[e]:
                        cur = e
                        break
                if cur < 0:                                           # all slots busy: drop the oldest
                    cur = int(np.argmin(LAST))
            if not ext or bigger:
                S[cur] = t
                if body:
                    TOP[cur] = max(o[t], c[t]); BOT[cur] = min(o[t], c[t])
                else:
                    TOP[cur] = h[t]; BOT[cur] = l[t]
                LEFT[cur] = False; PEAK[cur] = TOP[cur]; DONE[cur] = not (TOP[cur] > BOT[cur])
            LAST[cur] = t


def run(o, h, l, c, v, av, body=False):
    n = len(c)
    out = dict(ev=np.zeros(n, np.bool_), ab=np.zeros(n, np.bool_), mult=np.full(n, np.nan), depth=np.full(n, np.nan),
               under=np.zeros(n, np.bool_), run=np.full(n, np.nan))
    detect(*(np.asarray(x, float) for x in (o, h, l, c, v, av)), body, out["ev"], out["ab"], out["mult"], out["depth"], out["under"], out["run"])
    return out
