# Double Top — Webull / Trading Central definition (pasted by the user 2026-10-22, verbatim)

Implication: A Double Top is considered a bearish signal, indicating a possible reversal of the current uptrend to a new downtrend.

Description: Sometimes called an "M" formation because of the pattern it creates on the chart, the Double Top is one of the most frequently seen and common of the patterns. The Double Top is a reversal pattern of an upward trend in a financial instrument's price. The Double Top marks an uptrend in the process of becoming a downtrend. A Double Top consists of two well-defined, sharp peaks at approximately the same price level. The two tops are distinct and sharp. The pattern is complete when prices decline below the lowest low in the formation. The lowest low is called the "confirmation point". Analysts vary in their specific definitions of a Double Top. According to some, after the first top is formed, a reaction of at least 10% should follow. That decline is measured from high to low. The second rally back to the previous high (plus or minus 3%) should be on lower volume than the first. Other analysts maintain that the decline registered between the two tops should be at least 20% and the peaks should be spaced at least a month apart. The pattern is comprised of two distinct tops that appear near the same price level. Tops will have a significant amount of time between them - ranging from a few weeks to a year. Generally, volume in a Double Top is usually higher on the left top than the right. Volume tends to be downward as the pattern forms. Volume does, however, pick up as the pattern hits its peaks. Volume increases again when the pattern completes, breaking through the confirmation point.

Important Characteristics: uptrend preceding (fairly long and healthy); time between tops (longer = more important); the deeper the trough between the tops, the better; volume heaviest at the first peak, lighter at the second, picks up at breakout; pullback after breakout usual (the higher the breakout volume, the likelier the pullback); two peaks at different levels do not invalidate — less concern if the second peak does not reach the first.

Trading Considerations: pattern duration ~ influence duration; target > 5 %; inbound trend ≥ 2× pattern duration.

Criteria that Support: support/resistance around the target; the Double Top should be ABOVE the moving average (50-day short / 200-day long); MA changes direction within the pattern toward the pattern's direction; strong volume spike on confirmation, significantly above the pattern's average, with declining volume during the pattern; reversal patterns (engulfing lines, islands) at the peaks and valleys.

Criteria that Refute: no volume spike on confirmation (or constant/increasing volume during the pattern); pattern BELOW the MA; MA trending opposite; inbound trend significantly shorter than the pattern.

Underlying Behavior: two sharp advances on heavy volume (second lighter) exhaust buying power; the price fails at resistance twice and reverses; a pullback to the confirmation point after the breakout is usual.

## Port
DTP↓qN in backend/tc_events.py is the exact mirror of the Double Bottom port (two 5-5 pivot highs within ±3 %, decline ≥ 10 % between, 15–250 bars, preceding uptrend, confirmation = first close below the lowest low between the tops within 60 bars; quality: vol T2 < T1 · confirmation volume ≥ 1.5× pattern avg · tops above SMA50/200 · inbound advance ≥ 2× pattern). The "second peak may be lower" note is covered by the ±3 % band.
