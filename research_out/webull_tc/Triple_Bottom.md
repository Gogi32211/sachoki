# Triple Bottom — Webull / Trading Central definition (pasted by the user 2026-10-22, verbatim)

Implication: A Triple Bottom is considered a bullish signal, indicating a possible reversal of the current downtrend to a new uptrend.

Description: The Triple Bottom is composed of three sharp lows, all at about the same price level. Investors should note that the three lows tend to be sharp. While the three lows should be sharp and distinct, the highs of the pattern can appear to be rounded. The pattern is complete when prices rise above the highest high in the formation. The highest high is called the "confirmation point". The highs should be fairly rounded in shape, although it is not absolutely necessary for the validity of the pattern. The Triple Bottom is a reversal pattern and illustrates a downtrend in the process of becoming an uptrend. It is, therefore, vital to the validity of the pattern that it commence with prices moving in a downtrend. Generally, volume in a Triple Bottom tends to trend downward as the pattern forms. Volume tends to be lighter on each successive low. Volume then picks up as prices rise above the confirmation point and break into the new upward trend. An investor should not dismiss a Triple Bottom if volume does not display this pattern. The pattern can take several months to form and, during that time, volume can be irregular and unpredictable. Volume should be higher at the lows than on the days leading to the lows.

Important Characteristics: duration (usually longer than other patterns; longer = greater significance); need for a downtrend (essential); volume diminishing as the pattern progresses, a burst on breakout; pullback after breakout very common; symmetry — a fairly regular progression among three well-separated lows, wary of a lot of white space.

Trading Considerations: duration ~ influence; target > 5 %; inbound trend ≥ 2× pattern duration.

Criteria that Support: support/resistance around the target; pattern BELOW the MA (50-day short / 200-day long); MA changes direction within the pattern toward the pattern's direction; strong volume spike on confirmation (significantly above the pattern's average) with declining volume during the pattern; other reversal patterns (engulfing lines, islands) at the peaks and valleys.

Criteria that Refute: no volume spike on confirmation (or constant/increasing volume during the pattern); pattern ABOVE the MA; MA trending opposite; inbound trend significantly shorter than the pattern.

Underlying Behavior: at the first low sellers become scarce, buyers step in; the support level is established and the next two lows are sharp and quick.

## Port (backend/tc_events.py — TBT↑qN, mirror TTP↓qN)
CORE: three confirmed 5-5 pivot lows L1 < L2 < L3 in time, each within ±3 % of L1; each gap ≥ 10 bars (well separated), total span 20..300 bars; symmetry: the two gaps' ratio within [0.5, 2]; preceding downtrend (close at L1 < close 20 bars earlier); confirmation = first close above the highest high between L1 and L3, within 60 bars of L3.
QUALITY (q = 0..4): volume lighter on each successive low (v3 < v2 < v1) · confirmation volume ≥ 1.5× the pattern's average · lows below SMA50 (span ≤ 40) / SMA200 · inbound decline ≥ 2× span. TC gives no rise % for the Triple Bottom (unlike the Double), so none is required.
