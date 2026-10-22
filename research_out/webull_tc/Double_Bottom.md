# Double Bottom — Webull / Trading Central definition (pasted by the user 2026-10-22, verbatim)

Implication: A Double Bottom is considered a bullish signal, indicating a possible reversal of the current downtrend to a new uptrend.

Description: Double Bottoms are considered to be among the most common of the patterns. Since, they seem to be so easy to identify, the Double Bottom should be approached with caution by the investor. The Double Bottom is a reversal pattern of a downward trend in a stock's price. The Double Bottom marks a downtrend in the process of becoming an uptrend. A Double Bottom occurs when prices form two distinct lows on a chart. A Double Bottom is only complete, however, when prices rise above the high end of the point that formed the second low. The two lows will be distinct. The pattern is complete when prices rise above the highest high in the formation. The highest high is called the "confirmation point". Analysts vary in their specific definitions of a Double Bottom. According to some, after the first bottom is formed, a rally of at least 10% should follow. That increase is measured from high to low. This should be followed by a second bottom. The second bottom returning back to the previous low (plus or minus 3%) should be on lower volume than the first. Other analysts maintain that the rise registered between the two bottoms should be at least 20% and the lows should be spaced at least a month apart. Sometimes the two lows comprising a Double Bottom are not at exactly the same price level. This does not necessarily render the pattern invalid. Analysts advise that if the second low varies in price from the first low by more than 3% or 4%, the pattern may be less reliable. The bottoms will have a significant amount of time between them - ranging from a few weeks to a year depending on whether an investor is viewing a weekly chart or a daily chart. Generally, volume in a Double Bottom is usually higher on the left bottom than the right. Volume tends to be downward as the pattern forms. Volume does, however, pick up as the pattern hits its lows. Volume increases again when the pattern completes, breaking through the confirmation point.

Important Characteristics: Downtrend preceding; time between bottoms (longer = more important; some look for ≥ 1 month); increase from first low (~20% for some, ≥ 10% adequate for others; rounded or irregular); volume heaviest at the first low, lighter at the second, picks up at breakout; a pullback after the breakout is usual.

Trading Considerations: duration of the pattern ~ duration of its influence; target price should offer > 5%; inbound trend should be at least two times the duration of the pattern.

Criteria that Support: support/resistance region around the target; the Double Bottom should be BELOW a moving average of appropriate length (50-day for short patterns, 200-day for longer); the MA should change direction within the pattern toward the pattern's direction; a strong volume spike on the confirmation day, significantly above the pattern's average volume, with volume declining on average during the pattern; other reversal patterns (engulfing lines, islands) at the valleys.

Criteria that Refute: no volume spike on confirmation (or constant/increasing volume during the pattern); pattern ABOVE the moving average; MA trending opposite; inbound trend significantly shorter than the pattern duration.

Underlying Behavior: two well-defined lows at approximately the same price level — prices fall to support, rally, fall to support again, then break through the resistance line.

## Port into backend/tc_events.py (DBT↑, and DTP↓ as the mirror)
CORE (must hold, event stamped on the confirmation bar):
- two confirmed 5-5 pivot lows L1 (first) and L2 (second), L2 within ±3 % of L1;
- rise between them: highest high between L1 and L2 ≥ 10 % above L1 (TC: "at least 10 %"; 20 % is the stricter reading);
- spacing 15..250 bars (a few weeks to a year on a daily chart);
- preceding downtrend: close at L1 below the close 20 bars before L1;
- confirmation = first CLOSE above the confirmation point (the highest high between the two lows), within 60 bars of L2.
QUALITY flags appended as a count (DBT↑ q=n/4): volume at L2 < volume at L1 · confirmation-day volume ≥ 1.5× the pattern's average · pattern lows below SMA50 (short, ≤ 40 bars) or SMA200 (long) · inbound trend (bars of decline before L1) ≥ 2× the pattern length.
