# FAILED_IGNITION_V1 — failed first ignition → base → second ignition

Sealed 2026-10-22, seal `5b6a619b866f6ff3`, k = 2. Code, spec and `out.txt` are in `research_out/failed_ignition_v1/`.

## Verdict: THIN — no verdict on A or B

The rule is written entirely in ATR units:

1. **First ignition:** a day ≥ +1.5 ATR on B/VB volume.
2. **Failure next day:** a day ≤ −1.5 ATR on B/VB volume that gives back ≥ 75 % of the ignition's gain.
3. **Base:** 3-15 bars that hold the pre-ignition 20-bar low within 0.5 ATR.
4. **Second ignition:** a day ≥ +1.5 ATR on B/VB volume that closes ≥ the first ignition's close.

This fired only **55 times in the whole liquid $8+ universe from 2021-10 to 2026-07**: 12 in MINE and 41 in VERIFY. The registered minimum was 200 per window.

**Sanity check.** Only 2 of the user's 5 motivating episodes fit the written rule, and both on a later bar: AMD on 2026-04-16 (not 04-01/02) and RDW on 2026-05-14 (not 05-08). The other three, and AMD's and RDW's main moves, were looser versions of the picture. For example, OKLO's "failure" was −5.5 % on N volume.

## Descriptive only (tiny n — not evidence)

| | n | raw mean | win | adj vs control |
|---|---:|---:|---:|---:|
| SEQ MINE | 12 | −5.50 | 33 % | −10.58 |
| SEQ VERIFY | 41 | +0.32 | 34 % | −2.08 |
| plain ignition MINE | 10,815 | −1.62 | 39 % | −0.06 |
| plain ignition VERIFY | 16,650 | +1.45 | 44 % | +0.25 |

On these few cases the strict sequence is, if anything, worse than a plain ignition, never better. Sub-splits by band, ATR and base length have n of 5-29 and swing ±18 pp, so they are noise.

## Expectation check

- **A and B:** not testable (THIN).

## Consequence

- **The strict pattern is too rare to matter.** It fires about 10 times a year across the universe.
- **The visual pattern is looser than any precise rule.** The five examples share a story, a failed spike, absorption and a re-try, more than a geometry. A looser rule would be a new family with its own k, written before looking.
- **Nothing is built.**
