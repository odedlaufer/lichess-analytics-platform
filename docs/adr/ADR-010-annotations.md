# ADR-010: Clock and eval annotations (PRD Q3, FR-SP4, DQ-09)

- Status: Accepted
- Date: 2026-11-25

## Evidence: when annotations appear (`tools/probe_annotations.py`, first 2 MB per month)
| Months | Games with `%clk` | Games with `%eval` |
| --- | --- | --- |
| 2013-01 … 2017-03 | 0 | ~7–15% (analysed games) |
| 2017-04 … 2018-06 | ~99.4% | ~7–9% |

Formats: `[%clk H:MM:SS]` = clock remaining after the move; `[%eval 0.24]` = pawns from
White's view, `[%eval #-3]` = mate. Recent files are pzstd-style (skippable frame + data
frame, repeated); readers must read across frames (`read_across_frames=True`).

## Decisions
- **Spark SQL only** (FR-SP5): `regexp_extract_all` + higher-order functions (`transform`,
  `filter`, `forall`). Regexes are passed as SQL raw literals (`r'...'`).
- **game_time_stats**: final clock and average time per move per side
  (`(base + n·increment − final) / n`, floored at 0); time trouble = the side's clock fell
  below max(10% of base, 5 s). Correspondence (no base) is excluded.
- **DQ-09**: clocks ≥ 0 and never rising by more than the increment (+1 s rounding);
  violating games get no stats row, stay in silver, and are counted in `ops.dq_results`.
- **game_eval_stats**: Lichess's rule (lila `Advice.scala`): wc = 2/(1+e^(−0.00368208·cp)) − 1,
  cp capped at ±1000 with mate = ±1000; a blunder lowers the mover's wc by ≥ 0.3. The first
  ply has no "before" eval and is not judged. `max_eval_swing_pawns` = largest |Δcp| / 100.
- Evals are assumed to follow plies in order (Lichess analyses every ply).

## Addendum (2026-11-27): quadratic evaluation on real clocks
The first 2017-04 run spent 58,794 CPU-seconds in one stage (5.3 GB input, no spill) and
was stopped after 255 min. Cause: arrays indexed inside a lambda (`w[i]`, `wc[i]`) are not
materialised; Spark inlines the whole expression, so each element access re-ran the regex
over the full movetext (quadratic per game). Benchmark, 2,000 games:

| Moves per game | Before | After |
| ---: | ---: | ---: |
| 20 | 10.7 s | 4.7 s |
| 40 | 31.8 s | 3.6 s |
| 80 | 113.1 s | 4.6 s |

Fix: neighbours are paired with `zip_with(slice(a, 2, n), slice(a, 1, n - 1), ...)` so arrays
are referenced only outside lambdas (Spark's common-subexpression elimination then applies).
Rule for this repo: never index an array column inside a higher-order-function lambda.

## Addendum (2026-11-29): clock rises are real, not errors
On 2017-04 the original DQ-09 ("never rise beyond the increment") dropped 121,618 games
(1.08%). Lichess lets a player give the opponent +15 s per click ("Give more time", allowed
in rated games when enabled) and applies lag compensation (small jumps), so rising clocks
are normal Lichess behaviour (Lichess forum threads on both).

Decision: rises are measured, not rejected. `white/black_time_added_s` = sum of rises
beyond the increment larger than 1 s; average move time includes it. DQ-09 now checks
that every clock parses and is non-negative. Deviation from the PRD's DQ-09 wording.

Result on 2017-04: all 11,273,096 games with clocks have stats (0 dropped); 72,369 (0.64%)
have time added between moves. Known limitation: ~49k games (0.4%) have a first clock above
base + increment (old rule's first-move check); time given before move 1 is not counted as
added time, so their average move time can be slightly understated.
