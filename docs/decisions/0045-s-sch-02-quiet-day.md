# ADR-0045: S-SCH-02 fails only from 3 quarantined lines up

- **Status:** Accepted
- **Date:** 2026-12-03
- **Task:** T3.2 (T3.2a)
- **Amends:** SPEC §12.2 (S-SCH-02's fail line); answers ADR-0031's open question

## Context
- **SPEC §12.2:** S-SCH-02 and S-JB-02 judge the share of a run's lines that silver quarantined:
  a warning above 0.3%, a failure above 1%. Both block, so a failure stops gold and the load
  (SPEC §12.1's circuit breaker).
- **A quiet day is small:** at dev the scheduling service sends 17 to 205 lines a day (median
  165), so one stray malformed line can be 0.5% to 5.9% of a run.
- **Measured in T2.11b on dev's daily data (ADR-0031):** the 1% line fails 16 days of 367. Seven
  are the injected timezone bug, whose events can't be placed; nine are one to three ordinary
  malformed lines on a quiet day. At dev's volume the bug (2 to 4 lines a day) and the noise (1
  to 3) overlap, so no rule separates them cleanly.

  | Rule | Days that fail | Of them in the bug's 14 days |
  |---|---|---|
  | SPEC: over 1% of the run's lines | 16 | 7 |
  | over 1%, and at least 3 lines | 3 | 2 |
  | over 1%, and at least 5 lines | 0 | 0 |
  | over 1% of the trailing 7 days' lines | 13 | 3 |

- **Why it matters now:** T3.2 runs the gates daily, and Phase 3's exit wants 14 days with no
  manual step. Under SPEC's line, a stray line would stop the daily DAG about once every six
  weeks at dev.
- **Shubh's call (2026-12-03):** at least 3 quarantined lines, ADR-0031's recommendation.

## Decision
1. **S-SCH-02 fails above 1% only when the run quarantined at least 3 lines.** Past 1% with one
   or two, it warns. The warning line (0.3%) is unchanged, and the observed value is still the
   true share.
2. **A reconciliation's `min_left_to_fail`**, a type parameter rather than a rewrite of
   S-SCH-02's query:
   - a gap past `fail` fails only on a row whose `left` reaches the floor, and warns otherwise;
   - it needs a `fail` line and a positive number (`hirestream.dq.spec`);
   - the catalog sets `min_left_to_fail: 3` on S-SCH-02.
3. **S-JB-02 keeps SPEC's line.** The job board sends thousands of lines a day, and no dev day
   came near 1% (worst 0.31%).
4. **Tests:**
   - the type: a 2% gap on 2 lines warns, on 3 fails, and a widest gap below the floor doesn't
     hide another row that reaches it;
   - S-SCH-02 through the catalog: 1 of 17 and 2 of 165 warn, 3 of 165 and 3 of 100 fail, 2 of
     1,000 pass; 11 of 1,000 still fails, as before.

## Alternatives considered
- **Keep SPEC's 1%:** nine days a year would stop the daily DAG on data that is fine.
- **At least 5 lines:** no dev day fails, including the timezone bug's: the gate would miss the
  incident it exists to catch.
- **1% of the trailing 7 days:** still 13 days, because January's days are tiny, and a pooled
  week reports a problem days after it starts.
- **The floor inside S-SCH-02's SQL** (counting fewer than 3 lines as 0): the stored observed
  value would no longer be the run's share, and a quiet day's stray line would vanish instead of
  warning.
- **Below the floor, pass:** a warning keeps the line visible in Pipeline Health and in Slack
  without stopping the run.

## Consequences
- **At dev, 3 days a year fail, 2 of them in the bug's window;** the other days past 1% warn.
  At full, about eight times dev's volume, the bug's roughly 26 lines a day still fail every day.
- **A real producer problem that sends only one or two bad lines a day** now warns instead of
  failing. A warning names the reason in its sample, and the RUNBOOK says a repeat is a producer
  problem.
- **The floor is generic:** another reconciliation can take one with an ADR, as S-SCH-02 did.

## References
- SPEC §12.1 and §12.2; ADR-0030 (check types); ADR-0031 (the checks of a run, the measurement).
