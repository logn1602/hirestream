# ADR-0056: S-SCH-06 warns on a late burst

- **Status:** Accepted
- **Date:** 2026-12-06
- **Task:** T3.9
- **Amends:** SPEC §12.2 (a new check)

## Context
- **T3.5's `late_burst` drill:** the scheduling events sent in six hours of one day arrive three
  days late. Gold and the warehouse caught up on the arrival day, but no gate noticed: every run
  passed without a warning.
- **Shubh's call (2026-12-06):** yes to a scheduling lateness check, a §12 catalog change.
- **What silver holds:** each line's `sent_ts`, when the producer sent it, and `_arrival_ts`, when
  its object arrived (the file's mtime locally, LastModified on S3; ADR-0012). The difference is
  the line's delivery lag.
- **Ordinary lag** (`chaos.streams.delivery_lag`): 97% of lines arrive within 2 minutes, 2.7%
  after an hour to 3 days, 0.3% after a day to a week. About 2% arrive over a day late, and they
  scatter, since each line draws its own lag.
- **A burst differs in kind:** every line sent in a few hours arrives together, days later.
- **Volumes are small:** scheduling silver receives a median of 54 lines a day at tiny and 160 at
  dev.

## Decision
1. **S-SCH-06,** a `reconciliation` over scheduling silver (`config/dq/checks.yaml`):
   - **late lines:** those that arrived on the logical date more than 24 h after they were sent;
   - **windows:** for each sent hour, the 6 hours up to it, with `left` the late lines sent in
     them and `right` every line sent in them that had arrived by the logical date's end;
   - **observed:** the largest `left / right` over the windows with at least 5 late lines; with
     no such window, a pass;
   - **a warning above 0.5** (`fail: 0.5` at severity warn), never blocking.
2. **The thresholds come from measurements:** four lakes, every arrival day, the check itself.

   | Lake | Days | Days with a window of 5 late lines | Largest share | Warned |
   |---|---|---|---|---|
   | tiny | 89 | none | none | none |
   | tiny with `late_burst` | 89 | 1 | 1.0 (8 of 8) | 2025-03-25, the arrival day |
   | dev | 368 | 2 | 0.058 (5 of 86) | none |
   | dev with `late_burst` | 368 | 3 | 1.0 (16 of 16) | 2025-11-27, the arrival day |

3. **The drill asserts it:** `late_burst` now runs the silver gate each day and requires S-SCH-06
   to warn on the arrival day in the late lake and on no day in the other.

## Alternatives considered
- **Counting the day's late lines, or their share of its arrivals:** the count grows with volume.
  At tiny an ordinary day has up to 5 late lines and the burst's day 8; at dev ordinary days reach
  11 and the burst's day 20. No one threshold serves both, and a smaller burst sits inside an
  ordinary day's range.
- **A volume anomaly on the day's late lines** (S-JB-06's robust z-score): with a median of 1 to
  3 late lines a day, the MAD's floor of one line makes dev's worst ordinary day (11) a 5.4-sigma
  event.
- **A high percentile of the day's lag:** one week-late line on a quiet day moves it.
- **Blocking:** late lines are still correct lines. Silver files them by event date and the run
  rebuilds the days they belong to, so stopping the run would only delay the catch-up.
- **A window around each late line instead of hour buckets:** the same answer on these lakes,
  with more SQL.

## Consequences
- **An operator hears of a burst on the day it lands,** with its windows in the sample, and the
  RUNBOOK says which published numbers moved.
- **What passes:** a burst of fewer than 5 lines, or one that leaves more than half of each
  window's lines on time; at tiny's volume either looks like ordinary lateness. A delay under
  24 h passes too, since ordinary lag reaches 3 days.
- **The check reads 9 days of sends,** enough for a week-late line's window.
- **The job board gets no twin:** the call was for scheduling, and the job board has no burst
  incident to measure one against.
- **In the cloud,** `_arrival_ts` is an object's LastModified, which Firehose's buffering delays
  by minutes, far below 24 h.

## References
- SPEC §6.8, §12.2, §19; ADR-0012, ADR-0030, ADR-0045; RUNBOOK "S-SCH-06", "Drills"
  (`late_burst`).
