# ADR-0051: An ATS decision never comes before the application's last change

- **Status:** Accepted
- **Date:** 2026-12-05
- **Task:** T3.4 (T3.4a)
- **Amends:** ADR-0008 (decision times)

## Context
- **How the ATS stamps a decision:** `ATS._at(day, app)` picks a random moment in business hours
  (`scheduling.business_hours_local`, 9 to 17) on the decision's day, local to the req's city.
  Gate decisions, closures after a req fills or is cancelled, offer decisions, no-start
  corrections and withdrawals when an employee leaves all use it. A stage change records that
  moment as `changed_at`, and the application takes it as `updated_at`.
- **Its blind spot:** the moment ignores when the application last changed. A submission at
  23:16 in Seattle is 07:16 UTC the next day, and a recruiter in Bengaluru deciding that next day
  works from 03:30 UTC. Found while designing the live tail (T3.4), on the dev preset:
  A000000852, submitted 2025-01-08 07:16 UTC, rejected 03:51 UTC the same UTC day.
- **How often:** a pass over each preset's ATS rows, before and after the fix:

  | Preset | Stage changes moved | Applications | Scheduling files | Ground truth |
  |---|---|---|---|---|
  | tiny | 2 (both `position_filled`) | 2 | 0 | unchanged |
  | dev | 93: 78 `position_filled`, 8 `not_selected`, 4 advances, 2 `req_cancelled`, 1 withdrawal | 89 | 68 of 17,469 | unchanged |

  The moves run from 2 minutes to 21 hours later, 2.2 hours at the median. Most are closures on
  the day a req fills: a closure with no delay (`req_closed_rejection_delay_days` starts at 0)
  drawn in the morning, for an application that changed that afternoon. The scheduling files are
  the interview cancellations that follow a closure, stamped at its time.
- **Why it mattered now:** a full backfill loads the ATS's final state, so the reversal was
  invisible: an application's `changed_at` rows were out of order and its `updated_at` was older
  than one of its own changes, and no check looks for either. The live tail (T3.4b) commits one
  simulated day at a time, so the extract sees each day's version of a row, and silver keeps the
  version with the latest `updated_at` (ADR-0022). A version that moved back in time would lose
  to the stale one before it.
- **Shubh's call (2026-12-05):** fix it in its own PR before the live tail, with a test that
  fails on the old generator.

## Decision
1. **A decision waits for the application:** `_at` returns the later of the business-hours
   moment and the application's `updated_ms`. Equal is allowed: the decision then shares the
   instant of the change it follows.
2. **The random stream doesn't move:** the business-hours moment is still drawn, so every other
   draw, and every other output, stays as it was. Only the reversed decisions, and the interview
   cancellations stamped from them, change.
3. **Tested:**
   - `test_a_decision_never_comes_before_the_application` forces the case: business hours of 9
     to 10 in Bengaluru, every first screen rejected after exactly one day, and a submission at
     23:30 in Seattle (07:30 UTC). The old generator stamped the rejection at 03:30 to 04:30
     UTC every time; now it shares the submission's instant.
   - `test_an_applications_changes_run_forward_in_time` checks every application of the test
     module's tiny ATS run (the ATS without the scheduling engine): its changes are in time
     order, and `updated_at` is the newest. The old generator failed it on A000001375
     (submitted 20:12 UTC, closed 19:46 UTC the same day).

## Alternatives considered
- **Draw the moment after the last change, within business hours:** more realistic for a
  decision days later, but a new draw shifts every later draw of the `ats` stream and changes
  most of the output, with a recalibration (ADR-0016) to show it changed nothing that matters.
- **Push the decision to the next business morning:** a late submission's next-day rejection
  would move a whole day, which the stage delays don't intend, and it still needs a rule for
  closures on the day a req fills.
- **Leave the generator and make silver order versions by extract:** silver's merge is by
  `updated_at` on purpose (a row the source changed without moving `updated_at` is a source
  defect it should not hide), and the out-of-order `changed_at` rows would stay.

## Consequences
- **Generated data changes at every preset,** in the counts above: a regenerated tiny lake gives
  two stage changes later times, a regenerated dev lake 93. Calibration and the ground truth are
  unchanged (the truth's sha256 is the same at tiny and dev). A lake generated before this fix
  still loads and runs; it just keeps the reversed rows.
- **Decisions can share an instant with the change before them,** mostly closures on a fill day.
  Silver breaks an `updated_at` tie by the later extract, which is the newer version.
- **Full is checked at Phase 3's close-out run,** not here (Shubh, 2026-12-05).
- **Not fixed here:** a candidate's `created_at` is 09:00 local on the day of its first
  application, which can be after the application itself (a Bengaluru submission just after
  midnight). It moves no `updated_at` backwards, so the live tail doesn't need it.

## References
- SPEC §6.6, §7.4; ADR-0008 (the ATS engine), ADR-0016 (calibration), ADR-0022 (ATS silver's
  merge).
