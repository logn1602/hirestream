# ADR-0028: The interview fact: grain, status, feedback and weekly load

- **Status:** Accepted
- **Date:** 2026-12-01
- **Task:** T2.9

## Context
- **What SPEC fixes (§10.4):** `fct_interview` has one row per (`interview_id`, interviewer), so
  a v2 panel explodes into a row per panelist, each with its own feedback. Its columns include:
  - the interviewer's key, point-in-time at the scheduled date;
  - the original and final start, and the reschedule count;
  - the final status: scheduled, completed, cancelled, or a no-show by either party;
  - feedback latency, its 24 h and 48 h flags, and whether it is missing (completed, with no
    feedback after 7 days);
  - the latest recommendation and whether it was updated;
  - the interviewer's weekly load (that ISO week's interviews, cancelled ones excluded), and
    `is_overloaded` when the load is above the soft cap.
- **What else SPEC fixes:**
  - §12.2: G-INT-01 to -03.
  - §13.2: stream-derived counts must match within the injected loss, and HT1, the overloaded to
    normal median latency ratio, must fall within [1.6, 2.4].
- **What the generator does** (`generator/scheduling.py`):
  - It counts an interviewer's load per UTC ISO week of the interview's start: +1 when
    scheduled, -1 when cancelled, moved on a reschedule.
  - It draws a feedback latency from the interview's actual end to the submission.
  - It labels HT1 by the final load of the final start's week against `weekly_soft_cap` (4),
    "the way the warehouse will compute `is_overloaded`".
- **What scheduling silver shows at dev** (57,301 events):
  - Only `interview_scheduled` names an interview's application and interviewers.
  - A reschedule can follow a no-show, and then a completion.
  - 189 interviews were still only scheduled at the end.
  - `interview_completed`'s `event_ts` equals its `actual_end_utc` every time.
  - Each interviewer submits feedback once per interview, at most.
  - 41 interviews lost their scheduled event to chaos.

## Decision
1. **Rows** come from each interview's newest `interview_scheduled`: one per distinct
   interviewer. An interview without one is no row, since it has no application or interviewers
   to name.
2. **Status:** `final_status` follows the newest of scheduled, rescheduled, completed, cancelled
   and no-show, by event time and then event id. A reschedule after a no-show is therefore
   scheduled again.
3. **Start:**
   - `scheduled_start_utc` is the newest reschedule's new start, else the original;
   - `reschedule_count` counts the reschedules;
   - `start_tz_inferred` is the flag of the event that set the final start.
4. **Feedback**, per (interview, interviewer):
   - the submission's time, and the newest update's recommendation, else the submission's;
   - latency in hours from `completed_at_utc` (the completion's `actual_end_utc`) to the
     submission, 2 decimals;
   - for a completed interview, the 24 h and 48 h flags are false while no feedback exists. It is
     missing once 7 days have passed by the newest event in scheduling silver, the data's "now",
     as `days_open` counts to the data's newest change (ADR-0025);
   - all three are null for an interview that didn't complete.
5. **Load:** `interviewer_weekly_load` counts the interviewer's rows in the UTC ISO week (Monday
   start) of the final start, cancelled ones excluded; `is_overloaded` is load above the soft cap.
   - The cap lives in the pipeline config (`interviewer_weekly_soft_cap: 4`), as the scheduling
     service's business rule. A test keeps it equal to the generator's `weekly_soft_cap`.
6. **Keys:**
   - `interviewer_employee_sk` is the `dim_employee` version in effect on the final start's date,
     resolved in Spark so the warehouse joins on the key alone;
   - `requisition_sk` hashes the scheduled event's `req_id`, and `candidate_sk` the
     application's candidate;
   - each is -1 when silver lacks the natural key.
7. **A full build every run.** The table is small, and SPEC §10.5 has facts re-resolve keys each
   time. A weekly load depends on every interview of its interviewer-week, so a partial recompute
   would have to widen to whole weeks anyway.
8. **Before publishing:**
   - G-INT-01 (one row per interview and interviewer) and G-INT-02 (no feedback before the end,
     a new `GoldCheckError`) are enforced;
   - the record counts final statuses and unresolved interviewer keys (G-INT-03, which warns
     above 0.1% in T2.11), and the median latency of overloaded and other feedback.

## Alternatives considered
- **The final status from the newest terminal event only.** A no-show followed by a reschedule
  would read as a no-show while the interview is still to come.
- **Latency from the scheduled start or the completion event's time.** The generator draws it
  from the actual end, and SPEC's SLA is about feedback after the interview.
- **Reading the soft cap from the generator's config.** The pipeline would then depend on the
  simulator. A test that the two are equal keeps them honest without coupling them.
- **The interviewer's current version for the key.** A promotion or transfer would rewrite
  history: the interview took place under the version in effect that day.
- **Incremental recompute** like the pipeline (ADR-0027). The fact is rebuilt in seconds, and a
  late cancellation changes the load and the overload flag of every interview in that
  interviewer's week, so the touched set would be whole weeks.

## Consequences
- **At tiny** (a test), against the ground truth:
  - interviews 1,564 (truth 1,568), completed 1,195 (1,202), feedback 1,213 (1,215), each within
    the 9 unusable events;
  - HT1 2.027 (truth 2.031);
  - no unresolved interviewer key.
- **At dev** (seed 1602):
  - 19,856 rows for 18,466 interviews (truth 18,507), 15,484 completed (15,530) and 16,250 with
    feedback (16,301), each within the 76 unusable events;
  - HT1 is 1.93 (truth 1.963, band 1.6 to 2.4);
  - no unresolved interviewer key;
  - all eight gold tables built in 15.3 s at an after-GC peak of 597 MB, with no full GC.
- **Why HT1 moves a little from the truth:** a lost scheduled event lowers its interviewer's
  load for that week, and can move their other interviews across the cap. That is the injected
  loss §13.2 allows, not a different rule.
- **For later tasks:**
  - T2.11 runs G-INT-03 as a warning.
  - T2.13's M04 to M06 read this table.
  - `dim_interviewer` (the role-playing view) joins `interviewer_employee_sk`.
- **Not run at full:** pace rule 5 leaves that to the Phase 2 smoke run.

## References
- SPEC §6.7, §7.2, §10.1, §10.4, §10.5, §12.2, §13.1, §13.2.
- ADR-0010 (the scheduling engine), ADR-0011 (panels, v2, the timezone bug), ADR-0019 and
  ADR-0020 (stream silver), ADR-0025 (keys, the data's "now"), ADR-0026 (dim_employee).
