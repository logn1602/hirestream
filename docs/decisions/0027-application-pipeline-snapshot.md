# ADR-0027: The application pipeline: milestones, merge and touched applications

- **Status:** Accepted
- **Date:** 2026-12-01
- **Task:** T2.8

## Context
- **What SPEC fixes:**
  - §10.4: `fct_application_pipeline` is an accumulating snapshot with one row per application:
    - milestone date keys, each the first entry into its stage;
    - the outcome, its stage and its reason;
    - lags in days;
    - interview and pending-feedback counts, and a `row_hash`.
  - §10.4: it is built by recomputing the applications touched in the window from their full
    history, then merging on `application_id` where `row_hash` changed.
  - §6.6: a no-start flips an accepted offer's application 1 to 10 days after its start date: a
    late correction the snapshot must absorb.
  - §13.2: hires, and offers accepted and declined, by month x channel x internal, must equal
    the ground truth exactly.
- **What ATS silver shows at dev** (seed 1602, 43,051 applications):
  - Advances move the stage. Terminal changes keep the stage and change the status.
  - The status becomes `hired` when the offer is accepted, not on the start date.
  - Of 1,127 applications that entered the offer stage, 811 got an offer. All 316 others were
    rejected `position_filled` before an offer went out.
  - Every offer's `extended_at` equals its offer-stage entry, and every decided offer's
    `decided_at` equals its hired or declined stage change.
  - `applied_at` equals the submission change, and `status_reason` is the last change's reason
    for every application that has ended.
- **What scheduling silver shows at dev:**
  - Only `interview_scheduled` names the application and its interviewers (1,390 of 18,466 are
    panels of two). Every other event carries the `interview_id` alone.
  - Chaos lost the scheduled event of 41 interviews, whose other events still arrived.
- **Where gold lives:** gold tables are Parquet version folders published by a pointer
  (ADR-0024), with no table format that does `MERGE`. A merge therefore writes a new version.

## Decision
1. **Milestones** are date keys:
   - `recruiter_screen` through `offer`: the first stage change into that stage
     (`to_stage` = S, `from_stage` != S);
   - `applied`: `applied_at`;
   - `offer_decision`: the offer's `decided_at` once accepted or declined;
   - `start`: the accepted offer's `start_date` while the outcome is hired, even before that
     date comes. The truth counts a hire by its start month as soon as the offer is accepted, and
     so does M08. A no-start drops it, which is how the late correction lands.
2. **Outcome:**
   - `active` reads `in_progress`; the other statuses keep their names;
   - `outcome_stage` and `outcome_reason` are the stage and reason once the application has
     ended, and null before.
3. **Lags** are days between the milestones' timestamps, to 2 decimals.
   - `days_offer_to_decision` runs from the offer milestone, which equals `extended_at` whenever
     there is an offer.
   - `days_applied_to_accept`, time to hire, is set for every accepted offer, a no-start's
     included; M01 filters to hires.
4. **Interviews:**
   - `interview_count` counts completed interviews;
   - `feedback_pending_count` counts their interviewers, from the newest `interview_scheduled`,
     with no `feedback_submitted`;
   - an interview reaches its application only through its scheduled event. One whose scheduled
     event was lost (41 at dev, 35 of them completed) is counted nowhere.
5. **Keys:** `candidate_sk`, `requisition_sk` and `channel_key` are the dimensions' hashes when
   the natural key is in silver (or in the channel list), else -1. They resolve again whenever the
   application is recomputed, and a later candidate or requisition update recomputes its
   applications.
6. **`row_hash`** is xxhash64 of every other column as JSON, so a null can't move between
   columns unnoticed. **`_updated_run_id`** is the run that last changed the row.
7. **The merge** writes a new version:
   - every previous row of an application not recomputed, as it was;
   - the recomputed rows, each keeping its previous `_updated_run_id` when the previous version
     had the same `row_hash`, and taking this run's id otherwise.

   A full build merges the same way. A full build after an incremental one therefore gives the
   same rows, stamps included.
8. **Touched applications**, for an incremental run, from each silver run its last build hasn't
   seen:
   - from ATS (the touched file, ADR-0022 §4): applications, stage changes and offers updated on
     one of that table's dates, and the applications of candidates and requisitions updated on
     theirs;
   - from scheduling: the applications whose interviews have an event on a touched event date;
   - plus the last `--reprocess-days` days of each source.

   The record keeps the silver runs seen. A new ATS baseline (rows may have vanished), a first
   build or `--mode full` recomputes every application.
9. **The record's counts** (recomputed, updated, per outcome) are read from the written version.
   Spark prunes the plan of an empty build, and an observation on that plan then holds no row at
   all: the CLI test's empty lake found it. Before publishing, the check enforces G-APP-01, one
   row per application.

## Alternatives considered
- **The offer milestone from `extended_at`.** It drops the 316 who reached the offer stage but
  lost the position first. SPEC says first entry into the stage, and M03's conversion counts
  reaching it. Where an offer exists the two times are the same.
- **A start only once its date has passed.** The truth counts a hire by start month at
  acceptance, so hires with a start still ahead would go missing until then. The snapshot carries
  the planned start, and a no-start removes it.
- **`interview_count` as every scheduled interview.** It would count cancellations and no-shows
  as interviews held. Disruption is M06's, from fct_interview.
- **Recomputing every application every run.** That is correct and small at dev, but SPEC asks for
  the touched ones, and stage changes and interview events grow with every day of history.
- **A table format with `MERGE`** (Iceberg, Delta). ADR-0024 chose a pointer, and Iceberg
  remains §23's stretch. Copy-on-write into a version is the same merge, written out.
- **Observations for the counts.** They are free during the write, but they fail on an empty
  build, as above.

## Consequences
- **At dev** (seed 1602, on a scratch lake and a throwaway ATS database):
  - 43,051 rows, one per application.
  - It equals the ground truth exactly: applications by channel, 631 hires by start month,
    646 accepted and 154 declined offers by decision month (each by channel and internal),
    and 11 pending offers. Every key resolves.
  - Outcomes: 561 in progress, 39,183 rejected, 2,507 withdrawn, 631 hired, 154 declined,
    15 no-starts. Time to hire is 38.49 days at p50 and 54.03 at p90.
  - 15,484 completed interviews are counted, and 439 interviewers still owe feedback.
  - `run gold` built all seven tables in 14.0 s at an after-GC peak of 549 MB, with no full
    GC.
  - **The late correction:** one hire became a no-start in the source database, then came the
    next extract (6 application rows, overlap included) and silver.
    - The incremental run recomputed 158 applications and updated exactly 1: 630 hired,
      16 no-starts.
    - A `--mode full` run after it updated none, and both have the same fingerprint, run
      stamps included.
    - At this size the incremental run took no less time (9.45 s against 9.23 s), because
      reading silver and starting Spark dominate. What it saves is the stage changes and
      interviews of every untouched application, which grow with history.
- **For later tasks:**
  - T2.9 and T2.10's facts can reuse the touched-application plan and the merge.
  - T2.11 adds G-APP-02 (monotonic milestones) and G-APP-03 (outcome consistent with them).
  - T2.12's warehouse merge can take only the rows whose `_updated_run_id` is newer than its last
    load.
  - T2.13 reads M01, M03, M07 and M08 from this table.
- **Not run at full:** pace rule 5 leaves that to the Phase 2 smoke run.

## References
- SPEC §6.6, §6.7, §7.2, §7.4, §10.1, §10.4, §10.5, §13.1, §13.2.
- ADR-0008 (the ATS engine and hires), ADR-0022 §4 (ATS silver's touched file), ADR-0024
  (versioned tables), ADR-0025 (keys), ADR-0026 (the incremental pattern for dim_employee).
