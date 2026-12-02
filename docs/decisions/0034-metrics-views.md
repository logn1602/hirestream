# ADR-0034: The metrics views: one per metric, rows for percentiles, counts for ratios

- **Status:** Accepted
- **Date:** 2026-12-02
- **Task:** T2.13 (T2.13a)

## Context
- **SPEC §13:** M01 to M11, each with a definition and its cuts. Metric definitions live in
  `docs/METRICS.md`, SQL in `sql/metrics/`, weeks are ISO weeks (Monday, UTC). §13.1's WBR shows
  M01, M03, M05, M07, M08 and M09 by trailing weeks and months.
- **SPEC §11:** `metrics` views implement M01 to M11 in portable SQL, tested on Postgres.
- **SPEC §15:** the DAG's `refresh_metrics` follows the load and the warehouse gate.
- **ADR-0015:** the generator's calibration measures M01, M02, M05, M07 and M08 with the
  definitions the warehouse will use, so a mismatch at dev means one of them is wrong.

## Decision
1. **One plain view per metric,** one file per view in `sql/metrics/`, named after the view.
   - `hirestream metrics refresh` applies the warehouse DDL, then every file in name order, in one
     transaction, so readers see the old views or the new.
   - Plain views always show what gold holds, so after a load there is nothing to recompute.
     Materializing one is a tuning experiment (SPEC §18), not a default.
2. **The shape follows the arithmetic:**
   - A metric reported as a percentile (M01, M02, M04, M05) has a row per unit, since a p90
     can't be summed across cuts. A dashboard computes it over the cut it shows.
   - A metric that is a ratio (M03, M06, M07, M08) counts its numerator and denominator per
     period and cut. Any cut sums, and the ratio is taken last.
3. **Portable SQL,** since Redshift runs the same files: CASE sums, not `FILTER`; `CAST`, not
   `::`; no `DISTINCT ON` or `bool_or`. A test bans those spellings, and another holds each
   file to one view named after it and documented in METRICS.md.
4. **The definitions match the calibration's, and were checked at dev:**
   - M01: hired applications' `days_applied_to_accept`, dated by the decision: median 38.49
     (the calibration's 38.5).
   - M02: filled, non-evergreen requisitions, close date less open date: median 53 (53).
   - M05: completed interview × interviewer is the expected feedback, missing counts against
     it. 75.4% within 48 h (75.5% before the injected loss), and HT1 1.93.
   - M07: a no-start's offer was accepted; 0.8075 (0.807).
   - M08: internal starts / all starts; 91 / 585, exactly the ground truth's starts.
5. **Two corrections the dev numbers forced:**
   - **M07's days-to-offer buckets** are whole days from the applied date to the offer date, as
     the generator counts them for HT4. The timestamps' fractional days moved offers across the
     boundaries, and acceptance then rose from one bucket to the next. With whole days it falls
     across all four (0.835, 0.801, 0.783, 0.710), as the ground truth's does.
   - **M08 counts only starts that have happened** by the data's newest event. A hire who
     accepted in December and starts in February isn't a start yet: counting such hires gave
     0.149 against the calibration's 0.156.
6. **As of** is the data's newest event, `max(last_event_ts)` of the pipeline fact. M03's
   right-censoring uses it: a cohort is mature once its last day is 60 days old.

## Alternatives considered
- **Pre-aggregated percentiles per week and cut:** every combination of cuts would need its own
  rows, and a percentile can't be built from them.
- **Materialized views refreshed after each load:** faster dashboards at full scale, but they
  can be stale against gold, and Redshift's refresh differs. They remain a tuning option.
- **Metrics computed in Spark, with gold tables per metric:** that puts the definitions in two
  languages, and SPEC asks for SQL views the dashboards query.

## Consequences
- T2.13b adds M09 (needs a "data through" date for the HRIS's average headcount), M10, M11, and
  `hirestream metrics check-ground-truth`.
- T2.14's dashboards query these views, taking percentiles and ratios over the cuts they show.
- The DAG's `refresh_metrics` (T3.2) runs `hirestream metrics refresh`.
