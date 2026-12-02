# METRICS: HireStream

**Source of truth** for metric definitions (SPEC §13). SQL lives in `sql/metrics/`. Weeks are ISO
weeks (Monday start, UTC). M01 to M08 since T2.13a; M09 to M11 and the ground-truth checks come in
T2.13b.

For each metric: definition, numerator / denominator, grain, cuts, exclusions, SQL file, and
ground-truth check (if any).

## How the views are built
Each metric is a view in the `metrics` schema, one file per view in `sql/metrics/`, applied by
`hirestream metrics refresh` (ADR-0034). They are plain views over gold, so they always show
what the warehouse holds, and their SQL is portable to Redshift (a test bans Postgres-only
spellings).

- **A metric reported as a percentile** (M01, M02, M04, M05) has a row per measured unit. A
  percentile can't be summed across cuts, so a dashboard computes p50 and p90 over whatever cut
  it shows.
- **A metric that is a ratio** (M03, M06, M07, M08) has its numerator and denominator counted at
  a fine grain, cut by cut. Any cut sums, and the ratio is taken last.
- **Weeks** are ISO weeks (Monday start, UTC) and **months** calendar months, both from
  `gold.dim_date`. A metric's date is named in its row (`decision_week`, `cohort_week`, ...).
- **As of:** the data's newest event, `max(last_event_ts)` of `fct_application_pipeline`,
  decides what has happened yet (M03's maturity, M08's starts).

## M01 Time to hire
- **Definition:** p50 and p90 of the days from applying to accepting the offer, for applications
  whose outcome is hired, by the week of the offer decision.
- **Unit:** a hired application; `days_to_hire` is `fct_application_pipeline.days_applied_to_accept`
  (ADR-0015's offer decision less application, in days).
- **Cuts:** org, role family, level (the requisition's), channel, internal.
- **View:** `metrics.m01_time_to_hire`. At dev: 631 hires, median 38.49 days (calibration 38.5).

## M02 Time to fill
- **Definition:** p50 and p90 of the days from a requisition opening to its final accepted offer,
  for filled requisitions that aren't evergreen, by the week it filled.
- **Unit:** a filled requisition; `days_to_fill` is `closed_date - opened_date` (ADR-0015).
- **Cuts:** org, role family.
- **View:** `metrics.m02_time_to_fill`. At dev: 275 requisitions, median 53 days (calibration 53).

## M03 Stage conversion
- **Definition:** for a cohort of applications (the ISO week they were applied), conversion from
  each stage to the next: reached S+1 / reached S, over applied, recruiter screen, phone screen,
  onsite, offer and hired.
- **Counts:** per cohort week, channel, internal and org, the applications that reached each
  stage (a milestone set; `hired` is the outcome).
- **Right-censoring:** a cohort is judged only once it is mature, when its last day is 60 days
  old as of the data (`is_mature`).
- **View:** `metrics.m03_stage_conversion`.

## M04 Interviewer load
- **Definition:** interviews per interviewer per ISO week (p50, p90 and max), and the share of
  interviewer-weeks over the soft cap.
- **Unit:** an interviewer and week with interviews: `interviews` is fct_interview's weekly load,
  cancellations left out, and `is_overloaded` is that load over the soft cap (ADR-0028). The
  org is the interviewer's that week.
- **Cuts:** org.
- **View:** `metrics.m04_interviewer_load`. At dev: 8,381 interviewer-weeks, at most 9, 5.2%
  over the cap.

## M05 Feedback SLA
- **Definition:** the share of expected feedback submitted within 24 h and within 48 h of the
  interview's end, and the median latency of the feedback that came.
- **Unit:** a completed interview and interviewer, the feedback expected (ADR-0015). Missing
  feedback counts against both shares; the median is over submitted feedback.
- **Cuts:** org; overloaded or not (HT1: the median's ratio, overloaded / normal).
- **View:** `metrics.m05_feedback_sla`. At dev: 75.4% within 48 h (calibration 75.5%, before the
  injected loss) and HT1 1.93.

## M06 Interview disruption
- **Definition:** of the interviews in a week, the rescheduled, cancelled, candidate no-show and
  interviewer no-show rates.
- **Counts:** per ISO week (of the final schedule) and interview type, interviews (each once, not
  per interviewer) and each disruption.
- **View:** `metrics.m06_interview_disruption`. At dev: 18,466 interviews, 2,950 rescheduled,
  2,474 cancelled.

## M07 Offer acceptance
- **Definition:** accepted / (accepted + declined), by the week of the decision. A no-start's
  offer was accepted; rescinded and pending offers aren't decisions (ADR-0015).
- **Counts:** per decision week, internal, and days-to-offer bucket: `<=30`, `31-45`, `46-60`,
  `>60`. That's whole days from the applied date to the offer date, as the generator counts
  them for HT4.
- **View:** `metrics.m07_offer_acceptance`. At dev: 0.8075 (calibration 0.807), and acceptance
  falls across the buckets, 0.835, 0.801, 0.783, 0.710 (HT4).

## M08 Internal fill rate
- **Definition:** of the hires who started in a month, the share who were internal.
- **Counts:** per start month and org, hires and internal hires. A start after the data's newest
  event hasn't happened, so it isn't counted.
- **View:** `metrics.m08_internal_fill_rate`. At dev: 91 internal of 585 starts, 0.156, exactly
  the ground truth's starts (calibration 0.156).

## M09 Internal mobility rate
T2.13b.

## M10 Job board funnel
T2.13b.

## M11 Pipeline health
T2.13b.

## WBR layout
<!-- 6-12 charts, KPI tiles, week-over-week and year-over-year (SPEC §13.1). -->

## Ground-truth verification
<!-- Exact vs banded checks, HT1–HT4 bands (SPEC §13.2). -->
Each run's `_runs/<run_id>/ground_truth.json` holds the expected values. The HT1–HT3 bands are
`calibration_targets.hidden_truth_bands` in `config/generator/base.yaml`. The generator's
calibration (ADR-0015) measures M01, M02, M05, M07 and M08 with the same definitions, so a change
to one of them here must change ADR-0015's too.
