# METRICS: HireStream

**Source of truth** for metric definitions (SPEC §13). SQL lives in `sql/metrics/`. Weeks are ISO
weeks (Monday start, UTC).

For each metric: definition, numerator / denominator, grain, cuts, exclusions, SQL file, and
ground-truth check (if any).

## How the views are built
Each metric is a view in the `metrics` schema, one file per view in `sql/metrics/`, applied by
`hirestream metrics refresh` (ADR-0034). They are plain views over gold, so they always show
what the warehouse holds, and their SQL is portable to Redshift (a test bans Postgres-only
spellings), where `hirestream cloud metrics refresh` applies the same files (ADR-0066).

- **A metric reported as a percentile** (M01, M02, M04, M05) has a row per measured unit. A
  percentile can't be summed across cuts, so a dashboard computes p50 and p90 over whatever cut
  it shows.
- **A metric that is a ratio** (M03, M06, M07, M08) has its numerator and denominator counted at
  a fine grain, cut by cut. Any cut sums, and the ratio is taken last.
- **Weeks** are ISO weeks (Monday start, UTC) and **months** calendar months, both from
  `gold.dim_date`. A metric's date is named in its row (`decision_week`, `cohort_week`, ...).
- **As of:** the data's newest event, `max(last_event_ts)` of `fct_application_pipeline`,
  decides what has happened yet (M03's maturity, M08's starts).
- **"At dev" figures** are seed 1602's dev run when each view was written (T2.13). ADR-0040 has
  since changed the generator's ATS, so the same seed now gives slightly different values.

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
- **Definition:** internal transfers in a month / the month's average active headcount x 12,
  annualized; the promotion rate the same way.
- **Counts:** per month, org and level, the `internal_transfer` and `promotion` movements out of
  that org and level, and its average active headcount: the active employee-days of
  `dim_employee` in the month / the month's days. Both sum across cuts, so a rate is
  sum(transfers) / sum(average_headcount) x 12.
- **Months:** from the first HRIS snapshot (`min(_first_seen_date)`) to the last month complete as
  of the data's newest event. A version that started before the first snapshot (its hire date)
  doesn't count days before it.
- **View:** `metrics.m09_internal_mobility`. At dev: 91 transfers and 201 promotions in 12
  months, each month equal to the ground truth less the one promotion HRIS still held back.
  Exact is not the rule, though: a snapshot can merge a change into another one, so the
  ground-truth check bounds each month by the changes the truth lists (ADR-0041).

## M10 Job board funnel
- **Definition:** views, apply starts and apply submits with suspected bots left out; the top
  requisitions by views; the bot share of events.
- **Counts:** per ISO week, internal or not, and device (v2 events name one): events, bot events,
  and the funnel's three steps. The bot share is bot_events / events.
- **Top requisitions:** per week and requisition, views, apply starts, apply submits and the bot
  views left out, from the daily view (`agg_jobboard_req_daily`). A period's top 50 have the
  largest sum(views).
- **Views:** `metrics.m10_jobboard_funnel` and `metrics.m10_requisition_views`. At dev: 1,766,800
  events, 11.9% from bots, and 478,655 views to 48,633 starts to 32,280 submits.

## M11 Pipeline health
- **Checks:** every DQ result of each run's latest attempt per gate (`ops.dq_results`), with its
  source and, for freshness (S-SCH-05, S-JB-05), quarantine rate (S-SCH-02, S-JB-02) and
  duplicate rate (S-JB-07), what its observed value measures.
- **Loads:** every warehouse load attempt per table (`ops.load_audit`), with its duration.
- **Runs:** every pipeline run's summary (`ops.pipeline_runs`, ADR-0048): its status, the step
  that stopped it, how many steps succeeded, its gates' warnings and failures (the latest attempt
  per gate), and its seconds.
- **Quarantine rate by reason:** per run, silver table and reason code, the lines quarantined
  over the lines the silver run read, from each silver run's record of the run
  (`ops.pipeline_run_silver`, `ops.pipeline_run_quarantine`). A table with nothing quarantined
  has no row. A bulk run reads every line of bronze, so its rate is the whole history's.
- **Views:** `metrics.m11_dq_results`, `metrics.m11_load_durations`,
  `metrics.m11_pipeline_runs` and `metrics.m11_quarantine_by_reason`.

## WBR layout
The **HireStream WBR** dashboard in Metabase (SPEC §13.1, §14; ADR-0036), built by
`make dashboards` from `src/hirestream/dashboards/questions.py`. Screenshot:
`docs/img/metabase_wbr.png`.

- **Periods end at the data's as-of,** the views' own (the newest `last_event_ts`), never the
  wall clock. The last complete ISO week is the last whose Sunday is on or before that day,
  and the last complete month the last whose final day is.
- **Each metric's row:**
  - a KPI tile: the last complete period, its change on the one before, and its change on the
    same period a year before. The changes are relative, as Metabase's trend card computes
    them. The year-ago value shows "N/A" until the data reaches back a year (dev holds one
    year, full 18 months);
  - the trailing 6 ISO weeks beside the trailing 12 months, ending at the tile's period.
- **What each tile shows:**

  | Metric | Tile | Charts |
  |---|---|---|
  | M01 | p50 days to hire (lower is better) | p50 and p90 |
  | M03 | applied → hired of the newest mature cohort week | each step, reached S / reached S-1 |
  | M05 | share of expected feedback within 48 h | within 48 h and within 24 h |
  | M07 | acceptance | acceptance |
  | M08 | internal fill rate, month on month | 12 months only: monthly by definition |
  | M09 | annualized transfer rate, month on month | transfers and promotions, 12 months only |

- **M03** is judged on mature cohorts only (60+ days old), so its periods end at the newest
  mature week, and its months group cohort weeks by their Thursday (the ISO rule).
- **Extra cuts:** M05's median feedback hours, overloaded interviewer-weeks against the rest
  (HT1), and M07's acceptance by days-to-offer bucket (HT4), each over the trailing 12 months.
- **M10:** the funnel (job views, apply starts, submits, bots excluded) by week and by month,
  the bot share with views-to-submits by internal or not, and the top 15 requisitions by views
  over the trailing 6 weeks.
- **Pipeline Health** (`docs/img/metabase_pipeline_health.png`) shows M11: each check's latest
  result per gate, the newest failures and warnings, the 14 newest pipeline runs, freshness and
  the quarantine and duplicate rates as their checks last measured them, the quarantine rate by
  reason for each of the 14 newest days (its latest run), and the warehouse loads. The
  screenshot predates the run cards (T3.2d).
- **On Redshift** the same views answer in Query Editor v2 (T4.6d): the four runs of the cloud demo
  (`docs/img/aws/redshift_pipeline_runs.jpeg`), their gates (`redshift_dq_gates.jpeg`) and M01's
  time to hire by channel (`redshift_time_to_hire.jpeg`).

## Ground-truth verification
`uv run --env-file .env hirestream metrics check-ground-truth [--run-id <generator run>]` checks
the warehouse against the run's ground truth (ADR-0035). It exits 1 if any check fails.
`hirestream cloud metrics check-ground-truth` runs the same checks on Redshift (ADR-0066).

| Check | Compared | Rule |
|---|---|---|
| `ats.hires` | hired applications by start month x channel x internal | exact |
| `ats.offers_accepted` | accepted offers (a no-start's included) by decision month x channel x internal | exact |
| `ats.offers_declined` | declined offers by decision month x channel x internal | exact |
| `streams.jobboard` | the job board fact's events against the truth's `expected_silver_events` | exact |
| `streams.scheduling` | distinct interviews against scheduled events | short by at most the unusable lines |
| `ht1` | M05's median latency, overloaded / normal | in band |
| `ht2` | first-gate decisions and advances per channel; referral / career_site pass rate | counts exact, ratio in band |
| `ht3` | internal applications by their employee's days in role that day, over active employee-days, long / short in role (`dim_employee.role_start_date`, ADR-0038) | in band |
| `ht4` | M07's acceptance across the days-to-offer buckets | falls |
| `workforce` | M09's transfers and promotions by month | less the changes HRIS held back: at least the truth's unlisted ones, at most those plus the listed ones dated that month; names each listed change gold missed (ADR-0041) |

A hidden-truth check whose effect the generator itself didn't realize, as on a preset too small to
show it, is a warning, not a failure: at tiny, acceptance doesn't fall across its 55 offers, and
HT3's own ratio misses its band on 8 short-tenure applications.
Each run's `_runs/<run_id>/ground_truth.json` holds the expected values. The HT1 to HT3 bands are
`calibration_targets.hidden_truth_bands` in `config/generator/base.yaml`. The generator's
calibration (ADR-0015) measures M01, M02, M05, M07 and M08 with the same definitions, so a change
to one of them here must change ADR-0015's too.
