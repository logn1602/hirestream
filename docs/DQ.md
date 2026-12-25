# DQ: HireStream

Data-quality framework and check catalog (SPEC §12, ADR-0030, ADR-0031, ADR-0033). COE-001 adds
S-JB-03 (T5.5).

## Framework
Decided in ADR-0030; how to run a gate and what each alert means is in RUNBOOK, "DQ alerts".

- **Checks** are declared in `config/dq/checks.yaml`, each with an id, a layer (its gate:
  silver, gold, warehouse), a table, a type with its params, a severity and whether it blocks.
  `hirestream.config.load_dq_checks` validates them when they load.
- **Types,** each measuring one number:
  - counting: `not_null`, `unique`, `accepted_values`, `referential`, `expression` (a SQL
    condition selecting violating rows), `cross_source` (a SQL query returning them); as a share
    with `measure: rate`;
  - `null_rate_max`, `row_count_min`, `freshness` (hours from the newest value to the logical
    date's end), `volume_anomaly` (robust z against the same weekday in the trailing 28 days,
    MAD floored at 10% of the median);
  - `reconciliation`: a query's rows of `left` and `right`, judged by the widest gap
    (`difference`, `relative` or `share`). With `min_left_to_fail`, a gap past `fail` fails only
    on a row whose `left` reaches that floor, and warns otherwise (ADR-0045).
- **Thresholds:** `fail` and `warn` are the largest observed value that still passes (the
  smallest for `row_count_min`). A counting check without them fails on its first violation.
- **Severity vs blocking:** severity `warn` turns a failure into a warning. A blocking check's
  failure stops what comes after its gate; a non-blocking one only alerts.
- **SQL** reads tables as views (`silver_jobboard_events`) and may use `:sim_start`, `:sim_end`,
  `:as_of`, `:logical_date` and `:run_id`. The logical date is the day before `as_of`'s UTC
  date.
- **Tables made from records** (ADR-0031), built when a check reads them:
  - `state.silver_runs`: each silver run's recorded counts, beside its rows found by `_run_id`
    and, for ATS, the rows its extracts landed;
  - `state.hris_headers`: each file's missing and unknown columns;
  - `state.ats_extracts`: each extract's rows and watermarks.
- **The checks of a run** (S-SCH-02, S-JB-02, S-JB-07, S-HR-05, X-01) judge the silver runs
  whose run id is the gate's, so a pipeline run gives every step one id.
- **Tables a run is handed** (ADR-0033): `warehouse.counts`, which `dq run --layer warehouse`
  counts in Postgres, since Spark code can't reach it. On AWS the laptop counts Redshift and the
  EMR job's spec carries the counts (ADR-0066).
- **Results** go to `ops/dq_results/<run_id>/<layer>/<attempt>/` (SPEC §12.1's columns), then
  the record `state/dq_runs/<run_id>/<layer>/<attempt>.json` marks them complete. A retried gate
  writes a new attempt; nothing is overwritten. Each load copies the attempts the warehouse
  lacks into `ops.dq_results`, and the warehouse gate copies its own after its alerts
  (ADR-0033, ADR-0037), so Pipeline Health (M11) reads every gate's latest result.

## Circuit breaker
`hirestream dq run` exits 1 when a blocking check fails, so the DAG's next task doesn't run: a
failed silver gate means gold isn't built, and a failed gold gate means the warehouse isn't
loaded. Consumers keep the last good data. A gate whose tables aren't all live also exits 1,
before checking anything. Gold's build keeps its own checks, which stop a broken version from
being published at all (ADR-0025 to 0029).

## Alerts
Every warning and failure becomes an alert with the check id, table, observed value against the
threshold, the check's description, the run id and its RUNBOOK anchor:

```
DQ FAIL (blocking) S-JB-01 silver.jobboard_events: observed 3 vs threshold 0; event_id is unique
after dedupe · run 20261202T000000Z-dq-1a2b · docs/RUNBOOK.md#s-jb-01
```

- **Console:** always, on stderr.
- **Slack:** when `HIRESTREAM_SLACK_WEBHOOK` is set, one message per gate. The URL is a secret
  and is never printed; a failed send never changes the gate's result.
- **SNS:** in the cloud, with the monitoring stack that creates the topic (Phase 4).

## Catalog
The checks in `config/dq/checks.yaml`: all of SPEC §12.2. S-JB-03 is reserved until COE-001.

| ID | Layer | Table | Check | Severity | Blocking | RUNBOOK |
|---|---|---|---|---|---|---|
| S-SCH-01 | silver | `silver.scheduling_events` | event_id is unique after dedupe | error | yes | [S-SCH-01](RUNBOOK.md#s-sch-01) |
| S-SCH-02 | silver | `silver.scheduling_events` | the run quarantined at most 1% of the lines it read, or fewer than 3 (a warning above 0.3%) | error | yes | [S-SCH-02](RUNBOOK.md#s-sch-02) |
| S-SCH-03 | silver | `silver.scheduling_events` | every enum holds a value its contracts allow | error | yes | [S-SCH-03](RUNBOOK.md#s-sch-03) |
| S-SCH-04 | silver | `silver.scheduling_events` | event_ts lies within [sim_start - 1 d, newest arrival + 1 d] | error | yes | [S-SCH-04](RUNBOOK.md#s-sch-04) |
| S-SCH-05 | silver | `silver.scheduling_events` | the newest arrival is within 26 h of the logical date's end | warn | no | [S-SCH-05](RUNBOOK.md#s-sch-05) |
| S-SCH-06 | silver | `silver.scheduling_events` | at most half of any 6-hour window of sends arrived on the logical date over 24 h late, counted from 5 such lines | warn | no | [S-SCH-06](RUNBOOK.md#s-sch-06) |
| S-JB-01 | silver | `silver.jobboard_events` | event_id is unique after dedupe | error | yes | [S-JB-01](RUNBOOK.md#s-jb-01) |
| S-JB-02 | silver | `silver.jobboard_events` | the run quarantined at most 1% of the lines it read (a warning above 0.3%) | error | yes | [S-JB-02](RUNBOOK.md#s-jb-02) |
| S-JB-04 | silver | `silver.jobboard_events` | event_ts_utc lies within [sim_start - 1 d, newest arrival + 1 d] | error | yes | [S-JB-04](RUNBOOK.md#s-jb-04) |
| S-JB-05 | silver | `silver.jobboard_events` | the newest arrival is within 26 h of the logical date's end | warn | no | [S-JB-05](RUNBOOK.md#s-jb-05) |
| S-JB-06 | silver | `silver.jobboard_events` | the logical date's event count is in line with the same weekday's last 4 weeks | error | no | [S-JB-06](RUNBOOK.md#s-jb-06) |
| S-JB-07 | silver | `silver.jobboard_events` | at most 5% of the run's lines were copies of an event (a warning above 3%) | error | no | [S-JB-07](RUNBOOK.md#s-jb-07) |
| S-ATS-01 | silver | `silver.ats_requisitions` | one row per req_id | error | yes | [S-ATS-01](RUNBOOK.md#s-ats-01) |
| S-ATS-01 | silver | `silver.ats_candidates` | one row per candidate_id | error | yes | [S-ATS-01](RUNBOOK.md#s-ats-01) |
| S-ATS-01 | silver | `silver.ats_applications` | one row per application_id | error | yes | [S-ATS-01](RUNBOOK.md#s-ats-01) |
| S-ATS-01 | silver | `silver.ats_offers` | one row per offer_id | error | yes | [S-ATS-01](RUNBOOK.md#s-ats-01) |
| S-ATS-01 | silver | `silver.ats_stage_changes` | one row per change_id | error | yes | [S-ATS-01](RUNBOOK.md#s-ats-01) |
| S-ATS-02 | silver | `silver.ats_applications` | every application's candidate and requisition exist | error | yes | [S-ATS-02](RUNBOOK.md#s-ats-02) |
| S-ATS-02 | silver | `silver.ats_offers` | every offer's application exists | error | yes | [S-ATS-02](RUNBOOK.md#s-ats-02) |
| S-ATS-02 | silver | `silver.ats_stage_changes` | every stage change's application exists | error | yes | [S-ATS-02](RUNBOOK.md#s-ats-02) |
| S-ATS-03 | silver | `silver.ats_stage_changes` | every stage change is one the ATS state machine allows | error | yes | [S-ATS-03](RUNBOOK.md#s-ats-03) |
| S-ATS-04 | silver | `state.ats_extracts` | no incremental extract moves a table's watermark back | error | yes | [S-ATS-04](RUNBOOK.md#s-ats-04) |
| S-HR-03 | silver | `silver.hris_snapshots` | employee_id is unique per snapshot after identical rows collapse | error | yes | [S-HR-03](RUNBOOK.md#s-hr-03) |
| S-HR-03 | silver | `quarantine.hris` | no snapshot holds differing copies of an employee | error | yes | [S-HR-03](RUNBOOK.md#s-hr-03) |
| S-HR-01 | silver | `silver.hris_snapshots` | the logical date has an HRIS snapshot | warn | no | [S-HR-01](RUNBOOK.md#s-hr-01) |
| S-HR-02 | silver | `silver.hris_snapshots` | the logical date's snapshot has within 10% of the previous one's rows (a warning above 5%) | error | yes | [S-HR-02](RUNBOOK.md#s-hr-02) |
| S-HR-04 | silver | `silver.hris_snapshots` | at most 0.5% of the previous snapshot's active employees are missing from it | error | yes | [S-HR-04](RUNBOOK.md#s-hr-04) |
| S-HR-05 | silver | `state.hris_headers` | every file the run read has the expected columns after the alias map, and no others | warn | no | [S-HR-05](RUNBOOK.md#s-hr-05) |
| X-01 | silver | `state.silver_runs` | every line the run read is written, quarantined or a dropped copy, as its record says | error | yes | [X-01](RUNBOOK.md#x-01) |
| X-02 | silver | `silver.ats_applications` | an external hire who started two weeks or more before the logical date is in the HRIS | warn | no | [X-02](RUNBOOK.md#x-02) |
| G-EMP-01 | gold | `gold.dim_employee` | exactly one current version per employee | error | yes | [G-EMP-01](RUNBOOK.md#g-emp-01) |
| G-EMP-02 | gold | `gold.dim_employee` | an employee's versions neither overlap nor leave gaps, and each ends after it starts | error | yes | [G-EMP-02](RUNBOOK.md#g-emp-02) |
| G-APP-01 | gold | `gold.fct_application_pipeline` | one row per application_id | error | yes | [G-APP-01](RUNBOOK.md#g-app-01) |
| G-APP-02 | gold | `gold.fct_application_pipeline` | milestones never go back in time (applied <= screen <= ... <= decision <= start) | error | yes | [G-APP-02](RUNBOOK.md#g-app-02) |
| G-APP-03 | gold | `gold.fct_application_pipeline` | the outcome and current stage agree with the milestones | error | yes | [G-APP-03](RUNBOOK.md#g-app-03) |
| X-03 | gold | `gold.fct_application_pipeline` | an internal hire who started two weeks or more before the logical date has its internal_transfer movement | warn | no | [X-03](RUNBOOK.md#x-03) |
| G-INT-01 | gold | `gold.fct_interview` | one row per (interview_id, interviewer) | error | yes | [G-INT-01](RUNBOOK.md#g-int-01) |
| G-INT-02 | gold | `gold.fct_interview` | feedback_latency_hours >= 0 | error | yes | [G-INT-02](RUNBOOK.md#g-int-02) |
| G-INT-03 | gold | `gold.fct_interview` | at most 0.1% of interviewer keys are unresolved (-1) | error | no | [G-INT-03](RUNBOOK.md#g-int-03) |
| G-JB-01 | gold | `gold.fct_jobboard_event` | at most 0.1% of the events that name a requisition leave it unresolved (-1) | error | no | [G-JB-01](RUNBOOK.md#g-jb-01) |
| G-JB-02 | gold | `gold.fct_jobboard_event` | at most 15% of events come from suspected bots | warn | no | [G-JB-02](RUNBOOK.md#g-jb-02) |
| X-04 | warehouse | `warehouse.counts` | every gold table has as many rows in the warehouse as in its Parquet | error | yes | [X-04](RUNBOOK.md#x-04) |

## Quarantine reason codes
| Code | Meaning | Source |
|---|---|---|
| `MALFORMED_JSON` | not JSON, duplicate keys, or not an object | both |
| `MISSING_REQUIRED_FIELD` | an envelope field or the entity key (`payload.interview_id`, `context.session_id`) is missing, null or can't be cast | both |
| `INVALID_ENUM` | event type, source, or an enum field outside its contract | both |
| `UNKNOWN_SCHEMA_VERSION` | no contract for (`event_type`, `schema_version`) | both |
| `UNPARSEABLE_TIMESTAMP` | a time not in its contract format; for the job board, `event_ts` below the contracts' minimum (epoch seconds) or past year 9999 | both |
| `UNRESOLVABLE_TIMEZONE` | a naive start with no zone, or one the JVM doesn't know | scheduling |
| `OUT_OF_RANGE_TIMESTAMP` | `event_ts` more than 1 h after its object arrived | both |

The first failing code in this order wins (ADR-0019 §3, ADR-0020). Fields outside the quarantine
set that are missing or can't be cast arrive as null; DQ owns them (a renamed `req_id` is COE-001).

HRIS rows are checked in their own order (ADR-0023 §4). Their quarantine keeps `employee_id`, the
source file and line, and no raw line, since it would hold a name and an email (§5):

| Order | Code | Means |
|---|---|---|
| 1 | `MALFORMED_ROW` | the field count isn't the header's, or a quote sits outside a quoted field |
| 2 | `MISSING_REQUIRED_FIELD` | `snapshot_date`, `employee_id` or `employment_status` is empty or absent |
| 3 | `INVALID_ENUM` | `employment_status` isn't active, leave or terminated |
| 4 | `UNPARSEABLE_TIMESTAMP` | a date that is present isn't `yyyy-MM-dd` |
| 5 | `SNAPSHOT_DATE_MISMATCH` | the row's `snapshot_date` isn't its file's date |
| after | `CONFLICTING_DUPLICATE` | the employee's copies in one file differ (decided across rows, among those that pass the rest) |

Each run's `ground_truth.json` has `expected_quarantine`: the lines silver must quarantine, per
source and reason (ADR-0014 §5, ADR-0015).
