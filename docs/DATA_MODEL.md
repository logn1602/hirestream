# DATA_MODEL: HireStream

Gold Kimball model: grains, keys, SCD rules (SPEC §10). Six dimensions and five facts, built in
Spark into the lake (T2.6 to T2.10, T2.16) and loaded as they are into the warehouse's `gold`
schema (T2.12). The `metrics` views read them there (METRICS.md).

## Conventions
ADR-0025 records these and why.

- **Surrogate keys** are BIGINT `xxhash64(<natural key>)` (`keys.surrogate`, Spark's seed 42):
  - the same natural key always gives the same key, so a rebuild keeps every key;
  - a fact computes a dimension's key from its own copy of the natural key, with no lookup.
- **Date keys** are INT `yyyymmdd` (`keys.date_key`).
- **The unknown member:** every dimension has one row keyed `-1`.
  - Its descriptive text is `unknown`.
  - Its natural key, ids, hashes, numbers, flags and dates are null.
  - Facts that can't resolve a key use `-1` (T2.8 on).
- **The key guard.** Before a dimension is published, `gold.check_keys` refuses it if:
  - a key is null;
  - two rows share a key;
  - a row with a natural key has `-1`;
  - it doesn't have exactly one unknown member.
- **Times and durations:**
  - timestamps are UTC, and dates are UTC dates;
  - durations are DOUBLE to 2 decimals, in days (`days_*`) or hours (`*_hours`).
- **Storage:** Parquet in `gold/<table>/_v_<run_id>/`, published by
  `state/current/gold/<table>.json` (ADR-0024).
  - Read a table from its live version, never from `gold/<table>/` itself.
  - In code, use `versions.read_live(lake, gold.pointer(table), lake.paths.gold(table), schema)`.
- **No names, emails or phone numbers.** A candidate carries only `email_hash`, salted in silver
  (ADR-0022).

## ERD
Keys only. Every fact's date keys join `dim_date`; the diagram draws one line per fact. An
interview's `application_id` and a movement's `application_id` are degenerate dimensions, the
application's natural key, for joining facts to each other.

```mermaid
erDiagram
  dim_date { int date_key PK }
  dim_source_channel { bigint channel_key PK }
  dim_requisition { bigint requisition_sk PK }
  dim_candidate { bigint candidate_sk PK }
  dim_employee {
    bigint employee_sk PK
    string employee_id "natural key; one row per version"
  }
  dim_interviewer {
    bigint employee_sk PK "a view of dim_employee"
  }
  fct_application_pipeline {
    string application_id PK
    bigint candidate_sk FK
    bigint requisition_sk FK
    bigint channel_key FK
    int applied_date_key FK "and six more milestones"
  }
  fct_interview {
    string interview_id PK
    string interviewer_employee_id PK
    bigint interviewer_employee_sk FK
    bigint requisition_sk FK
    bigint candidate_sk FK
    int scheduled_date_key FK
  }
  fct_jobboard_event {
    string event_id PK
    bigint employee_sk FK "null for external visitors"
    bigint requisition_sk FK "null without a requisition"
    int event_date_key FK "partition"
  }
  agg_jobboard_req_daily {
    bigint requisition_sk PK
    int event_date_key PK
  }
  fct_employee_movement {
    bigint to_employee_sk FK "one row per version it starts"
    bigint from_employee_sk FK "null for a new hire"
    int movement_date_key FK
  }
  dim_candidate ||--o{ fct_application_pipeline : candidate_sk
  dim_requisition ||--o{ fct_application_pipeline : requisition_sk
  dim_source_channel ||--o{ fct_application_pipeline : channel_key
  dim_date ||--o{ fct_application_pipeline : applied_date_key
  dim_interviewer ||--o{ fct_interview : interviewer_employee_sk
  dim_requisition ||--o{ fct_interview : requisition_sk
  dim_candidate ||--o{ fct_interview : candidate_sk
  dim_date ||--o{ fct_interview : scheduled_date_key
  dim_employee |o--o{ fct_jobboard_event : employee_sk
  dim_requisition |o--o{ fct_jobboard_event : requisition_sk
  dim_date ||--o{ fct_jobboard_event : event_date_key
  dim_requisition ||--o{ agg_jobboard_req_daily : requisition_sk
  dim_date ||--o{ agg_jobboard_req_daily : event_date_key
  dim_employee ||--o{ fct_employee_movement : to_employee_sk
  dim_date ||--o{ fct_employee_movement : movement_date_key
```

## Dimensions
| Table | Type | Grain / key | Built |
|---|---|---|---|
| `dim_date` | static | `date_key` | T2.6, in full every run |
| `dim_employee` | SCD2 | `employee_sk`, one row per version | T2.7, incremental (below) |
| `dim_interviewer` | role-playing view of `dim_employee` | `employee_sk` | a warehouse view (T2.17) |
| `dim_requisition` | SCD1 | `requisition_sk` | T2.6, in full every run |
| `dim_candidate` | SCD1 | `candidate_sk` | T2.6, in full every run |
| `dim_source_channel` | static | `channel_key` | T2.6, in full every run |

- `dim_date` and `dim_source_channel` come from definitions and the simulation window.
- `dim_requisition` and `dim_candidate` come from the live ATS silver version. SCD1 keeps no
  history, so a full rebuild equals an incremental one (ADR-0025).
- `dim_employee` comes from HRIS silver's daily snapshots (SCD2 algorithm, below).

### `dim_date`: one row per day, from `sim_start` - 30 days to `sim_end` + 365 days
The window comes from the generator run's manifest. At dev it covers 2024-12-02 .. 2026-12-31:
760 days, plus the unknown member.

| Column | Type | Notes |
|---|---|---|
| `date_key` | INT | `yyyymmdd`; `-1` for the unknown member |
| `date` | DATE | natural key |
| `iso_year`, `iso_week` | INT | ISO 8601: 2024-12-30 is in 2025-W01, 2026 has 53 weeks |
| `week_start_date` | DATE | the Monday of the ISO week |
| `month`, `quarter`, `year` | INT | calendar month, quarter and year |
| `month_start_date` | DATE | the first of the month |
| `day_of_week` | INT | ISO: 1 Monday to 7 Sunday |
| `is_weekend` | BOOLEAN | Saturday or Sunday |

The unknown member is null in every column but `date_key`.

### `dim_source_channel`: one row per ATS `source_channel`
| Column | Type | Notes |
|---|---|---|
| `channel_key` | BIGINT | `xxhash64(channel)` |
| `channel` | STRING | natural key: `career_site`, `referral`, `sourced`, `agency`, `internal` |
| `channel_group` | STRING | `inbound` (career_site), `referral`, `outbound` (sourced, agency), `internal`; `unknown` for the unknown member |

A test keeps the channels equal to the generator's.

### `dim_requisition` (SCD1): one row per requisition, its state as of the latest extract
| Column | Type | Notes |
|---|---|---|
| `requisition_sk` | BIGINT | `xxhash64(req_id)` |
| `req_id` | STRING | natural key |
| `title`, `role_family`, `job_level`, `org`, `team`, `location_city` | STRING | `unknown` in the unknown member |
| `headcount` | INT | |
| `is_evergreen`, `is_internal_only` | BOOLEAN | |
| `status` | STRING | `open`, `on_hold`, `filled`, `cancelled` |
| `opened_date`, `closed_date` | DATE | UTC dates of `opened_at` and `closed_at`; `closed_date` is null while open |
| `hiring_manager_employee_id`, `recruiter_employee_id` | STRING | HRIS employee ids; the recruiter is null when none is assigned |
| `days_open` | DOUBLE | days, 2 decimals: see below |

**`days_open` is days open as of the data's newest change, not as of the extract or today.**
- For a closed requisition, it runs from `opened_at` to `closed_at`.
- For an open one, it runs to the newest change in the data: the largest `updated_at` watermark
  the latest extract recorded, across its tables (ADR-0025).
- Watermarks come from the data, never the clock. So extracting the same data again, or
  rebuilding from the same silver on another day, gives the same value.
- In a live ATS the newest change is minutes old. In a lake replayed from a past simulation it is
  the simulation's last change: 2026-01-01T06:37:41Z at dev.
  - There, open requisitions read 0.49 to 516.5 days (median 55.07).
  - Closed ones read 14 to 180 (median 57).
- For an age as of today, use `current_date - opened_date`.

### `dim_candidate` (SCD1): one row per candidate, current state
| Column | Type | Notes |
|---|---|---|
| `candidate_sk` | BIGINT | `xxhash64(candidate_id)` |
| `candidate_id` | STRING | natural key |
| `is_internal` | BOOLEAN | |
| `employee_id` | STRING | an internal candidate's HRIS id |
| `location_city`, `location_country` | STRING | `unknown` in the unknown member |
| `email_hash` | STRING | salted hash from silver (ADR-0022); null in the unknown member |
| `first_applied_date` | DATE | UTC date of the earliest `applied_at`; null with no application |

The dimension has no names, email or phone: silver dropped them.

### `dim_employee` (SCD2): one row per version of an employee
Built from HRIS silver's daily snapshots by the algorithm below (ADR-0026, ADR-0038).

| Column | Type | Notes |
|---|---|---|
| `employee_sk` | BIGINT | `xxhash64(employee_id, effective_from)`: one per version, the same on every rebuild |
| `employee_id` | STRING | natural key, shared by an employee's versions |
| `org`, `team`, `role_family`, `job_level`, `manager_id`, `location_city`, `employment_status`, `termination_date` | STRING; `termination_date` DATE | **Type 2:** a change to any of them starts a version |
| `hire_date`, `email_hash`, `ats_candidate_id` | DATE; STRING | **Type 1:** the latest snapshot's values, on every version |
| `effective_from`, `effective_to` | DATE | the version's range; `effective_to` is exclusive, `9999-12-31` while current |
| `is_current` | BOOLEAN | the employee's newest version |
| `version_number` | INT | 1, 2, ... per employee |
| `record_hash` | BIGINT | xxhash64 of the Type 2 attributes as JSON, so a null can't move between columns unnoticed |
| `is_inferred` | BOOLEAN | the active version before a first sighting already terminated (below) |
| `_first_seen_date` | DATE | the snapshot that first showed the version; incremental builds keep what came before it |
| `role_start_date` | DATE | the day the current role began (ADR-0038, below) |

- **Point in time:** a fact finds the version in effect on its date with `effective_from <=
  date < effective_to`, in Spark at build time. The warehouse then joins on `employee_sk` alone
  (SPEC §10.3).
- **A role** is a team, a role family and a level. A version that changes any of the three starts
  a role on its `effective_from`. A new manager, city or status, or a reorg that moves the
  team's org, keeps the role start. HT3's tenure in role reads it (METRICS.md).
- **The unknown member** is null in every column but `employee_sk` (-1) and its text.

### `dim_interviewer`: `dim_employee` in the interviewer's role
A view in the warehouse (`sql/ddl/postgres/002_gold.sql`), the same columns as `dim_employee`.
`fct_interview.interviewer_employee_sk` joins it. The lake has no copy: the role is in how the fact
joins, not in the data.

## Facts
| Table | Type | Grain | Built |
|---|---|---|---|
| `fct_application_pipeline` | accumulating snapshot | one row per `application_id` | T2.8, merged (ADR-0027) |
| `fct_interview` | transaction | (`interview_id`, `interviewer_employee_id`) | T2.9, in full every run (ADR-0028) |
| `fct_jobboard_event` | transaction | one row per deduped event, partitioned by `event_date_key` | T2.10, by date (ADR-0029) |
| `agg_jobboard_req_daily` | aggregate | requisition × day | T2.10, in full from the fact |
| `fct_employee_movement` | transaction | one row per `dim_employee` version it starts | T2.7, in full from `dim_employee` (ADR-0026) |

Unresolved keys are -1, the unknown member. Two exceptions are null on purpose: an external
visitor's `employee_sk` and an event with no requisition's `requisition_sk`.

### `fct_application_pipeline`: one row per application, updated as it moves
- **Milestones** (date keys): `applied` (from `applied_at`), then `recruiter_screen`,
  `phone_screen`, `onsite` and `offer`, each the first stage change into that stage. Then
  `offer_decision` (the offer's `decided_at`) and `start` (the accepted offer's `start_date`,
  kept while the outcome is hired). A no-start drops `start`, which is how the late correction
  lands.
- **State:** `current_stage`; `outcome` (`in_progress`, `hired`, `rejected`, `withdrawn`,
  `offer_declined`, `no_start`); `outcome_stage` and `outcome_reason` once it has ended.
- **Lags** in days, 2 decimals, between the milestones' timestamps: `days_applied_to_screen`,
  `days_screen_to_phone`, `days_phone_to_onsite`, `days_onsite_to_offer`, `days_applied_to_offer`,
  `days_offer_to_decision`, `days_applied_to_accept` (time to hire; set for a no-start too, so
  M01 filters to hires).
- **From scheduling:** `interview_count` (completed interviews) and `feedback_pending_count`
  (their interviewers without feedback). An interview whose scheduled event was lost reaches no
  application.
- **`row_hash`** is xxhash64 of every other column as JSON. **`_updated_run_id`** is the run that
  last changed the row: a recomputed row whose hash didn't change keeps its old stamp.
- **`last_event_ts`:** the newest event in the row's history; its maximum is the metrics' "as of".

### `fct_interview`: one row per interview and interviewer
A panel (schema v2) gives a row per panelist, each with its own feedback.

- **Rows** come from the interview's newest `interview_scheduled`. An interview without one has
  no application or interviewers to name, so no row.
- **Status:** `final_status` follows the newest lifecycle event (`scheduled`, `completed`,
  `cancelled`, `no_show_candidate`, `no_show_interviewer`), so a reschedule after a no-show is
  scheduled again. `original_scheduled_start_utc`, `scheduled_start_utc` (the final one),
  `reschedule_count` and `start_tz_inferred` describe the start.
- **Feedback:** `feedback_latency_hours` runs from `completed_at_utc` (the actual end) to the
  submission. `feedback_within_24h` and `feedback_within_48h` are false while none exists, and
  `feedback_missing` turns true 7 days after the end, by the newest event in scheduling silver.
  All three are null for an interview that didn't complete. `recommendation` is the latest, and
  `recommendation_updated` says whether it changed.
- **Load:** `interviewer_weekly_load` counts the interviewer's rows in the UTC ISO week of the
  final start, cancelled ones left out. `is_overloaded` is load above the pipeline config's
  `interviewer_weekly_soft_cap` (4), held equal to the generator's by a test.
- **Keys:** `interviewer_employee_sk` is the interviewer's version on the final start's date.

### `fct_jobboard_event`: one row per deduped job board event
- **Columns:** the event as silver cleaned it (`event_id`, `event_ts_utc`, `event_type`,
  `session_id`, `visitor_id`, `application_id`, `page_type`, `referrer_type`, `device_type`,
  `results_count`, `position_in_results`), `is_internal`, the keys, and `event_date_key`.
- **Bots:** `is_suspected_bot` and `bot_rule` judge each visitor-day (a visitor's events on one
  UTC date), first match wins: `rapid_views` (more than 60 job views in any 10 minutes),
  `bot_user_agent` (a self-named crawler, a scraping framework or an HTTP library),
  `view_only_session` (more than 100 job views and nothing else; the detail page that comes with
  a view doesn't count as something else). A match flags every event of the visitor-day.
- **Keys:** `employee_sk` is the internal visitor's version on the event's date.

### `agg_jobboard_req_daily`: one row per requisition and day with events
`views`, `unique_visitors` (who viewed it that day), `internal_views`, `saves`, `apply_starts`
and `apply_submits` leave suspected bots out; `bot_views_excluded` counts the views that were
left out. Events without a requisition aren't in it.

### `fct_employee_movement`: one row per version transition, plus hires
- **Rows:** a row for each version that follows another, dated by the new version's
  `effective_from`. A first version that starts on or after the window's start is a `new_hire`.
  The workforce present when the data begins was hired before anyone watched, so it gets none.
- **Columns:** `from_` and `to_` org, team, job level, manager and location; the flags
  `org_changed`, `team_changed`, `level_changed`, `manager_changed`, `location_changed`;
  `via_internal_application` with the matching `application_id`; `from_employee_sk` (null for a
  new hire) and `to_employee_sk`.
- **`movement_type`,** first match wins:
  1. `termination`: the status becomes terminated;
  2. `leave_start` and `leave_end`: the status moves to or from leave;
  3. `reorg_move`: at least 5 people of one org and team change org that day;
  4. `internal_transfer`: the employee's own ATS internal hire starts within 7 days. Each hire and
     each transition match only their closest partner;
  5. `promotion` (the level number rises), `lateral_move` (org or team), `manager_change`,
     `location_change`;
  6. `other`, for anything else. The dev check fails if any transition lands there.

## SCD2 algorithm (`dim_employee`)
SPEC §10.3, with what SPEC left open decided in ADR-0026 and ADR-0038
(`src/hirestream/transforms/dim_employee.py`).

1. **Hash the Type 2 attributes** of every snapshot row: `record_hash`.
2. **A change is a row whose hash differs from the employee's previous row.** A missing day, or
   an employee absent from a file, changes nothing: absence never closes a version.
   Terminations come only from `employment_status`. An active employee who vanishes is S-HR-04's
   to report, not a new version.
3. **Starts are a fold** over each employee's change rows in snapshot order (`F.aggregate` over
   the sorted array), since each start depends on the one before:
   - a change starts on its `job_effective_date` when that is on or before the snapshot and
     later than the current version's start. That honours a change HRIS exported late, up to 14
     days, with its true date;
   - otherwise on the snapshot date. The run record counts these as `clamped_effective_dates`;
   - a first sighting starts on `hire_date` when that is on or before the snapshot, else on the
     snapshot date.
4. **Close each version** at the next one's start: `effective_to` is exclusive, `9999-12-31` for
   the current version.
5. **First seen already terminated** (`hire_date` < `termination_date` <= the snapshot): two
   versions. First an inferred active one (`is_inferred`) from the hire to the termination, with
   the first snapshot's attributes; then the terminated one HRIS reported. Without it the
   employee would look terminated since being hired, and headcount at the start would be short.
6. **Role starts ride the fold:** it carries the role (team, role family, level) and the day it
   began. A first sighting takes its `job_effective_date` when that is on or after the hire and
   on or before the snapshot, else its `effective_from`.
7. **Type 1 attributes** are copied from the employee's latest row onto every version.
8. **Keys:** `employee_sk = xxhash64(employee_id, effective_from)`. An employee's starts strictly
   increase, so each version has its own key, and a rebuild gives the same one.

**Incremental builds** equal full ones (tested on chains of runs, corrected files and the runner):
- each version keeps `_first_seen_date`. A build from `since` keeps the versions first seen
  before `since`, seeds each employee's fold with the newest of them, and folds the rows from
  `since` on;
- `since` is the earliest snapshot date a silver run unseen by the live version rebuilt, or the
  first of the trailing `--reprocess-days` (7), whichever is earlier;
- `--mode full`, a first build, a live version whose run left no record, or one from before
  `role_start_date` (ADR-0038) rebuilds from every row.

**Where gold differs from the generator's truth:** a change HRIS still held back at the window's
end never reaches gold (ADR-0005 §6). Ground truth version 3 lists those changes, and the checks
subtract them (ADR-0026 §9, ADR-0035). Changes that first show in the same file make one
transition with one type, and a change in an employee's first file makes none. Ground truth
version 5 lists each transfer or promotion that may not get a movement of its own, with why, and
`workforce` allows gold to be short by those and no more (ADR-0041).

## Reprocessing window
SPEC §10.5: gold rebuilds what silver touched, plus the trailing 7 days as a safety net, and facts
re-resolve their keys against the current dimensions each time.

| Table | What an incremental run rebuilds |
|---|---|
| the four T2.6 dimensions | everything, every run (they are small, and SCD1 has no history) |
| `dim_employee` | the fold from `since`: the earliest snapshot date HRIS silver rebuilt since the last build, or the trailing `--reprocess-days`, whichever is earlier |
| `fct_employee_movement` | everything, from the live `dim_employee` |
| `fct_application_pipeline` | the applications ATS or scheduling silver touched since the last build, plus the trailing `--reprocess-days` of each source, recomputed from their full history and merged into a new version |
| `fct_interview` | everything: a weekly load depends on every interview of its interviewer-week |
| `fct_jobboard_event` | the dates job board silver touched since the last build, plus the trailing `--reprocess-days`, rewritten inside the live version |
| `agg_jobboard_req_daily` | everything, from the live fact |

- **Touched** means the dates each silver run records in `state/touched_partitions/<run_id>/`. A
  gold build records the silver runs it has seen, so each run is counted once.
- **A full build** (`--mode full`, a first build, a new ATS baseline for the pipeline, or a new
  job board silver version for its fact) recomputes everything. Merging and rewriting give the
  same rows as a full build, so the two modes can be compared (T3.3 tests that equality at tiny).
- **Keys re-resolve** whenever a row is recomputed. A later candidate or requisition update
  recomputes the applications that name it.
