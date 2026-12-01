# DATA_MODEL — HireStream

Gold Kimball model: grains, keys, SCD rules (SPEC §10). T2.6 built the four dimensions below;
T2.7 to T2.10 add `dim_employee` and the facts.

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
```mermaid
erDiagram
  %% Dimensions so far (T2.6). Facts and their keys arrive in T2.7 to T2.10.
  dim_date { int date_key PK }
  dim_source_channel { bigint channel_key PK }
  dim_requisition { bigint requisition_sk PK }
  dim_candidate { bigint candidate_sk PK }
```

## Dimensions
| Table | Type | Grain / key | Notes |
|---|---|---|---|
| `dim_date` | static | `date_key` | T2.6 |
| `dim_employee` | SCD2 | `employee_sk` | T2.7 |
| `dim_interviewer` | role-playing view | `employee_sk` | T2.9 |
| `dim_requisition` | SCD1 | `requisition_sk` | T2.6 |
| `dim_candidate` | SCD1 | `candidate_sk` | T2.6 |
| `dim_source_channel` | static | `channel_key` | T2.6 |

All four T2.6 dimensions are rebuilt in full on every gold run.
- `dim_date` and `dim_source_channel` come from definitions and the simulation window.
- `dim_requisition` and `dim_candidate` come from the live ATS silver version.
- SCD1 keeps no history, so a full rebuild equals an incremental one (ADR-0025).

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

## Facts
| Table | Type | Grain | Task |
|---|---|---|---|
| `fct_application_pipeline` | accumulating snapshot | one row per `application_id` | T2.8 |
| `fct_interview` | transaction | (`interview_id`, interviewer) | T2.9 |
| `fct_jobboard_event` | transaction | one row per deduped event | T2.10 |
| `agg_jobboard_req_daily` | aggregate | req × day | T2.10 |
| `fct_employee_movement` | transaction | one row per version transition | T2.7 |

## SCD2 algorithm (`dim_employee`)
<!-- Snapshot comparison, record_hash, effective ranges, late and missing snapshots (T2.7). -->

## Reprocessing window
<!-- Touched partitions ∪ trailing 7 days; key re-resolution (SPEC §10.5). -->
