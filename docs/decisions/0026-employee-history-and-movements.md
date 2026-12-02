# ADR-0026: Employee history (SCD2) and movements

- **Status:** Accepted
- **Date:** 2026-12-01
- **Task:** T2.7
- **Deviates from:**
  - SPEC §10.3 step 5, for an employee first seen already terminated: an inferred active version
    comes first (Shubh's call).
  - SPEC §10.2's `dim_employee` columns: adds `is_inferred` and `_first_seen_date`.
  - SPEC §10.4's movement types: adds `leave_start`, `leave_end` and the catch-all `other`
    (Shubh's call), and gives `new_hire` only to hires inside the window.

## Context
- **What SPEC fixes (§10.3):**
  - process the daily snapshots in date order, with a `record_hash` over the Type 2 attributes;
  - a change is a hash that differs from the current version;
  - a version starts on its `job_effective_date` when that is on or before the snapshot and later
    than the current version's start, otherwise on the snapshot date, with a DQ warning;
  - a first sighting starts on `hire_date` when that is on or before the snapshot;
  - absence never closes a version, and missing days leave no gaps;
  - full and incremental builds must give identical tables, which must be tested.
- **What the HRIS export does (ADR-0005 §6):**
  - It exports 10% of all changes 1 to 14 days late, with their true `job_effective_date`.
  - A change still held back on the last simulated day is never exported. One overtaken by a
    newer change goes out with it, as one new state.
  - Some days have no file at all.
- **What SPEC leaves open:**
  - an employee first seen already terminated;
  - leave starts and ends, which change a Type 2 attribute (`employment_status`) but match none
    of §10.4's movement types;
  - how gold reconciles with a ground truth that counts promotions and transfers before HRIS
    chaos.
- **Measured at dev (seed 1602) before any code**, with a plain-Python SCD2 over the bronze
  files, against the simulation's events:
  - 3,494 employees and 5,177 versions.
  - Every hire (494), transfer (91), reorg move (98), lateral move (86) and location change
    (26) is visible on its true date.
  - Four of the events the truth counts are not:
    - 2 employees were terminated on the first day, so the first snapshot already shows them
      terminated. Step 5 then dates that state from `hire_date`: they look terminated since
      being hired, their termination is no movement, and headcount at the start reads 2,998
      against the truth's 3,000.
    - 1 promotion (2025-12-24) and 1 termination (2025-12-30) were held back past `sim_end`, so
      no snapshot shows them, and gold counts 201 promotions against the truth's 202.
  - 89 transitions are leave starts and ends, and none of them shares a transition with a job
    change (org, team, role family, level, manager or location).
  - Of 169 deferred changes, 165 went out late, 3 were still held back at `sim_end` (that
    promotion and termination, and a manager change), and 1 was overtaken by a newer change.

## Decision
1. **`record_hash`** is xxhash64 of the Type 2 attributes as JSON. Spark's xxhash64 over columns
   skips nulls, so a manager of null with a location of X hashes like a manager of X with a
   location of null. In JSON the field names are part of the text.
2. **A change** is a row whose hash differs from the employee's previous row. A missing day or
   an absent employee therefore changes nothing.
3. **Starts are a fold** over each employee's change rows (`F.aggregate` on the sorted array),
   since each start depends on the one before it. A window function can't express that, and a
   Python or pandas UDF would need pandas and pyarrow on the executors, which
   `requirements-spark.txt` doesn't have.
   - A start clamped to its snapshot date counts in the run record as
     `clamped_effective_dates`, for T2.11's DQ warning.
4. **First sighting already terminated** (Shubh's call): when `hire_date` < `termination_date` <=
   the snapshot date, two versions:
   - an inferred one, `is_inferred = true`, from `hire_date` to the day before
     `termination_date`: the first snapshot's attributes, `employment_status` active,
     `termination_date` null. Since `effective_to` is exclusive, it is the `termination_date`;
   - then the one HRIS reported, from `termination_date`.

   Without those dates, step 5 applies as written.
5. **`employee_sk`** is xxhash64(`employee_id`, `effective_from`): the same on every rebuild, and
   one per version, since an employee's starts strictly increase.
6. **Type 1 attributes** (`hire_date`, `email_hash`, `ats_candidate_id`) are the latest row's,
   on every version.
7. **Incremental builds:**
   - Each version records `_first_seen_date`, the snapshot that first showed it.
   - A build from `since` keeps the previous versions first seen before `since` (only rows before
     it decide them), seeds each employee's fold with the newest of them, and folds the rows from
     `since` on.
   - `since` is the earliest snapshot date that a silver run unseen by the live version's build
     rebuilt (`state/touched_partitions/<run_id>/hris.json`), or the first day of the trailing
     `--reprocess-days`, whichever is earlier. With neither, nothing is folded.
   - The gold run record lists the HRIS silver runs its build has seen. `--mode full`, a first
     build, or a live version whose run left no record rebuilds from every row.
   - Tests check incremental chains, a corrected file and the runner itself against full builds.
8. **`fct_employee_movement`:**
   - one row per version transition, dated by the new version's `effective_from`;
   - plus a `new_hire` row for each first version that starts on or after the window's start.
     The workforce present when the data begins was hired before anyone watched, so it gets none.
   - Types, first match wins:
     1. `termination`;
     2. `leave_start` and `leave_end` (Shubh's call). At dev no leave change shares a transition
        with a job change, so they come right after termination, and a test pins that order;
     3. `reorg_move`: at least 5 people of one (org, team) change org that day;
     4. `internal_transfer`: an ATS internal hire, the employee's own, starts within 7 days.
        Each hire and each transition match only their closest partner;
     5. `promotion` (the level number rises), `lateral_move`, `manager_change`,
        `location_change`;
     6. `other` for anything else: the dev check fails if any transition lands there.
   - It is rebuilt each run from the live `dim_employee`, and the record counts its rows per
     type.
9. **Ground truth version 3** (Shubh's call):
   - `hris.unexported_changes` lists the changes still held back at `sim_end`, by day, employee
     and kind.
   - Gold must equal the truth less those changes, exactly.
   - The rules are in `tests/unit/transforms/employee_truth.py`, which both the tiny test and
     the dev check run:
     - promotions and transfers by month;
     - headcount the day before `sim_start`;
     - current headcount against the truth's end plus unexported terminations;
     - no `other`.

## Alternatives considered
- **First sighting, step 5 as written.** It dates the terminated state from `hire_date`, so the
  employee is never employed, the termination is no movement, and headcount at the start is short.
- **First sighting, start at the termination with nothing before.** The employment before it
  would be unrepresented: a point-in-time lookup during it finds no version.
- **Hashing the columns directly, or `sha2(concat_ws(...))`.** The first collides when a null
  moves between attributes (a test shows this). The second needs a null marker that no value can
  contain. JSON already describes itself.
- **`employee_sk` from (`employee_id`, `version_number`).** A late change inserted mid-history
  would renumber, and so re-key, every later version, even unchanged ones.
- **Incremental by recomputing the full history of each employee in a new snapshot.** At dev
  every employee is in every daily snapshot, so each new day would touch everyone: a full rebuild
  in disguise.
- **Leave transitions as `other`, or no row for them.** The first hides the reason, since the
  fact has no status columns. The second breaks one row per transition.
- **Internal transfers matched to any hire within 7 days.** A manager change a few days after a
  transfer would count as a second transfer.
- **A bounded gap against the truth** (up to deferred less late exports). It reconciles nothing
  per kind or month. Recording the held-back changes makes the check exact.

## Consequences
- **At dev** (seed 1602, on a scratch lake and a throwaway ATS database):
  - `dim_employee` has 5,180 rows: the 5,177 versions HRIS shows, 2 inferred, and the unknown
    member. `fct_employee_movement` has 2,179.
  - Against ground truth version 3 there is no difference:
    - 201 promotions by month (the truth's 202 less one held back) and 91 transfers;
    - headcount 3,000 on 2024-12-31, and 3,082 current (3,081 plus the termination held
      back).
  - Against the simulation's events, less those held back, every type matches: 412
    terminations, 494 hires, 46 leave starts, 43 leave ends, 98 reorg moves, 86 lateral
    moves and 26 location changes. No transition is `other`, none pairs a leave change with a
    job change, and no start was clamped.
  - Manager changes aren't in the truth. Gold's 682 differ from the simulation's 689 because
    a snapshot can't show every change:
    - two changes to one employee on one day are one transition (five on 2025-04-11's
      successions);
    - a change on the first day is already in the first snapshot;
    - two that cancel out before a late export show nothing;
    - one was held back past `sim_end`.
  - `run gold` built all six tables in 10.8 s at an after-GC peak of 526 MB, with no full GC.
  - A corrected file for 2025-06-16 (a revision 2) made the next incremental build start
    there. Its `dim_employee` and `fct_employee_movement` have the same fingerprints as a
    `--mode full` build: 8.8 s against 10.2 s.
- `dim_employee` has two columns beyond SPEC's list: `is_inferred` and `_first_seen_date`.
- `clamped_effective_dates` counts the clamps of the rows a build folded. An incremental build's
  count is therefore smaller than a full build's on the same data.
- **For later tasks:**
  - T2.9's interviewer key resolves point-in-time against `dim_employee`
    (`effective_from <= day < effective_to`).
  - T2.11's DQ warning can read `clamped_effective_dates`, and X-03 checks internal hires against
    `internal_transfer` rows.
  - `dim_interviewer`, a role-playing view, belongs with the warehouse (T2.12).
- **Leave order:** if leave changes ever coincide with job changes, the order would hide the job
  movement. The dev check fails on "leave with a job change", so that surfaces.
- **Not run at full:** the window over every snapshot is a memory path. Pace rule 5 leaves it to
  the Phase 2 smoke run.

## References
- SPEC §10.2 to §10.5; ADR-0005 §4, §6 (the export's dates and chaos); ADR-0015 (ground truth);
  ADR-0019 §9 (touched partitions); ADR-0023 (HRIS silver); ADR-0024; ADR-0025.
- PySpark `aggregate`:
  https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.aggregate.html
