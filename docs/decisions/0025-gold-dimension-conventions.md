# ADR-0025: Gold dimension conventions: keys, the unknown member, versioned gold tables

- **Status:** Accepted
- **Date:** 2026-12-01
- **Task:** T2.6
- **Deviates from:** SPEC §10.1's path: `gold/<table>/` holds version folders, published by a
  pointer per table, as silver's tables are (ADR-0024). SPEC §10.5's "Dimensions rebuild
  incrementally": the static and SCD1 dimensions rebuild in full on every run.

## Context
- **What SPEC fixes (§10.1, §10.2):**
  - surrogate keys are `BIGINT = xxhash64(<natural key parts>)`, so rebuilds give the same
    keys;
  - every dimension has an unknown member keyed `-1`, which facts use when they can't resolve
    a key;
  - date keys are `INT yyyymmdd`, and durations are `DOUBLE` days or hours to 2 decimals;
  - the columns of each dimension.
- **What it leaves open:**
  - what the unknown member's other columns hold;
  - how gold tables are laid out now that silver's are versioned;
  - how the SCD1 dimensions stay current;
  - what a requisition that is still open counts `days_open` to.
- **xxhash64 in Spark** returns a signed 64-bit long, with Spark's fixed seed 42. A fact can
  compute a dimension's key from its own copy of the natural key, with no lookup join.
  - With n keys, the chance that any two collide is about n² / 2^65. That is 4 in 100 billion at
    dev (36,725 candidates) and about 6 in a billion at full (about 470,000).
  - The chance that a real key equals -1 is n / 2^64.
  - The hash of a null is the seed itself, 42 (checked on 4.1.1), so a row whose natural key is
    null would get key 42, not -1.
  - Small, but silent if it happened: a fact would join to the wrong candidate, or to the
    unknown member.
- **ATS silver** is rebuilt whole from the extract baseline on every new extract (ADR-0022).
  Each version's run records name the extracts it read.
- **An extract's record holds two clocks** (ADR-0021):
  - its time, `extract_ts`, is the ats-db's `transaction_timestamp()` when its snapshot starts:
    when the source was observed;
  - each table's watermark is the largest cursor value it has seen: `updated_at` for the mutable
    tables, `change_id` for stage changes.

  Watermarks come from the data, never the clock, and never move back within a baseline.
  Extracting the same data again gives the same watermarks and a new `extract_ts`.

## Decision
1. **Keys, defined once** in `transforms/common/keys.py`, which the facts (T2.8 on) will import:
   - `keys.surrogate(*cols)` is `xxhash64(cols)`;
   - `keys.date_key(day)` is the day as `yyyyMMdd`, an INT;
   - `channel_key` is `xxhash64(channel)`, so a fact keys `source_channel` without a lookup.
2. **The unknown member.** One row per dimension with key -1:
   - descriptive text is `"unknown"`: the requisition's title, role_family, job_level, org,
     team, location_city and status; the candidate's location_city and location_country; the
     channel's channel_group;
   - everything else is null: the natural key, employee ids, `email_hash`, flags, numbers and
     dates;
   - `dim_date`'s unknown member is null in every column but its key.

   A report then groups unresolved facts under a readable label, while ids stay null, so
   nothing can join through the unknown member.
3. **The key guard.** Before publishing a dimension, `gold.check_keys` reads the version it just
   wrote. It refuses, publishing nothing (`GoldKeyError`), if:
   - any key is null;
   - a row with a natural key has key -1;
   - two rows share a key;
   - there is not exactly one row without a natural key, keyed -1: the unknown member. A real
     row with a null natural key (keyed 42) fails here.

   Unique surrogate keys imply unique natural keys, since the key is a function of the natural
   key.
4. **Versioned gold tables, one pointer each.** A table lives at `gold/<table>/_v_<run_id>/` and
   is published by `state/current/gold/<table>.json`. ADR-0024's publish, prune and conflict
   rules apply. The pointer is per table, not per run, so `--tables` can rebuild one table and
   leave the others as they are.
5. **The run record.** `state/gold_runs/<run_id>.json` is write-once, written after every table
   is published. It holds:
   - per table, its version, its rows, and whether this run published it;
   - the inputs: the simulation window, and the ATS silver version with its latest extract and
     that extract's newest change (`data_as_of`);
   - `mode`, `as_of` and `reprocess_days`.

   A run whose record exists is finished: rerunning it does nothing. A rerun after a crash keeps
   the tables the crashed attempt published and builds the rest.
6. **These four rebuild in full every run.**
   - `dim_date` and `dim_source_channel` come from definitions and the generator manifest's
     window.
   - `dim_requisition` and `dim_candidate` come from the live ATS silver version.

   SCD1 keeps no history, so a full rebuild equals any incremental update. All four take 5.5 s at
   dev, with Spark's start. `--mode` and `--reprocess-days` are recorded for the facts and change
   nothing here.
7. **`days_open`** is `round((coalesce(closed_at, data_as_of) - opened_at) / 86400, 2)`.
   - `data_as_of` is the newest change in the data: the largest time watermark, across the
     tables, of the latest extract the live ATS silver version read.
   - It is days open as of the data's newest change: not as of the extract's run, and not as of
     today.
   - Extracting the same data again gives the same watermark, so the same table. So does
     rebuilding from the same silver on another day. A test extracts the same rows a week later
     and gets identical dimensions.
8. **`dim_date`'s range** runs from 30 days before the generator manifest's `sim_start` to 365
   days after its `sim_end`. A lake must hold exactly one generator run in `_runs/`. ISO year,
   week and weekday come from Python's `date.isocalendar`.
9. **`first_applied_date`** is the UTC date of the candidate's earliest `applied_at` in
   `silver.ats_applications`, and null for a candidate with no application.

## Alternatives considered
- **Sequence keys** (`row_number`, `monotonically_increasing_id`): they change on every rebuild,
  so every fact would need re-keying, and facts would need a lookup join. §10.1 rules them out.
- **A wider hash** (`sha2`, md5) collides less often, but the key becomes a string or a
  truncation. The guard turns xxhash64's rare collision into a failed run instead.
- **An unknown member that is null in every column:** reports show a blank label for unresolved
  rows. `"unknown"` text is the usual Kimball convention.
- **`"unknown"` in id columns too:** a sentinel string in an id column is a value something will
  join on one day. Null never matches.
- **One pointer for all of a run's gold tables:**
  - it would publish them together;
  - but `--tables` would have to copy the tables it doesn't build;
  - and these dimensions don't need to change together: each fact resolves keys against
    whatever dimensions are live when it builds.

  Revisit if a reader needs a matching set (T2.12's warehouse load reads each table's live
  version).
- **Incremental SCD1, a MERGE of touched requisitions and candidates (§10.5):** it gives the same
  table as the full rebuild, adds a second code path and a test to prove they agree, and saves
  nothing measurable at this size. Revisit if `dim_candidate` at full takes more than about a
  minute.
- **`days_open` to today:** the same silver would give a different table every day, and
  re-running a job on the same inputs must give identical output (CLAUDE.md). Age as of today is
  `current_date - opened_date`, one expression in a view.
- **`days_open` to the run's `--as-of`:** deterministic, but it ties the dimension to a run
  argument instead of to the data, and `--as-of` can be ahead of what silver holds.
- **`days_open` to the extract's time** (this ADR's first version): extracting the same data
  again moves it, so the same data gives a different table. In a lake replayed from a past
  simulation it also adds the time between the simulation's end and the extract. At dev on
  2026-12-01, open requisitions read 335 to 851 days, against 14 to 180 for closed ones.
- **`days_open` to the requisitions table's own watermark:** a quiet requisitions table would stop
  every open requisition's clock while applications keep arriving. The newest change in any
  table is the better reading of the source's clock.

## Consequences
- **Facts compute keys directly:**
  - `keys.surrogate(F.col("req_id"))` gives the `requisition_sk` of `dim_requisition`'s row;
  - a natural key the dimension doesn't have gets the same hash, but no row to join, so the
    fact build must map it to -1 (T2.8).
- **A run's tables are not published together.** A run that fails on its third table leaves the
  first two new versions live; the rerun finishes the rest.
- **An open requisition's age moves only when the source changes.**
  - In a live ATS the newest change is minutes old at each extract.
  - In a replayed lake it is the simulation's last change: 2026-01-01T06:37:41Z at dev, where
    open requisitions read 0.49 to 516.5 days (median 55.07).
  - A source that stops changing is a problem for a `freshness` check (SPEC §12), not something
    `days_open` should hide by counting to the clock.
- **The guard runs on every build,** so a collision at full is a failed run with a message,
  never a wrong join.
- **Reading a version made Spark warn.** Reading any `_v_` folder directly logged `WARN
  DataSource: All paths were ignored`: Spark warns because the name starts with `_`, then reads
  the path anyway. The session now drops that one message, and the logger's other warnings
  still print (NOTES).
- **Follow-ups:**
  - T2.7 adds `dim_employee` to `gold.TABLES`; its SCD2 history does need incremental runs.
  - T2.8 on: facts use `keys` and resolve unmatched keys to -1.

## References
- PySpark 4.1.1, `xxhash64` ("returns the result as a long column ... an initial seed of 42"):
  https://spark.apache.org/docs/4.1.1/api/python/reference/pyspark.sql/api/pyspark.sql.functions.xxhash64.html
- Kimball Group, "Null Attributes in Dimensions" ("substituting a descriptive string, such as
  Unknown or Not Applicable in place of the null value"):
  https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/null-dimension-attribute/
