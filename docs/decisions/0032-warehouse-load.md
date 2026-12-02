# ADR-0032: The warehouse load: pyarrow and COPY, file fingerprints, and verification

- **Status:** Accepted
- **Date:** 2026-12-02
- **Task:** T2.12 (T2.12a)

## Context
- **What SPEC fixes (§11):**
  - Schemas `gold`, `staging`, `ops` and `metrics`; DDL in `sql/ddl/postgres/`; B-tree indexes on
    foreign keys and date keys to start.
  - A load protocol per table, in one transaction where supported:
    - stage the gold Parquet with "pyarrow scan → psycopg `COPY … FROM STDIN` in batches";
    - `MERGE` on the grain key for the dimensions and `fct_application_pipeline`;
    - delete + insert over the touched date range for date-partitioned facts;
    - verify row counts and a column checksum against the Parquet, failing on a mismatch (X-04);
    - write `ops.load_audit`, then `ANALYZE`.
  - §5.3: `hirestream load --target postgres [--tables ...]`.
- **What is decided already:**
  - Readers find a table's live version through its pointer and read that version's folder
    (ADR-0024), which names pyarrow and says "T2.12 makes it a runtime one".
  - ADR-0003 G6: timestamps and decimals are where coercion differs, and the checksum is what
    catches it.
- **What gold writes:**
  - Every table is a new version per build, except `fct_jobboard_event`, which rewrites the
    dates silver touched inside its live version (ADR-0029).
  - Gold's run record counts the dates it rewrote but doesn't list them.
  - The types are plain: text, bigint, integer, boolean, date, double, and UTC timestamps in
    microseconds.

## Decision
1. **The load runs without Spark.** pyarrow reads gold's Parquet from a local lake, psycopg
   loads Postgres, and no JVM starts.
   - `versions` takes any object with `paths`, `exists` and `read_json`. A Spark job's `Lake`
     and the load's `LocalLake` both fit.
   - A lake on S3 is refused: there, Redshift copies from S3 itself (Phase 4).
2. **The DDL mirrors gold's schemas.**
   - Each table has the same columns in the same order, typed text, bigint, integer, boolean,
     date, double precision or timestamptz, with the same nullability.
   - The grains are primary keys; `fct_employee_movement` has none, since nothing guarantees
     one.
   - Indexes cover the facts' foreign keys and main date keys, plus `dim_employee(employee_id)`.
   - Staging tables are unlogged copies with no indexes.
   - A unit test parses the DDL and holds it to gold's schemas both ways. Every statement is
     idempotent, and the load applies the files in name order.
3. **What changed is told by the files, not by records.**
   - `ops.load_state` holds, per table and partition, the gold version and a fingerprint of
     the files the rows came from (their names and sizes). A partition is a date of
     `fct_jobboard_event`, or a whole table.
   - Gold rewrites a partition as new files, so a load reloads exactly the partitions whose
     fingerprint changed and drops the ones gold no longer has.
   - A new version, or a first load, replaces the whole table. A table with unchanged files is
     skipped.
   - `--full` ignores the state and replaces everything, which is the way back after a
     mismatch.
4. **Staging is CSV, streamed.** pyarrow writes 100,000-row record batches as CSV, every value
   quoted and a null left empty, and they stream into `COPY ... FROM STDIN WITH (FORMAT csv)`.
   - Postgres's CSV format reads an unquoted empty field as null and `""` as an empty string,
     so the two stay apart.
   - Timestamps are written with microseconds and a `Z`.
5. **The upsert follows SPEC:**
   - `merge`: `MERGE` on the grain, updating only rows that differ in some column. Postgres 16
     has no "not matched by source", so a `DELETE` of keys missing from staging follows. An
     unchanged row isn't rewritten.
   - `partitions` (`fct_jobboard_event`): delete the changed and dropped dates, then insert.
   - `replace` (`fct_employee_movement`, `fct_interview`, `agg_jobboard_req_daily`, rebuilt in
     full by gold): delete all, then insert. `DELETE` rather than `TRUNCATE`, which isn't safe
     for concurrent readers under MVCC.
6. **Verification, inside the transaction:**
   - The table's total rows must equal the Parquet's, which come from the file footers.
   - The loaded rows' checksum must equal the Parquet's: per column, the non-null values and a
     sum a coercion would change. That sum is a string's length, an integer itself (a bigint's
     low 20 bits, so it can't overflow), a date's days, a timestamp's low 30 bits of
     microseconds, a boolean's trues, or a double within 1e-9.
   - A mismatch rolls back the table's load, so the warehouse keeps its last good data. It is
     then recorded in `ops.load_audit` as `mismatch` in a transaction of its own, and the
     command exits 1.
7. **One transaction per table,** as SPEC says, on a connection in autocommit mode so each
   table's block really commits. The audit row commits with the load. `ANALYZE` follows the
   commit.

## Alternatives considered
- **Listing the dates gold rewrote in its run record, and replaying the records:** gold's record
  counts them but would have to list them, and the load would have to know which gold runs it
  had applied. The files are the truth both ways, and a fingerprint can't drift from them.
- **A full reload every time:** correct and simple. But at full scale the job board fact is
  about 17 million rows, and a daily run changes a day or two of them.
- **Spark's JDBC writer:** it needs the Postgres JDBC jar, a new dependency. It is also slower
  than COPY for bulk loads, and it would start a JVM to move files pyarrow reads directly.
- **`COPY` in binary format:** faster in principle, but the CSV path is easy to read and test,
  and at dev ten tables load in 13 s.
- **One transaction for the whole load:** every table would switch at once, but SPEC chose per
  table, and Redshift's Data API makes a long transaction across tables awkward.

## Consequences
- At dev, all ten tables (1,766,800 job board events) load and verify in 13 s. A load with
  nothing new takes 2 s, and a date gold rewrote reloads in 1 s.
- A row deleted in the warehouse is caught by the next load that touches its table, which then
  fails and keeps the old data. `--full` recovers.
- T2.12b adds X-04 as `dq run --layer warehouse` (a reconciliation of the warehouse's counts with
  gold's), loads `ops.dq_results` from the lake, and creates `ops.pipeline_runs`.
- The DDL ships with the repository, as the contracts do. The Airflow image copies `sql/` (T3.1).
