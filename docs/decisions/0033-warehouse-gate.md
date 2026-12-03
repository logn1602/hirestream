# ADR-0033: The warehouse gate (X-04) and the DQ results in the warehouse

- **Status:** Accepted
- **Date:** 2026-12-02
- **Task:** T2.12 (T2.12b)

## Context
- **SPEC §12.2's X-04:** "Warehouse row counts = gold Parquet row counts", error, blocking. §15's
  DAG runs it as `dq_warehouse`, after `load_warehouse`.
- **SPEC §12.1:** DQ results go to `ops/dq_results` in the lake and `ops.dq_results` in the
  warehouse.
- **SPEC §11:** `ops` holds `dq_results`, `pipeline_runs` and `load_audit`.
- **What is decided already:**
  - The DQ engine is Spark code and can't import a Postgres driver (ADR-0018, ADR-0030).
  - The load verifies each table it loads before committing, but skips a table whose files are
    unchanged (ADR-0032), so it never re-reads what it didn't touch.
  - A DQ attempt is complete once its record exists (ADR-0030).

## Decision
1. **A run can be handed a table.** `tables.PROVIDED` names tables a check may read whose rows
   the caller supplies: so far `warehouse.counts` (table name, rows).
   - The runner treats a provided table as live; without it, the gate stops as for any missing
     input.
   - Reading it from the lake is refused with a pointer to `dq run --layer warehouse`.
2. **`dq run --layer warehouse` counts the warehouse,** CLI side with psycopg, before Spark
   starts:
   - one `count(*)` per gold table;
   - a table the warehouse lacks counts as missing;
   - without a warehouse configured, the gate exits 1.
3. **X-04 is a `reconciliation`:**
   - each gold table's rows, counted by Spark from its live version, against the warehouse's
     count;
   - a missing table counts as 0 rows, so it fails unless gold is empty too.

   It judges the whole table every time. That is what the load's own check, which skips
   unchanged tables, can't do. At dev it caught a row deleted from a dimension whose files
   hadn't changed.
4. **`hirestream load` also loads the DQ results.**
   - Every recorded attempt the warehouse lacks is copied from its Parquet into
     `ops.dq_results`, one transaction per attempt.
   - The warehouse has `table_name` and `partition_value` for the lake's `table` and
     `partition`, plus the attempt, so an attempt loads once and a retried gate keeps both.
   - A gate's own result reaches the warehouse at the next load, as in §15's order.
5. **`ops.pipeline_runs` waits for its writer.** `publish_run_summary` (T3.2) defines and writes
   it, because what a run's summary holds is that task's design, and an empty table defined
   earlier would only guess at it. PROGRESS notes the move.

## Alternatives considered
- **X-04 inside the load:** the load already verifies what it loads, and a gate that reports
  through the DQ results and alerts was SPEC's intent. A load that re-counted every table each
  time would cost a full scan of every table every day.
- **Counting the warehouse from Spark over JDBC:** that needs the Postgres JDBC jar, a new
  dependency, so the CLI's psycopg counts instead.
- **Loading DQ results from the lake's whole results tree each time:** an attempt is complete
  only once recorded, and loading by record keeps each attempt exactly once.

## Consequences
- **Amended by ADR-0037 (2026-12-02):** the warehouse gate copies every recorded attempt the
  warehouse lacks into `ops.dq_results` itself, its own included, once its alerts are out, so
  its result no longer waits for the next run's load.
- The DAG's `dq_warehouse` task (T3.2) runs `hirestream dq run --layer warehouse` with the run's
  id, as do the other gates.
- M11 and the Pipeline Health dashboard (T2.13, T2.14) read `ops.dq_results` and
  `ops.load_audit`.
