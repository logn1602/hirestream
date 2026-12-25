# ADR-0039: The pipeline at full: what the end-of-phase smoke found and changed

- **Status:** Accepted
- **Date:** 2026-12-03
- **Task:** T2.17

## Context
- **The smoke rule (ADR-0037):** the smoke runs at full once, at the end of Phase 2. Every Spark
  job runs on Spark's default 1 GB driver heap, and a job near its limit gets a plan change,
  never more memory.
- **What had never run at full:** `dim_employee` (a window over every snapshot, ADR-0026),
  `fct_jobboard_event` (ADR-0029), the other facts, the three DQ gates, the load and the
  ground-truth check. Silver had run at full in T2.3 and T2.5.
- **ADR-0030:** "each check reads its table's whole live version". At dev the silver gate took
  17 to 26 s; full was left to this run.
- **Full against dev** (seed 1602): 22.2 M job board events against 1.77 M, 14.3 M HRIS rows
  against 1.1 M, 25,000 employees against 3,000, 18 months against 12.
- **The first full smoke** (`smoke-full-20261203T041817Z-c5ce74`, 2026-12-03):
  - the generator, the extract and the four silver jobs passed;
  - the silver gate stopped after 27 s: `OutOfMemoryError: Java heap space` in a shuffle map
    task, under `HashAggregateExec.finishAggregate`, `UnsafeKVExternalSorter.sortedIterator`
    and `UnsafeSorterSpillReader`, opening a spill file's `ReadAheadInputStream`;
  - the Python side was the `unique` check: `df.groupBy(*keys).count()`.
- **Run alone on the kept lake,** S-JB-01 (`event_id` unique over 22.2 M job board events)
  passed, at 1,008 MiB after a collection and with one full collection.
- **Why:** a group-by first aggregates in the scan's tasks. The table's 548 files (2.4 MB each)
  pack into 28 scan tasks of up to 128 MiB. With an almost unique key, each task's hash map
  holds about 790,000 event ids, and ten such tasks share the heap. Each spills many times,
  and merging the spills opens a read buffer per spill file, which Spark's memory manager
  doesn't count. Stream silver's dedup sort failed the same way on 2026-11-30 (NOTES).

## Decision
1. **A `unique` check shuffles by its keys before it groups** (`dq.checks.spread`):
   - over one task per file of its table, and at least the session's shuffle partitions;
   - the partial aggregate then runs after that one shuffle, in the same tasks as the final
     one, and no aggregate runs in the scan's tasks. A test pins the plan.
   - **Why one task per file:** the writers already sized each file for one task, a date per
     file (ADR-0019, ADR-0023, ADR-0029). At full a group-by task holds one date's keys:
     about 40,000 job board events, or 26,000 HRIS rows.
2. **`dim_employee` compares each employee's rows in one task per snapshot file**
   (`dim_employee.build(tasks=...)`, which gold passes):
   - **Found:** after the silver gate's fix, the rest of the chain ran on the kept lake.
     `dim_employee` passed at 974 MiB after old collections, then ran out of memory on the
     next run. The stack ended in the same spill reader, under the `lag(record_hash)` window
     that finds each employee's changes: 14.3 M rows sorted in the session's 8 shuffle
     partitions, about 1.8 M a task, as HRIS silver was before ADR-0023.
   - **Decided:** the rows shuffle by employee into one task per snapshot file before the
     window, and the window and the grouping that follows reuse that shuffle. A test pins the
     plan, and the build equals the one without it.
   - **Measured on the same lake:** 641 MiB after old collections, in 21.5 s against 20.0 s,
     and the same 52,379 rows.
3. **Nothing else changed.** Every other job passed at full on the 1 GB heap with no full
   collection. The numbers are under Consequences.

## Alternatives considered
- **More driver memory:** ruled out as a fix by a project rule. It would also hide the next size up:
  the plan held every key of a scan task at once.
- **`count(*) - count(DISTINCT keys)`:** Spark plans a distinct count as the same partial
  aggregate on the keys, in the same scan tasks.
- **More shuffle partitions for the session:** the partial aggregate runs before the shuffle,
  in the scan's tasks, whatever the shuffle's width. Smaller scan tasks
  (`spark.sql.files.maxPartitionBytes`) would help this check, but slow every other read.
- **A fixed task count, or one per N MiB of Parquet:** it needs a size to be chosen, while the
  file count is the size the writer already chose, known from the listing without reading.
- **Checking only the partitions a run touched** (ADR-0030's fallback for slowness): a bulk run
  touches every partition, and uniqueness is global: a duplicate can sit on another date.

## Consequences
- **The chain runs at full on the 1 GB heap:** with both changes, the second full smoke
  (`smoke-full-20261203T164258Z-ba7bf4`) passed every step from the generator to the metrics
  views, with no full collection in any Spark job.
- **The ground truth did not reconcile at full:** 9 of 10 checks passed. `workforce` found gold's
  movements short of the truth's transfers and promotions in five months, six changes in all
  (NOTES, 2026-12-03). Five are changes a snapshot can't show as a movement of their own; one is
  a generator defect, a candidate who accepted two offers. T2.18 reconciles both: ground truth v5
  lists the changes a snapshot may not show (ADR-0041), and the generator stops a second
  acceptance (ADR-0040). On T2.18's generator the full run passes all ten checks.
- **The numbers of record** come from the full smoke on T2.18's generator
  (`smoke-full-20261203T175618Z-ac79f8`, commit e247c00, seed 1602), on a 10-core Apple-silicon
  Mac with Postgres in Docker. Every step passed, no Spark job had a full collection, and the
  ground truth passed 10 of 10:

  | Step | Time | Peak RSS | Heap after a collection | After an old collection |
  |---|--:|--:|--:|--:|
  | generate | 4 min 18 s | 1,925 MiB | | |
  | ingest-ats | 14.6 s | 1,129 MiB | 408 MiB | 395 MiB |
  | silver-scheduling | 1 min 06 s | 1,702 MiB | 735 MiB | 477 MiB |
  | silver-jobboard | 5 min 22 s | 1,621 MiB | 790 MiB | 754 MiB |
  | silver-ats | 20.0 s | 1,604 MiB | 875 MiB | 854 MiB |
  | silver-hris | 3 min 12 s | 1,593 MiB | 805 MiB | 804 MiB |
  | dq-silver (29 checks) | 1 min 03 s | 2,445 MiB | 717 MiB | 704 MiB |
  | gold-dim_date | 5.2 s | 1,219 MiB | 83 MiB | |
  | gold-dim_source_channel | 5.8 s | 1,213 MiB | 74 MiB | 74 MiB |
  | gold-dim_requisition | 5.8 s | 1,137 MiB | 74 MiB | 73 MiB |
  | gold-dim_candidate | 8.4 s | 1,566 MiB | 304 MiB | 302 MiB |
  | gold-dim_employee | 28.7 s | 2,213 MiB | 690 MiB | 658 MiB |
  | gold-fct_employee_movement | 7.9 s | 981 MiB | 152 MiB | 101 MiB |
  | gold-fct_application_pipeline | 19.6 s | 1,764 MiB | 676 MiB | 657 MiB |
  | gold-fct_interview | 17.5 s | 1,585 MiB | 615 MiB | 519 MiB |
  | gold-fct_jobboard_event | 1 min 42 s | 1,649 MiB | 815 MiB | 799 MiB |
  | gold-agg_jobboard_req_daily | 13.8 s | 1,543 MiB | 701 MiB | 694 MiB |
  | dq-gold (11 checks) | 14.3 s | 1,122 MiB | 223 MiB | 209 MiB |
  | load (verified) | 5 min 20 s | 2,469 MiB | | |
  | dq-warehouse | 17.5 s | 1,562 MiB | 91 MiB | |
  | metrics | 0.5 s | 105 MiB | | |
  | ground-truth | 5.8 s | 130 MiB | | |
  | **total** | **25 min 09 s** | | | |

  - **The silver gate** took 63 s at full, against 17 to 26 s at dev. ADR-0030's fallback (check
    only the touched partitions) isn't needed yet.
  - **Peak RSS** is the step's whole process tree, Python and the JVM; the heap columns are the
    driver's (ADR-0037).
- **Watch: silver-ats.** Its level after collections was 825, 627 and 875 MiB in the three full
  runs, each time just after a burst of humongous allocations (G1 allocates objects of half a
  region or more, here 512 KiB, straight into the old generation), and 316 MiB three seconds
  later. The job hasn't changed since T2.4, so this is run-to-run spread, not this ADR's change.
  By decision 2's lesson a level that close to the heap is a risk, so the step is the next one to
  read a plan for if it ever fails.
- **A `unique` check costs a shuffle of its keys** at every size, where it used to shuffle only
  the partial counts. That is the price of holding one file's keys per task.
- **The writers' file layout now sizes two readers:** the unique check and `dim_employee` take
  their task count from the file count. A writer that compacts its files would make those tasks
  bigger, so a change to a writer's layout belongs in the smoke at full.
- **Two plan tests** pin where the shuffles sit, so a refactor that puts the aggregate back in the
  scan's tasks fails a unit test instead of the next full run.

## References
- ADR-0019 (stream silver, one task per 2 MiB of bronze), ADR-0023 (HRIS silver, one task per
  date), ADR-0029 (one task per date), ADR-0030 (the DQ framework), ADR-0037 (the smoke run).
- Spark 4.1 `HashAggregateExec` and `UnsafeKVExternalSorter`: an aggregate falls back to sorting
  and spills when its hash map can't grow, then merges the spill files.
