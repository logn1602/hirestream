# ADR-0046: hirestream_daily runs one simulated day per run

- **Status:** Accepted
- **Date:** 2026-12-03
- **Task:** T3.2 (T3.2b)
- **Amends:** SPEC §15 (`hirestream_daily` is triggered per simulated day, not scheduled daily)

## Context
- **SPEC §15:**
  - `hirestream_daily` (daily) runs the chain: the ingests, silver for each source, the silver
    gate, gold, the gold gate, the load, the warehouse gate, the metrics views and the run
    summary;
  - DAGs are thin wrappers over the CLI, with 2 retries and exponential backoff, a timeout per
    task, and `max_active_runs=1`.
- **SPEC §20:** every job run twice gives identical output hashes.
- **The simulation's days aren't the calendar's.** A backfilled lake holds 2025-01-01 to its
  preset's last day (tiny 2025-03-31, dev 2025-12-31, full 2026-06-30). A `@daily` schedule would
  run for today's date, outside every window. T3.4's live tail advances the simulation a day per
  wall-clock minute.
- **ADR-0037:**
  - `hirestream run pipeline` runs the chain for day D as of D+1 00:00Z, every step a process of
    its own under one run id;
  - gold is one step, which builds the dimensions before the facts;
  - "T3.2's DAG runs the commands `steps()` lists".
- **ADR-0031:** the gates judge the silver runs that share the gate's run id.
- **A rerun under the same run id** is already safe, job by job:
  - silver and gold find their record and stop (ADR-0019, ADR-0022 to ADR-0025);
  - a gate checks again under a new attempt (ADR-0030);
  - the load skips files it has loaded (ADR-0032).
- **ADR-0044:** Airflow's Python can't import hirestream, which lives in a virtualenv of its own.
- **Airflow 3.4, read in the image:**
  - a DAG has at most one run per logical date (`dag_run_dag_id_logical_date_key`);
  - a run can be triggered without a logical date, and then `ds` is undefined;
  - templates render inside the task's handler for `AirflowFailException`, so raising it while
    rendering fails the task without retries;
  - `airflow dags clear --run-id` reruns a run's tasks under the same DAG run.
- **Shubh's call (2026-12-03):** per simulated day. Each run processes the day it is triggered
  for, its logical date, and T3.4 triggers one per simulated day.

## Decision
1. **No schedule.** A run processes the simulated day of its logical date, in UTC:
   - triggered with `make airflow-daily DATE=D` (`MODE=bulk` the first time on a freshly
     generated lake), or from the UI with a logical date;
   - a run without a logical date fails as its first tasks render, without retries, saying how
     to trigger it.
2. **A task per step of the package's chain.** Each task runs `hirestream run pipeline --date D
   --mode M --run-id R --step S`, which builds the chain as `run pipeline` does and runs only step
   S. The commands stay in `hirestream.pipeline`, and the DAG only names steps. A task is called
   after its step, with underscores: `silver_ats` runs `silver-ats`.
3. **The order:**
   - the four silver sources run side by side, the ATS's after its extract;
   - each gate is upstream of every step after it, and every trigger rule is `all_success`. A
     blocking failure stops the run at its gate (SPEC §12.1);
   - `AIRFLOW_PARALLELISM` (2, ADR-0044) caps how many run at once.
4. **One run id per DAG run:** `daily-<YYYYMMDD>-<8 hex of the sha256 of Airflow's run id>`.
   - Every task of a run, retries and clears included, renders the same id, so the gates judge
     that run's silver runs.
   - Two DAG runs never share one. Airflow's id holds the moment the run was triggered, so the
     id also changes after Airflow's database is reset, when a run for the same day could
     otherwise find the old run's records and skip a day that has new data.
5. **`mode`**, a param: `incremental` unless `bulk` is asked for. A cleared run keeps its mode.
6. **SPEC's retries for every task, gates included.** A gate that fails on the data fails twice
   more, each attempt recorded and alerted, which delays the run's failure by 3 minutes. A gate can also fail
   for a transient reason, such as Spark failing to start or Postgres being unreachable.
7. **Timeouts:** about five times each step's bulk run at full (ADR-0039). The extract gets 15
   minutes, each silver source 30, each gate 15, gold 30, the load 30, the metrics views 5.
8. **`ingest_hris` and `publish_run_summary` join the chain in T3.2c,** with `ops.pipeline_runs`.
   Locally the generator writes HRIS's files straight into bronze. (T3.2c added `ingest_hris`,
   upstream of `silver_hris`, ADR-0047; `publish_run_summary` follows in T3.2d.)
9. **Tests:**
   - **In the image** (`make airflow-test`):
     - the DAG's tasks are `pipeline.steps()`'s names;
     - each task renders its step's command for the run's day, mode and run id;
     - a run keeps its id, and two runs differ;
     - a day is taken in UTC, and a run without a logical date fails without retrying;
     - the silver tasks' upstreams, and each gate is upstream of everything after it and
       downstream of everything before it.
   - **e2e-tiny:** after the bulk run, the same day runs again in the daily mode under a new run
     id. Every silver, quarantine and gold table must keep its fingerprint, every warehouse gold
     table its rows and hash, and every gate must pass.
     - The fingerprints leave out the lineage columns. An incremental extract reads the last hour
       before its watermark again (ADR-0021), and a tie goes to the later extract, so the same
       ATS row can come from the new extract's file. A row's run id is the run that wrote it.
   - **CI's `airflow` job:** generate tiny inside the scheduler, run `hirestream_daily` in bulk
     for 2025-03-31, and check the ground truth. Then clear that run, wait for it to run again,
     and check the ground truth again.
10. **`airflow` is a required check** (Shubh, 2026-12-03). The job always reports, and passes
    after its first step when nothing it covers changed. It now also covers
    `src/hirestream/pipeline.py`, whose chain the DAG has a task per step of.

## Alternatives considered
- **`schedule="@daily"` with `start_date` and `end_date` at a preset's window:**
  - catchup would start a run for every day of the window at once, which is T3.3's backfill;
  - the DAG would be tied to one preset;
  - the live tail would still have to trigger the next simulated day.
- **The DAG calling `pipeline.steps()`:** Airflow's Python can't import the package (ADR-0044),
  and installing it there brings back the pyarrow conflict.
- **The commands written out in the DAG:** two copies of the chain to keep in step. The in-image
  test would catch a drift, but only after it happened.
- **One task running the whole `run pipeline`:**
  - one retry would rerun every step;
  - one log and one timeout for everything;
  - no silver sources side by side.
- **Airflow's run id as hirestream's:** `manual__2026-12-03T23:35:16+00:00` puts `:` and `+` into
  lake paths (`state/dq_runs/<run_id>/`) and is long.
- **`daily-<day>` alone:** after Airflow's database is reset, a new run for a day would reuse the
  id, and silver would skip the day's new data.
- **A new id per try:** a retried gate would judge the silver runs of another id, which hold
  nothing.
- **No retries for the gates:** a gate's failure isn't always the data's, and the 3 minutes don't
  matter to a daily batch.
- **The rerun test with lineage compared:** an ATS row re-read by the overlap would differ in its
  source file, which says where it was read from, not what it holds.

## Consequences
- **Amended by ADR-0049 (2026-12-04):** decision 5's `mode` param is gone. `hirestream_daily` is
  incremental only, and `hirestream_backfill` runs the same chain in bulk.
- **Found by T3.6's drill (2026-12-06): a rerun under the same run id is safe for the latest
  day's run only.**
  - **What fails:** after a later day's run has rebuilt ATS silver, a whole-run clear of an
    earlier day's run no longer finds that run's record in ATS silver's live version.
  - **What happens instead:** it rebuilds ATS silver, publishes the rebuild under the earlier
    run's name, then fails on the run's touched file (`FileExistsError`).
  - **Two limits for operators:** clearing a failed task with its downstream tasks reruns no
    silver task that had finished. A rerun reads no bronze that landed after the run's silver,
    so a corrected file is read by the next run.
  - **Where it's recorded:** RUNBOOK "A day through Airflow" and "Drills".
  - **Resolved by ADR-0054 (T3.7):** every step of the chain now refuses a rerun behind a later
    run before it writes, whether a whole run is cleared or one task (RUNBOOK "A refused run").
- **Triggering a day is still a manual step** until T3.4's live tail triggers one per simulated
  day. Phase 3's exit, 14 consecutive simulated days with no manual step, waits for T3.4.
- **Clearing a bulk run takes a new ATS baseline that silver doesn't build,** because silver
  finds its run finished. The next incremental run rebuilds ATS silver from it, with the same
  rows.
- **Two Spark jobs can run at once** in the scheduler. T3.1 measured two dev smokes side by side
  at 6.41 GiB of Docker's 7.75 (ADR-0044).
- **Measured on the laptop** (tiny, in Airflow beside the stack, throwaway databases): the
  generator 4 s, the bulk run 96 s, the cleared run 56 s with silver and gold skipped, the ground
  truth 9 pass, 1 warn (HT3, as ADR-0038 expects at tiny), 0 fail both times. A run without a
  logical date failed on `'ds' is undefined` after 4 minutes of retries before this ADR's filter;
  with it, the run failed in 12 s with the filter's message.
- **Measured in CI** (`airflow` job, ubuntu-latest): the bulk run took 213 s and the cleared one
  110 s, ground truth 0 fail both times; the job took 11 min against 4 before, within its 40.
- **e2e-tiny grows by the rerun:** its test took 4 min 27 s before, and 6 to 7.5 min with it
  (7 min 35 s on a slow runner while GitHub was degraded), inside SPEC §17's 10 minutes but
  with less room. If it nears 10 minutes, the rerun's fingerprints are the part to trim first.

## References
- SPEC §12.1, §15, §20; ADR-0019, ADR-0021, ADR-0024, ADR-0030, ADR-0031, ADR-0032,
  ADR-0037, ADR-0039, ADR-0044.
