# ADR-0037: The local pipeline in one command, end to end in CI, and a smoke run that measures every job

- **Status:** Accepted
- **Date:** 2026-12-02
- **Task:** T2.15
- **Deviates from:** SPEC §5.3's `hirestream run pipeline --date YYYY-MM-DD`. It adds `--mode
  {incremental,bulk}` and `--run-id`, and `--date` defaults to the lake's last simulated day. It
  also amends ADR-0033: the warehouse gate copies its own results into `ops.dq_results`.

## Context
- **SPEC §5.3:** `hirestream run pipeline --date YYYY-MM-DD`, the "full daily chain, local".
- **SPEC §15** orders the chain:
  - ingest_ats and ingest_hris;
  - silver for scheduling, the job board, the ATS and HRIS, then dq_silver (a gate);
  - gold_dims, gold_facts, then dq_gold (a gate);
  - load_warehouse, dq_warehouse (X-04), refresh_metrics and publish_run_summary.
  - Each Airflow task (T3.2) is one CLI command.
- **SPEC §17 and §20:**
  - `e2e-tiny` runs in CI on every pull request (the generator at tiny, the local pipeline
    against a Postgres service, DQ, then the ground-truth checks) within 10 minutes. It becomes a
    required check in T2.15.
  - The dev variant runs locally, marked `slow`.
  - Coverage of `src/hirestream` must be at least 85%, enforced from T2.15.
- **SPEC §21:** the README has a 3-command quickstart.
- **PROGRESS (#29):** a `make smoke PRESET=dev` that runs every silver job on Spark's default
  1 GB heap. In T2.5 the tests passed while HRIS silver at dev and full ran out of memory
  (ADR-0023).
- **The daily modes don't fit a freshly backfilled lake:**
  - stream silver takes only the bronze objects new in the 48 h before `--as-of` (ADR-0019,
    ADR-0020), so it would see the last two days of a year of bronze;
  - after `make generate` replaces the ats-db, the extract needs `--full` for a new baseline
    (ADR-0021);
  - incremental gold reprocesses what silver touched (ADR-0026 to ADR-0029), and the load skips
    files it has loaded (ADR-0032).
- **Two gaps, found while building the chain:**
  - `generate backfill --overwrite` replaced the source data but kept earlier `_runs/` folders.
    Gold reads the window from the lake's one run (ADR-0025), so after a second generate it
    refused to build.
  - The warehouse gate runs after the load, and only a load copied DQ results into
    `ops.dq_results` (ADR-0033). The gate's own result waited for the next run, so Pipeline
    Health showed the previous run's X-04 (the stale failure in T2.14's screenshots).
- **Measuring a job:**
  - PySpark starts the driver's JVM as a child of the Python process and polls it only while it
    starts, never waiting for it to exit. So `wait4`'s resource usage covers the Python process
    only: about 94 MiB for every Spark step at tiny.
  - Spark's launch settings can't be changed per job (ADR-0018), and
    `spark.driver.extraJavaOptions` holds the UTC flag. The JVM also reads `JAVA_TOOL_OPTIONS`.
  - `-Xlog:gc,gc+init:file=...` logs the maximum heap and every G1 pause, with the heap before
    and after it. A concurrent cycle's remark and cleanup pauses copy nothing, so the heap they
    log is just what was in use at that moment.
- **Not in the chain yet:** `hirestream ingest hris` has no command, because locally the
  generator writes HRIS's daily files straight into `bronze/hris/`. `publish_run_summary` comes
  with `ops.pipeline_runs` in T3.2.

## Decision
1. **`hirestream run pipeline [--date D] [--mode incremental|bulk] [--run-id R]`**
   (`src/hirestream/pipeline.py`):
   - **The chain, in §15's order:**
     - `ingest-ats`;
     - `silver-scheduling`, `silver-jobboard`, `silver-ats`, `silver-hris`, then `dq-silver`;
     - `gold`, one command that orders the dimensions before the facts, then `dq-gold`;
     - `load`, `dq-warehouse` and `metrics`.
   - **A process per step:** each step is `python -m hirestream <command>`, with the caller's
     environment. That's what a person types and what an Airflow task will run. Each step's
     memory and exit code are its own, and no Spark session outlives its step.
   - **One run id for every step**, so the gates judge the silver runs that share it (ADR-0031).
     The default is `<UTC time>-pipeline-<4 hex>`.
   - **The day:**
     - A run for day D is as of D+1 00:00Z, which makes D the gates' logical date (ADR-0030).
     - Without `--date`, D is the last simulated day of the lake's one generator run.
     - A lake that isn't local, or that holds no generator run or several, must name the date.
   - **Stops at the first failure:** at the first step that exits non-zero, it names the steps it
     didn't run and exits 1. A gate exits 1 on a blocking failure (ADR-0030), so nothing after
     it runs: §12.1's circuit breaker.
   - **`--mode bulk`, for a freshly backfilled lake's first run:**
     - the extract takes a new baseline (`--full`);
     - silver rebuilds each source from all of its bronze (`--mode bulk`);
     - gold builds in full;
     - the load replaces every table (`--full`).
     - Incremental, the default, is the daily mode.
   - **What it prints:** each step's command, its outcome and its time, then a table of all of
     them.
2. **The warehouse gate copies the DQ results** (amends ADR-0033):
   - Once its alerts are out, `dq run --layer warehouse` copies every recorded attempt the
     warehouse lacks into `ops.dq_results`, its own included.
   - The copy comes after the alerts, so a warehouse that can't take the results doesn't silence
     a failed check. If the copy fails, the gate exits 1 and the next load brings them in.
3. **`--overwrite` replaces `_runs/` too.** A run folder describes the data it came with, so it
   goes with that data.
4. **Make targets:**
   - `make pipeline PRESET=dev [SEED=N]`:
     - generates the preset, replacing the lake's source data and the ats-db;
     - runs `run pipeline --mode bulk`, then `metrics check-ground-truth`.
   - `make e2e [PRESET=tiny]` runs the e2e test at that preset.
   - `make smoke PRESET=dev [SEED=N]`.
   - `make test` leaves the e2e test out (`-m "not slow and not e2e"`), since a job of its own
     runs it.
5. **The e2e test** (`tests/e2e/test_pipeline.py`, marked `e2e`):
   - **Its setting:**
     - a temporary lake;
     - throwaway ATS and warehouse databases on the integration tests' server
       (`HIRESTREAM_TEST_ATS_DSN`);
     - the test salt, and no Slack.
   - **Three commands, each as a person types it:** `generate backfill`, `run pipeline --mode
     bulk`, then `metrics check-ground-truth`.
   - **What it requires:**
     - every step passes, and the three gates' results reach `ops.dq_results` with no failure;
     - no gold table is empty;
     - the ATS counts and the job board match the ground truth exactly, and the interviews
       within the injected loss;
     - no ground-truth check fails.
   - **Where it runs:** at tiny in CI's `e2e-tiny` job (10 minute budget), a required check on
     main. Dev is marked `slow`.
6. **The smoke run** (`hirestream run smoke --preset P`, `src/hirestream/smoke.py`):
   - **Its own lake and databases:**
     - a lake under `data/smoke/<run id>/`, with a random salt and no Slack;
     - two throwaway databases on the stack's ATS and warehouse servers, dropped whatever
       happens. The stack's own databases are never touched.
   - **What it runs:**
     - the generator;
     - the chain in bulk, with gold split into a step per table, so that `dim_employee` and
       `fct_jobboard_event` are each measured alone;
     - the ground-truth check.
   - **Each step's time and peak RSS:**
     - its processes, Python and the JVM, are sampled with `ps` every 0.5 s and summed;
     - `wait4`'s exact peak of the step's own process is the floor between samples.
   - **Each Spark step's driver heap**, from a G1 log written through `JAVA_TOOL_OPTIONS`:
     - its maximum;
     - the most it held after a young, mixed or full collection;
     - the most after a mixed or full one, which is close to the live data;
     - the number of full collections.
     - Remark and cleanup pauses are counted, but not as levels.
     - The driver's log is the one with the largest maximum heap. Spark-submit's launcher writes
       another, at 128 MiB.
   - **Refused if `config/pipeline` sets `spark.driver_memory`:** what it checks is the default
     1 GB heap.
   - **Output:** `report.md` and `report.json` beside the GC logs. The lake is deleted unless
     `--keep-lake` is given.
7. **Coverage:** `fail_under = 85` in `pyproject.toml`, so `make test` and CI's test job fail
   alike.

## Alternatives considered
- **One process for the whole chain, sharing a Spark session:** faster, since each JVM start
  costs 3 to 5 s. But it isn't what Airflow will run. A job's memory would include the jobs
  before it, and one job's leak could fail the next one.
- **Incremental runs day by day over a fresh backfill:** the same tables in the end (T3.3 tests
  that equality), but 365 runs at dev: hours, not minutes.
- **`--date` required, as SPEC writes it:** every local run would need the generator's last day
  typed in, and the lake already knows it.
- **Peak RSS from `wait4` alone:** exact, but blind to the JVM. **psutil:** a new dependency for
  what `ps` already gives.
- **Every pause as a heap level:** at dev, silver-hris read 919 MiB from a cleanup pause, but its
  collections never left more than 586 MiB.
- **Spark's own executor metrics (`JVMHeapMemory`):** heap in use, garbage included, sampled.
  What survives a collection is what tells whether a job fits.
- **Raising the driver's memory where a job comes close:** CLAUDE.md rules it out as a fix. The
  smoke reports, and a job near its limit becomes a task of its own.
- **The e2e test against the stack's databases:** it would replace a developer's data. Throwaway
  databases can't.

## Consequences
- **The dev smoke** (`smoke-dev-20261203T022844Z-535f71`: a 10-core Apple silicon Mac, seed 1602,
  2026-12-02):
  - every step passed in 4 min 40 s;
  - the gates: silver 29 of 29, gold 11 of 11, warehouse 1 of 1;
  - the ground truth: 9 checks passed, none failed, and HT3 isn't checked yet (T2.16);
  - every Spark step ran on the 1,024 MiB default heap without a full GC.

  | Step | Time | Peak RSS | After GC | After old GC |
  |---|--:|--:|--:|--:|
  | generate | 19.6 s | 267 MiB | | |
  | ingest-ats | 4.6 s | 602 MiB | 107 MiB | 105 MiB |
  | silver-scheduling | 23.9 s | 1,257 MiB | 398 MiB | 125 MiB |
  | silver-jobboard | 45.1 s | 1,656 MiB | 733 MiB | 537 MiB |
  | silver-ats | 8.8 s | 895 MiB | 142 MiB | 80 MiB |
  | silver-hris | 28.6 s | 1,601 MiB | 590 MiB | 579 MiB |
  | dq-silver | 25.8 s | 2,188 MiB | 472 MiB | 447 MiB |
  | gold-dim_employee | 10.6 s | 1,518 MiB | 430 MiB | 409 MiB |
  | gold-fct_jobboard_event | 21.8 s | 1,518 MiB | 608 MiB | 584 MiB |
  | the eight other gold tables | 5.2 to 11.1 s each | at most 1,302 MiB | at most 219 MiB | |
  | dq-gold | 11.0 s | 985 MiB | 98 MiB | 96 MiB |
  | load | 13.2 s | 530 MiB | | |
  | dq-warehouse | 8.3 s | 1,347 MiB | 91 MiB | |
  | metrics, ground-truth | 1.5 s | at most 120 MiB | | |

  - **Run to run, the levels move:** in the run before, silver-scheduling held 679 MiB after a
    collection and 397 MiB after a mixed one. So read them as "how far from 1 GB, and any full
    collection", not to the MiB.
  - **The tightest at dev** are silver-jobboard and fct_jobboard_event, with silver-hris about
    580 MiB after old collections. Full has about 13 times the job board events (22.2 M against
    1.77 M) and eight times the employees (25,000 against 3,000), over 18 months instead of 12:
    those jobs are the ones to watch in the full smoke.
- **`make pipeline PRESET=dev` on the stack** (same day, same seed):
  - the generator took 19 s (18 of 18 calibration targets);
  - the chain took 3 min 22 s, with gold as one step (34 s);
  - the ground truth matched the smoke's, and the warehouse gate copied its own result.
- **The screenshots** in `docs/img/` were retaken after that run. Every gate's latest result
  passes. The T2.12b drill's X-04 failure (`dev-wh-2`) stays in the list of failures, as history.
- **The full smoke** runs once at the end of Phase 2 (pace rule 5), after T2.16 adds HT3.
- **T3.2's DAG** runs the commands `steps()` lists, with Airflow's retries. `ingest_hris` and
  `publish_run_summary` join the chain then. (Amended by ADR-0046: a task per step through
  `run pipeline --step`; the two join in T3.2c.)
- **`e2e-tiny` is a required check.** Renaming the job means editing the ruleset in the same PR
  (RUNBOOK, Branch protection).
