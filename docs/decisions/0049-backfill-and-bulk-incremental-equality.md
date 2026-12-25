# ADR-0049: hirestream_backfill builds in bulk what the daily runs build day by day

- **Status:** Accepted
- **Date:** 2026-12-04
- **Task:** T3.3
- **Clarifies:** SPEC §15 ("`hirestream_backfill` (manual): bulk mode over a date range")
- **Amends:** ADR-0046 (`hirestream_daily`'s `mode` param), ADR-0023 (which files an
  incremental HRIS run takes)

## Context
- **SPEC §15:** `hirestream_backfill` (manual) runs "bulk mode over a date range" and "must
  produce the same tables as day-by-day incremental runs (tested at `tiny`)". SPEC §20 lists
  "bulk vs incremental equality at `tiny`" with the idempotency tests.
- **ADR-0046:** `hirestream_daily` runs the chain for the simulated day of its logical date. Its
  `mode` param took `bulk` for a freshly generated lake's first run, so the bulk path had no DAG
  of its own.
- **A bulk run reads everything bronze holds** (SPEC §8, "full listing in bulk mode"): a stream's
  every hour prefix, every HRIS file, and a new ATS baseline. An incremental stream run lists the
  48 hours before its as-of.
- **A backfilled lake's bronze ends after its window.** Late deliveries (SPEC §6.8: 0.3% arrive
  1 to 7 days late) land in later hour prefixes: tiny's window ends on 2025-03-31 and its bronze on
  2025-04-05, dev's on 2025-12-31 and 2026-01-07. `metrics check-ground-truth` counts every
  stream event exactly, late ones included.
- **An incremental HRIS run took every new file, whatever its date** (ADR-0023). On a backfilled
  lake, which holds every snapshot of its window, the daily run for the window's first day read
  all 90 of tiny's snapshot dates. Every later day found nothing new, so `dim_employee`'s
  incremental fold was never exercised day by day.
- **The ATS is a database at its final state.** A backfill loads it once, so every extract of a
  replay reads the window's last state: the first takes everything, the later ones the overlap
  hour (ADR-0021).
- **What already compares the two modes:** each silver source (stream, ATS and HRIS) has a test
  that its incremental runs equal one bulk run, and gold has one for `dim_employee`, the pipeline
  fact and the job board fact. None runs the whole chain over a real lake, day after day.
- **Cost, measured:** at tiny, one day's lake-writing steps in one Spark session took 9.7 s on
  2025-01-01 and 23.4 s on 2025-03-31. Gold rebuilds its dimensions, `fct_interview` and the
  movements in full every run, and ATS silver rebuilds from a baseline that gains an extract a
  day, so each day costs more than the one before. Through `run pipeline`, each step starts its
  own JVM.

## Decision
1. **`hirestream_backfill` is the bulk DAG; `hirestream_daily` is incremental only.**
   - The two run the same chain, built by `day_chain` in `hirestream_common`: a task per step of
     `hirestream run pipeline --step`, the summary as the teardown (ADR-0048). The backfill's run
     id is `backfill-<day>-<8 hex>`.
   - `hirestream_daily` loses its `mode` param. A freshly generated lake is built by
     `make airflow-backfill DATE=<sim_end>`, and daily runs carry on from there. A daily run can
     also start on an empty lake: its first extract is a full one, and each source's first run
     publishes its first version.
2. **"Over a date range" means up to the run's day.** The backfill's logical date is the range's
   last day, the day its gates judge. A bulk rebuild reads everything bronze holds, so the range
   starts at the lake's first day; a later start would drop the history before it.
3. **The guarantee:** the backfill's tables equal those of `hirestream_daily` run for every day
   from the lake's first to the last day bronze holds, once every object has been read. Before
   that, the daily runs have not yet read the late deliveries that the bulk run has.
4. **An incremental HRIS run takes only the snapshot dates before its as-of.** A snapshot is taken
   at the end of its day, so a file for a later date can't have landed by then. This bounds HRIS
   as the 48-hour listing window bounds a stream. A bulk run still reads every date, as a stream's
   bulk run reads every hour.
5. **The test (`tests/e2e/test_equality.py`, `make equality`):**
   - the generator writes a tiny lake and loads a throwaway ATS database, and the lake is copied;
   - one copy is built in bulk for 2025-03-31, the other incrementally for each day from
     2025-01-01 to the last day bronze holds;
   - each run takes the steps of `pipeline.steps()` that write the lake (the extract, the HRIS
     landing check, the four silver sources and gold), each step's own CLI command run in the
     test's process through Typer's runner, so every run shares one Spark session;
   - every silver, quarantine and gold table must have the same fingerprint, without the lineage
     columns and `fct_application_pipeline._updated_run_id`, which say where and when a row was
     read and which run wrote it.
6. **CI:** `equality-tiny` runs the test, with a Postgres service, when what builds the lake
   changed (the transforms, the extract, the generator, the CLI, the chain, the contracts, the
   generator's and the pipeline's config, the test). Otherwise it passes after its first step, so
   it always reports. The `airflow` job runs `hirestream_backfill` (then clears it) where it ran
   `hirestream_daily` in bulk.

## Alternatives considered
- **Bulk bounded by its as-of** (only the hour prefixes before it): the bulk run for a range's
  last day would equal the daily runs up to that day, with no tail. But the backfill for `sim_end`
  would miss the late deliveries, so `check-ground-truth`'s exact stream counts would fail.
  Making the default day the last day bronze holds instead would put the gates on a day with
  almost no data and no HRIS snapshot: S-JB-06's volume check would report an error and S-HR-01
  would warn on every backfill.
- **A backfill with a real start date** (rewrite only the partitions in the range): a bulk run
  rebuilds a table from scratch, so a range that doesn't start at the lake's first day needs a
  partial rebuild, a third code path, with its own equality to prove.
- **The backfill as Airflow's own backfill of `hirestream_daily`** (a run per day): that is the
  day-by-day side, 95 runs at tiny and 372 at dev; SPEC asks for bulk.
- **Keeping `mode` on `hirestream_daily` beside the new DAG:** two ways to run the same bulk
  chain, and a daily run that can quietly rebuild everything.
- **The replay through `hirestream run pipeline`:** what Airflow runs, but six JVMs start for
  each day's lake-writing steps; at 3 to 5 s each (ADR-0037), that adds 30 to 45 minutes at
  tiny. The e2e test
  already runs every step as its own process, and the in-image tests check that the DAGs run
  `pipeline.steps()`'s commands.
- **The gates and the load in every replayed day:** they write no table, and they would add
  three gates and a load to each of 95 runs. The e2e test runs them after a bulk run and
  after a daily run.
- **A replay every other day** (the 48-hour window still covers every hour): half the runs, but
  not the daily DAG's sequence.
- **The test in `make test` or `e2e-tiny`:** at about 26 minutes it would break the
  test job's 25-minute budget and e2e's 10 (SPEC §17).

## Consequences
- **Amended by ADR-0050 (2026-12-04):** decision 6's job moved to `.github/workflows/equality.yml`
  and no longer runs on pull requests: on a push to main that changes what builds the lake (a
  workflow-level `paths` filter), nightly and on `workflow_dispatch`. It stays out of the required
  checks, and a failed run on main is the next task. Its first run on main took about 62
  minutes on a slower runner and hit the 60 below, which GitHub reports as cancelled, so the
  step now stops itself after 90 minutes, as a failure.
- **Measured on the laptop** (tiny, seed 1602, a 10-core Apple silicon Mac): the test passed,
  every silver, quarantine and gold table the same. The bulk build took 32 s and the 95 daily
  runs (2025-01-01 to 2025-04-05) 1,535 s: 9.7 s on the first day, 13.7 s on 2025-01-31, 19.1 s
  on 2025-02-28, 23.4 s on 2025-03-31, at most 27.9 s. The test took 26 min 16 s.
- **Gold's share, profiled on the replayed lake's last day** (12.3 s): the pipeline fact 3.5 s,
  the job board fact 3.4 s, `dim_employee` 1.9 s, and four reads of `state/touched_partitions`
  (one per source) about 0.85 s each, which grow with every run. Reading that folder once per
  run is left for later (PROGRESS).
- **Measured in CI** (`equality-tiny`, ubuntu-latest, this PR): the bulk build took 76 s and the
  95 daily runs 2,450 s, 17.7 s on the first day and 35.7 s on 2025-03-31; the test passed in 42
  min 18 s and the job took 43 min. Its timeout is 60 minutes, about 40% above that, as the test
  job's 25 sits above its 10 to 15.
- **What the replay found:** the HRIS bound of decision 4. Before it, a prototype of the same
  replay already found the tables equal, but only because the first daily run had read every
  snapshot; with it, `dim_employee` is folded one day at a time and the tables are still equal.
  No transform needed a fix.
- **The daily DAG on a backfilled lake now matches the live tail:** each daily run reads only the
  HRIS snapshots up to its day, as T3.4's live tail will deliver them.
- **`equality-tiny` is not a required check yet:** a separate decision, as `airflow` was (T3.2). It
  always reports, so making it required later needs only `.github/rulesets/main.json`.
- **PRs that change the transforms take longer in CI:** `equality-tiny` is the slowest job.

## References
- SPEC §6.8, §8, §15, §17, §20; ADR-0019, ADR-0021, ADR-0023, ADR-0024, ADR-0026, ADR-0037,
  ADR-0046, ADR-0048.
