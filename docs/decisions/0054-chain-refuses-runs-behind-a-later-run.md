# ADR-0054: The daily chain refuses to run behind a later run

- **Status:** Accepted
- **Date:** 2026-12-06
- **Task:** T3.7
- **Amends:** ADR-0046 decision 4 (a run's id is kept by its retries and clears, but the run may
  only run again while it is the latest)

## Context
- **T3.6's drill (2026-12-06)** cleared an earlier day's run after the next day's had run.
  - ATS silver rebuilds into a new version that holds only its own run's record (ADR-0022,
    ADR-0024), so the cleared run, its id kept by the clear (ADR-0046), found no record of
    itself in the live version and didn't skip.
  - It emptied its own old version, which was being kept for a rollback, rebuilt the tables,
    and published them under its name over the later run's.
  - Then it failed with `FileExistsError` on its touched file, which is write-once (ADR-0019).
- **Without that error it would have been worse.** With nothing new in the source, the rebuild
  touches the same dates and the write-once file accepts the same content. The rerun would then
  go on through the gates, gold and the load, and publish an earlier day after a later one.
- **The same path opens on one day.** The RUNBOOK publishes a correction sooner by running the
  latest day again under a new run id (T3.6). Clearing that day's first run afterwards rebuilds
  ATS silver behind the rerun, just like the earlier day.
- **A new run for an earlier day** would publish older data over newer. Its gates would judge
  the earlier day while the tables hold later data, and `ops.pipeline_runs` would show a day
  finishing after the one that follows it.
- **The lake and Airflow:**
  - `generate backfill --overwrite` replaces the generated prefixes and `_runs/` and keeps
    `state/`, silver and gold;
  - a lake holds exactly one generator run (`pipeline.window_end`);
  - each step of the chain is a process of its own, and `run pipeline` starts them, one per
    Airflow task with `--step`;
  - `max_active_runs=1`, 2 retries with exponential backoff, and a cleared task's tries are
    numbered after its earlier ones (T3.6).
- **Shubh's call (2026-12-06):** the daily chain refuses to rerun a day older than the latest
  run, checked before any write, so nothing is published under the wrong run, with a test that
  reproduces the `FileExistsError` path and shows nothing is written. Rejected: ATS silver
  recognising a finished run by its touched file.

## Decision
1. **A run register** (`hirestream.chain_runs`): `state/chain_runs/<generator run>/<run id>.json`,
   holding the run's id, day, mode and the time it registered.
   - It is kept per generator run, so a regenerated lake starts with an empty register.
   - A run registers once, when its first step is admitted.
2. **The rules:**
   - **a registered run** may run again only while it is the latest, with no run registered
     after it: a retry, or a clear of the latest run;
   - **a new run** may start only for the latest registered day or a later one, so the latest
     day again under a new run id is allowed;
   - **a run id names one day:** the same id for another day is refused.

   A new run's day is never before the latest, so registration order is also day order. The
   first rule therefore also covers the same-day case.
3. **Where it is checked:**
   - `run pipeline` admits the run before any step runs: once for the whole chain, or before
     the one `--step` an Airflow task runs;
   - `run summary` checks without registering, before it connects to the warehouse.
4. **A refused step writes nothing.** The check only reads, and the step's process never starts.
   It exits 1, naming the later run and the way forward: the next run reads what has changed,
   or the latest day can run again under a new run id.
5. **A refused run's summary publishes nothing,** so `ops.pipeline_runs` keeps the summary of
   what the run did write. It alerts once (`RUN REFUSED`) and exits 0, so the teardown's
   retries don't alert again.
6. **Plain files, no Spark:** admitting a step mustn't start a JVM.
   - Records are written to a hidden temp file and renamed into place, so a reader sees all of
     a record or none of it.
   - Only the steps of one run can race to register it, and each writes the same record but
     for its time.
   - The register needs a local lake, as the load and the summary do. Anything else fails
     closed until Phase 4 keeps it in S3 with conditional writes (ADR-0064 does).
7. **Tests:**
   - **Unit** (`tests/unit/test_chain_runs.py`, the CLI tests): each rule, nothing written on a
     refusal, one register per generator run, and the summary's refusal never connecting to
     the warehouse.
   - **Integration** (`tests/integration/test_rerun_refused.py`, tiny's real ATS through the
     live tail): r0 builds ATS silver in bulk, then r1 and r2 each extract a landed day and
     rebuild it.
     - Then r1 runs again: every step of the chain, its summary, the whole chain and a new run
       id for its day are all refused.
     - Every file of the lake and every row of the warehouse's ops tables is unchanged.
     - Last, the same rerun outside the chain publishes under r1 and fails with
       `FileExistsError` on `state/touched_partitions/r1/ats.json`.

## Alternatives considered
- **ATS silver recognising a finished run by its touched file:** this fixes the one symptom.
  Gold, the gates and the load would still run an earlier day after a later one had published.
- **Comparing days alone** (refuse a day before the latest): this misses clearing the latest
  day's first run after a rerun under a new id, which takes T3.6's path just the same.
- **Finding the latest run in existing records** (touched files, DQ attempts,
  `ops.pipeline_runs`): no record is written by every run before its first write. A run that
  fails at the extract leaves no silver record, and the summary is written last, in the
  warehouse.
- **The check in the DAG:** Airflow's Python can't import the package (ADR-0044), and a local
  `run pipeline` would go unchecked.
- **A refusal that skips (BashOperator's exit 99) instead of failing:** it would skip the
  retries, but a run whose tasks all skip ends `success`.
- **The register in the warehouse:** the steps before the load don't need the warehouse, and
  the writes the register protects go to the lake.
- **Letting a refused run's summary publish:** it would replace the run's first summary, which
  describes what that run published, with an attempt that did nothing.

## Consequences
- **A rerun is safe only for the latest run, and now that is enforced.**
  - A retry or a clear of the latest run behaves as before.
  - A clear of anything earlier is refused, including one failed task of an earlier run.
  - The way forward is the next run, or the latest day under a new run id: from Airflow since
    T3.8, `make airflow-daily DATE=<latest day> RERUN=1` (ADR-0055).
- **A refused clear in Airflow still retries each task,** as every task does (SPEC §15).
  - The run ends failed once the retries are spent, and the teardown alerts then.
  - The first try's log shows the refusal within seconds. Marking the run failed in the UI
    stops it sooner.
  - **Measured (T3.8),** through a local scheduler at tiny: a new run for an earlier day ended
    failed in 278 s, and a clear of the backfill's run, whose tasks had run once, in 600 s. Each
    sent one `RUN REFUSED` alert, and `ops.pipeline_runs` and the register were as before.
- **On an existing lake the register starts empty.** Runs from before T3.7 aren't in it, so a
  clear of one of those is judged as a new run.
- **`run pipeline` now needs** the pipeline config and a lake with one generator run, even with
  `--date`.
- **Out-of-order runs:** if Airflow ever started a later day's run first, the earlier day would
  be refused. The later run reads what it would have read: stream silver lists 48 hours by
  arrival, HRIS takes the dates before its as-of, and the ATS extract goes by watermark.
- **Two runs of the chain at once are still unsupported.** The register orders them by
  registration, so the first one's later steps would be refused.
- **Phase 4:** an S3 lake needs the register kept with S3's conditional writes (T4.3).

## References
- SPEC §15; ADR-0019, ADR-0022, ADR-0024, ADR-0044, ADR-0046, ADR-0048; RUNBOOK "Drills"
  (`hris_partial_file`).
