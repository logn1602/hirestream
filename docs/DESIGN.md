# DESIGN: HireStream

Narrative design: what the system does, how it is built, and why each alternative lost.
Requirements live in `SPEC.md`; individual decisions in `decisions/`. Finalised in T6.2.

## Problem and scope
<!-- Halcyon's recruiting and mobility questions; what is out of scope (SPEC §0–§1). -->

## Architecture
<!-- Diagram (SPEC §2), data flow source → bronze → silver → gold → warehouse → dashboards. -->

## Local and cloud modes
Local vs cloud differences and how each is contained: [ADR-0003](decisions/0003-local-cloud-parity-gaps.md).
Jobs share one session factory and one lake IO layer, so the modes differ only in sizing and
endpoints. The settings results depend on are verified at startup: [ADR-0018](decisions/0018-spark-foundation.md).

## Key decisions
| Decision | Choice | Record |
|---|---|---|
| How decisions are recorded | ADRs | [ADR-0001](decisions/0001-record-architecture-decisions.md) |
| Spark runtime | EMR Serverless `emr-spark-8.1.0`, Spark 4.1.1 | [ADR-0002](decisions/0002-emr-serverless-release-and-runtime-pins.md) |
| Initial workforce | Steady state of the configured dynamics; 5–9 span tree; L8 leaders, L6+ managers | [ADR-0004](decisions/0004-initial-workforce-and-org-structure.md) |
| Workforce dynamics and HRIS export | One hazard per employee per day; heir/skip-level succession; every HRIS field change dated; end-of-day gzip CSV snapshots with late exports | [ADR-0005](decisions/0005-workforce-dynamics-and-hris-export.md) |
| Requisitions | Monthly headcount plan for growth; go-live pipeline; Pareto popularity capped at 200 (α 2.0 since ADR-0016: max ≈ 100× mean) | [ADR-0006](decisions/0006-requisitions.md) |
| Job-board traffic | Sessions sized from expected views; external, internal (HT3) and bot sessions; UUIDv4 ids from the seed; counting sink until T1.8 | [ADR-0007](decisions/0007-job-board-traffic.md) |
| ATS engine | Outcome drawn at stage entry (HT2); offers only while a seat is free (HT4); hires join the workforce; no-starts give seats back; ATS goes live empty | [ADR-0008](decisions/0008-ats-engine-and-hires.md) |
| ATS source database | Strict vendor schema (PK/FK/CHECK); atomic COPY load; payload sha256 in the manifest; fail fast before simulating | [ADR-0009](decisions/0009-ats-source-database.md) |
| Scheduling engine | Event-driven interviews; a trained 10% interview; compounding over-cap penalty; slowness spread over popularity; HT1 labelled by final weekly load | [ADR-0010](decisions/0010-scheduling-engine.md) |
| Scheduling schema v2 and timezone bug | Versions by event time (1.2.4 → 1.3.0 → 1.3.1 → 2.0.0); panels count and give feedback per panelist; one format per loop; the bug has its own random stream, so it changes bytes, never reality | [ADR-0011](decisions/0011-scheduling-schema-v2-and-timezone-bug.md) |
| Stream chaos, delivery, and bronze files | Chaos per delivered copy with fixed draws from its own stream (never touches the simulation); queue flushed one day behind; Firehose-style hourly parts with deterministic names, mtime = latest arrival | [ADR-0012](decisions/0012-stream-chaos-delivery-and-files.md) |
| Kinesis sink | PutRecords within 500 records / 5 MiB; resend only failed records with full-jitter backoff, then fail loudly; per-entity order may break only on a partial failure (silver orders by event time) | [ADR-0013](decisions/0013-kinesis-sink.md) |
| The live tail | A backfill can hold the window's last days back; `generate live-tail` replays the run without writing, checking every file against the manifest, then lands a simulated day at a time: its stream lines, the next day's HRIS file, and the next day's ATS changes in one transaction with their true times. Hold-back plus live tail writes what a full backfill writes; a day's ATS rows span about 37 hours of UTC, so the extract's overlap is 24 h, and the tail refuses a day that reaches it; `--sink kinesis` waits for Phase 4 | [ADR-0052](decisions/0052-live-tail.md) |
| Event contracts | 26 strict, self-contained JSON Schema 2020-12 files (closed objects, consts, enums, portable patterns); read with stdlib, validated in tests; the timezone-bug build must fail exactly where the bug is | [ADR-0014](decisions/0014-event-contracts.md) |
| Ground truth, calibration and the generation report | Truth from engine counters and the ATS's final state, never from bronze; UTC months; targets measured as the warehouse's metrics will be; ground truth hashed into the manifest, the report (runtime, memory) not; a miss warns | [ADR-0015](decisions/0015-ground-truth-and-generation-report.md) |
| Calibration tuning at dev | Five-seed sweep (`generate calibrate`); regular reqs get applications early and a funnel that needs fewer; evergreen ×7 so its hiring stays put; a faster pipeline with a realistic tail; HT4 at dev an explained miss (a power problem) | [ADR-0016](decisions/0016-calibration-tuning-at-dev.md) |
| Full-preset acceptance | Measured, not tuned: 22.9 M events, 18 of 18 targets, 1.3 GiB, 824–1,417 s by the process's clock (wall time counted VM stalls and sleep); the ATS loads 2.39 M rows in 51 s; contracts checked on the bytes in bronze; three full runs byte-identical | [ADR-0017](decisions/0017-full-preset-acceptance.md) |
| Spark foundation | One session factory with fixed, verified settings (UTC, ANSI, dynamic overwrite, micros Parquet timestamps) in both modes; lake IO through Hadoop's FileSystem with lake-relative keys and write-once state; `_run_id` / `_ingested_at` passed in, excluded from idempotency checks; an import guard for Spark code | [ADR-0018](decisions/0018-spark-foundation.md) |
| Stream silver and the bronze manifest | Rules (types, enums) read from the contracts; every rule checked, one reason per line by an explicit precedence; naive starts read in their zone (java.time DST policy), unknown zones quarantined, not fatal; earliest copy wins; write-once per-run manifest as the commit point; bulk = rebuild | [ADR-0019](decisions/0019-stream-silver-and-bronze-manifest.md) |
| Job board silver | Epoch milliseconds checked against the contracts' floor (seconds land in quarantine, nothing throws); the context flattened to columns; the five checks both stream sources need shared; `req_id` outside the quarantine set so COE-001 stays reproducible; bots kept for gold to flag | [ADR-0020](decisions/0020-jobboard-silver.md) |
| ATS incremental extract | One `REPEATABLE READ` snapshot for all five tables; COPY → CSV → Spark → Parquet with fixed schemas (no new dependency); watermark = the data's max `updated_at` with a 24 h overlap (ADR-0052: a live-tail day's rows reach 13.5 h back), `change_id` strict; a write-once record per extract is the commit point; reloaded sources detected by table oids and need `--full` | [ADR-0021](decisions/0021-ats-incremental-extract.md), [ADR-0052](decisions/0052-live-tail.md) |
| ATS silver and email hashing | Every run rebuilds the five tables from the current extract baseline: latest `updated_at` per key, ties to the later extract, stage changes' first copy; no quarantine, integrity is DQ's to report; `email_hash` is HMAC-SHA256 over one normalization, keyed by a salt the lake pins by fingerprint | [ADR-0022](decisions/0022-ats-silver-and-email-hashing.md) |
| HRIS silver | Each snapshot date rebuilt from its latest file revision (`_rN` supersedes, never conflicts); CSV rows checked explicitly, since Spark's parser hides bad ones; three new reason codes; no raw lines in quarantine; plan fixes, not more memory, made 14.3 M rows fit the default 1 GB heap | [ADR-0023](decisions/0023-hris-silver.md) |
| Versioned tables | A source's tables, quarantine and manifest written into a new version folder and published by replacing one pointer file (an atomic rename locally, one PUT on S3); the replaced version kept for rollback; every reader resolves the pointer; Iceberg rejected for now | [ADR-0024](decisions/0024-versioned-tables-and-a-pointer.md) |
| Gold dimension conventions | `xxhash64` surrogate keys, guarded before every publish (no nulls, no collisions, -1 only on the unknown member); an unknown member per dimension; gold versioned like silver, a pointer per table; `days_open` counts to the extract's watermark, the data's clock | [ADR-0025](decisions/0025-gold-dimension-conventions.md) |
| Employee history (SCD2) and movements | A change is a new `record_hash` (attributes as JSON); starts by a fold over each employee's changes; an inferred active version before a first sighting already terminated; incremental builds from the earliest rebuilt snapshot date, tested equal to full; movements classified first match wins, with `leave_start`, `leave_end` and `other` | [ADR-0026](decisions/0026-employee-history-and-movements.md) |
| Application pipeline | Accumulating snapshot: milestones from each stage's first entry, the start kept while hired; touched applications recomputed from their full history and merged into a new version, keeping a row's stamp unless its `row_hash` changed | [ADR-0027](decisions/0027-application-pipeline-snapshot.md) |
| Interview fact | A row per interview and interviewer; status from the newest lifecycle event; feedback missing after 7 days by the data's clock; weekly load against a soft cap the pipeline config holds equal to the generator's; rebuilt in full | [ADR-0028](decisions/0028-interview-fact.md) |
| Job board fact and bot rules | Bot rules per visitor-day in SPEC's order (known agents include scraping frameworks and HTTP libraries); point-in-time employee keys; partitioned by date and rebuilt in place for the dates silver touched; ground truth names the bots | [ADR-0029](decisions/0029-jobboard-fact-and-bot-rules.md) |
| Data quality framework | Checks declared in YAML and validated on load; eleven check types in Spark SQL; a gate per layer that exits 1 on a blocking failure (the circuit breaker); results append-only per attempt; console and Slack alerts linking the RUNBOOK | [ADR-0030](decisions/0030-data-quality-framework.md) |
| The checks of a run | Run records read as tables; a check of a run judges the silver runs sharing the gate's run id; X-01 compares the record with the rows found by `_run_id`, since silver's own sum can't fail; a `reconciliation` type | [ADR-0031](decisions/0031-checks-of-a-run.md) |
| Warehouse load | pyarrow over gold's live versions into `COPY`, no Spark; change detection by file fingerprints; merge, reload by date, or replace; rows and per-column checksums verified inside each table's transaction, so a mismatch rolls back | [ADR-0032](decisions/0032-warehouse-load.md) |
| Warehouse gate | X-04 counts the warehouse on the CLI side and hands the counts to the gate as a table; every DQ attempt copied into `ops.dq_results` once | [ADR-0033](decisions/0033-warehouse-gate.md) |
| Metrics views | One plain view per metric in portable SQL; rows for percentile metrics (a percentile can't be summed), counts per cut for ratios (taken last); definitions shared with the generator's calibration | [ADR-0034](decisions/0034-metrics-views.md) |
| Mobility, funnel, health and ground truth | M09 to M11; `check-ground-truth` holds the warehouse to the run's truth: ATS counts and the job board exactly, interviews within the injected loss, hidden truths graded against what the data held | [ADR-0035](decisions/0035-mobility-funnel-health-and-ground-truth.md) |
| Metabase dashboards | A stdlib bootstrap over the pinned REST API that owns its collection (matches by name, archives what it no longer defines); periods end at the data's as-of, never the wall clock | [ADR-0036](decisions/0036-metabase-dashboards.md) |
| The pipeline, end to end, and the smoke run | `run pipeline`: a process per step under one run id, stopping at the first failure, with a bulk mode for a fresh backfill; `e2e-tiny` required on main; a smoke run that measures every job's time, RSS and G1 heap on the default 1 GB | [ADR-0037](decisions/0037-pipeline-e2e-and-smoke.md) |
| Role starts and HT3 | `dim_employee.role_start_date` (a role is team, role family and level) carried by the SCD2 fold; HT3 graded from the job board fact's point-in-time keys | [ADR-0038](decisions/0038-role-start-and-ht3.md) |
| The pipeline at full | A `unique` check shuffles by its keys before it groups, and `dim_employee` compares each employee's rows in one task per snapshot file, so every job fits the default 1 GB heap at full | [ADR-0039](decisions/0039-pipeline-at-full.md) |
| One acceptance per candidate | Accepting an offer ends the candidate's other open applications: an offer they hold is declined, the rest are withdrawn, with no random draw | [ADR-0040](decisions/0040-one-acceptance-per-candidate.md) |
| Movements a snapshot may not show | Ground truth v5 lists each transfer or promotion without a transition of its own, with the reason and the day gold dates it; `workforce` is bounded by them and names each one gold missed | [ADR-0041](decisions/0041-movements-a-snapshot-may-not-show.md) |
| X-02's grace period | X-02 judges external hires two weeks after the start, past the ATS's longest no-start correction (10 days); SPEC §12.2 amended | [ADR-0042](decisions/0042-x02-waits-two-weeks.md) |
| X-03's grace period | X-03 waits the same two weeks, which also covers a move exported up to 14 days late | [ADR-0043](decisions/0043-x03-waits-two-weeks.md) |
| S-SCH-02 on a quiet day | A reconciliation's `min_left_to_fail`: S-SCH-02 fails past 1% only from 3 quarantined lines up and warns below, so one stray line on a quiet day doesn't stop a daily run; SPEC §12.2 amended | [ADR-0045](decisions/0045-s-sch-02-quiet-day.md) |
| The run's summary, a teardown | Every run publishes its steps' states, silver counts and quarantine by reason, and its gates' latest results into `ops.pipeline_runs` and three tables beside it, and alerts once if it failed; in Airflow a teardown task, so it runs after a failure without turning the run green; it copies the DQ attempts a failed run never loaded; M11's quarantine rate by reason reads it | [ADR-0048](decisions/0048-run-summary.md) |
| HRIS landing, a check | The export is already in bronze, so landing copies nothing: it checks the latest revision for the day (non-empty, gzip to the end, a header naming the required columns) and stops the day before silver if silver couldn't read it; a day with no file passes for S-HR-01's warning, and a short file for S-HR-02 | [ADR-0047](decisions/0047-hris-landing-check.md) |
| The daily DAG, per simulated day | `hirestream_daily` has no schedule and runs the simulated day of its logical date, a task per step of `run pipeline --step`; one run id per DAG run, kept by a clear, so a rerun skips finished silver and gold runs and checks again; e2e-tiny reruns the day and expects no table to change | [ADR-0046](decisions/0046-daily-dag-per-simulated-day.md) |
| Airflow beside the stack | The official 3.4.0 image with a pinned Temurin 17 JRE and hirestream in a virtualenv of its own; a second compose file joins the stack's project; LocalExecutor, two tasks at a time; DAGs are BashOperators over the CLI; `hirestream doctor` and a check DAG prove the image | [ADR-0044](decisions/0044-airflow-beside-the-stack.md) |

## Alternatives considered (T6.2)
- Kinesis vs MSK vs self-managed Kafka
- Micro-batch vs Structured Streaming
- Redshift vs Athena + Iceberg
- CDK vs Terraform
- Custom DQ vs Deequ / Glue Data Quality
- Airflow vs Step Functions
- Snapshot-based SCD2 vs CDC

## Limitations and next steps
