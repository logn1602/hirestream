# PROGRESS: HireStream

**Current phase:** 2 · **Next task:** T2.7 · **Last updated:** 2026-12-01 (parallel tests)

How this works: Claude Code takes the first unchecked task (or the one Shubh names), follows `CLAUDE.md`, and ticks the box inside that task's own PR. Branches are `<type>/<task-id>-<slug>`. `§N` refers to `docs/SPEC.md`.

## Phase 0: Bootstrap (local, free)
- [x] **T0.1 Repo bootstrap** (§4): Commit the kit as-is plus LICENSE (MIT), a README stub, `pyproject.toml` (uv, Python 3.11), `src/hirestream/__init__.py`, `tests/`, and a Makefile skeleton. Create `logn1602/hirestream` (public) with `gh repo create logn1602/hirestream --public --source . --remote origin --push` **after approval**. The only task allowed to commit to `main` directly. Commit: `chore(repo): bootstrap repository`.
- [x] **T0.2 Dev tooling + CI** (§17, §20): ruff, mypy, pytest + coverage (report only for now), pre-commit (ruff, ruff-format, mypy, gitleaks, check-yaml, end-of-file-fixer, trailing-whitespace, check-added-large-files ≤ 1 MB), Make targets, `ci.yml` with lint, test, secrets. Branch `ci/t0.2-tooling`.
- [x] **T0.3 Local stack** (§2.1, §5): `docker/docker-compose.yml` with `ats-db`, `warehouse-db` (Postgres 16), `metabase`; healthchecks; `.env.example`; `make up` / `make down`. Branch `build/t0.3-local-stack`.
- [x] **T0.4 ADRs** (§3): ADR-0001 record architecture decisions; ADR-0002 EMR Serverless release + Spark, Python, Java pins (verify `emr-spark-8.0.0` vs `emr-7.13.0` in current AWS docs; pin local pyspark exactly); ADR-0003 local/cloud parity gaps. Branch `docs/t0.4-adrs`.
- [x] **T0.5 Doc skeletons** (§21): DESIGN, DATA_MODEL, METRICS, DQ, TUNING, COST, RUNBOOK, NOTES, TALKING_POINTS, `coe/TEMPLATE.md`, `decisions/TEMPLATE.md`. Branch `docs/t0.5-doc-skeletons`.
- [x] **T0.6 Protect main** (§17): Propose the ruleset; apply it via `gh api` only after approval (or give Shubh the UI steps).

Exit: CI green on main; `make up` healthy; ADR-0002 merged.

## Phase 1: Generator (§6, §7)
- [x] **T1.1** Config models, preset loading, fraction → date calendar, SeedSequence plumbing, `hirestream generate` skeleton, run manifest.
- [x] **T1.2** World builder: orgs, teams, locations, managers, initial employees (seeded Faker, `.example` domains).
- [x] **T1.3** Workforce dynamics + HRIS snapshot sink + HRIS chaos.
- [x] **T1.4** Requisition lifecycle, popularity, evergreen seats.
- [x] **T1.5** Job-board traffic, vectorized: external, internal (HT3), bots, seasonality, diurnal curves.
- [x] **T1.6** ATS engine + source DDL (`sql/ats_source/`) + PostgresSink: stages, channels (HT2), offers (HT4), req-closure rejections, no-starts, reapplies. Split (ADR-0008): T1.6a engine; T1.6b DDL + PostgresSink + CI Postgres (ADR-0009).
- [x] **T1.7** Scheduling engine: phone screens, loops, interviewer selection with load, reschedules / cancels / no-shows, feedback latency (HT1), v2 panels. Split (ADR-0010, ADR-0011):
  - [x] **T1.7a** engine, interviewer selection, disruptions, feedback + HT1, v1 events, ATS integration
  - [x] **T1.7b** schema v2 panels (`interviewer_ids`, `interview_format`) + producer `1.3.0` timezone bug
- [x] **T1.8** Chaos layer + delivery queue + FileSink + KinesisSink (moto tests, including partial failures). Split (ADR-0012, ADR-0013):
  - [x] **T1.8a** chaos layer, delivery queue, FileSink, wiring into backfill
  - [x] **T1.8b** KinesisSink (boto3; moto tests including partial failures)
- [x] **T1.9** JSON Schema contracts for every event type and version + contract tests.
- [x] **T1.10** Ground truth + generation report + calibration; tune parameters to targets at `dev` (ADR for any parameter change). Split (ADR-0015):
  - [x] **T1.10a** ground truth, calibration measurement, generation report (no simulated number moves)
  - [x] **T1.10b** tune parameters to the targets at `dev`, checked over five seeds (ADR for every parameter change). ADR-0016: 17 of 18 on every seed; HT4 at dev an explained miss
- [x] **T1.11** Performance pass at `full`: ≥ 10 M stream events, memory-bounded; record runtime and peak RSS; check calibration at `full`. ADR-0017: 22.9 M events, 18 of 18, 824–1,417 s, 1.3 GiB, no changes needed; the ATS loads into Postgres in 51 s (2.39 M rows).

Exit: determinism test green; calibration in range at dev and full; `full` ≥ 10 M events.

## Phase 2: Batch pipeline MVP, local (§8 to §14) → v0.1.0
- [x] **T2.1** Spark foundation: session factory (local / EMR), lake IO, common utilities, shared test fixture. ADR-0018: verified pipeline settings in both modes, Hadoop-FileSystem lake IO with lake-relative keys, run-scoped lineage, Spark import guard.
- [x] **T2.2** Bronze manifest + `silver.scheduling_events` (timezone resolution, v1/v2, dedupe, quarantine, touched partitions). Split (ADR-0019):
  - [x] **T2.2a** the transform: rules from the contracts, one reason per line, timezone resolution, v1/v2 unification, dedupe within a batch; reconciled with tiny's ground truth
  - [x] **T2.2b** bronze manifest, incremental and bulk runs, merge and writes, touched partitions, `hirestream run silver --source scheduling`, `list_files` via `binaryFile`; incremental = bulk, crash retries add nothing twice
- [x] **T2.3** `silver.jobboard_events`.
- [x] **T2.4** ATS incremental extract (watermarks, overlap, change_id) + ATS silver tables. Split (ADR-0021):
  - [x] **T2.4a** the extract: one snapshot for all five tables, COPY → Parquet, watermarks from the data with the 1 h overlap, `change_id` strict, a write-once record per extract as the commit point, reloaded sources need `--full`, `hirestream ingest ats`
  - [x] **T2.4b** ATS silver: the five tables merged by primary key from the current baseline, PII dropped and hashed, `run silver --source ats` (ADR-0022: rebuilt from the baseline each run, HMAC email hashes, one salt per lake)
- [x] **T2.5** `silver.hris_snapshots` (alias map, dedupe, typing). ADR-0023: each snapshot date rebuilt from its latest revision (`_rN` supersedes, never conflicts), explicit MALFORMED_ROW check, three HRIS reason codes, no raw lines in quarantine, `run silver --source hris`; full 14.3 M rows = ground truth in 163 s on a 1 GB heap.
- [x] **T2.6** `dim_date`, `dim_source_channel`, `dim_requisition`, `dim_candidate`. ADR-0025: xxhash64 keys and an unknown member `-1` (text "unknown", ids null), a key guard before every publish, versioned gold tables with a pointer per table, full rebuilds, `days_open` as of the data's newest change (the extract's watermark, so re-extracting the same data gives the same gold), `run gold`; dev: 405 requisitions and 36,726 candidates (each with its unknown member) in 5.5 s.
- [ ] **T2.7** `dim_employee` SCD2 (full + incremental, equality test) + `fct_employee_movement`.
- [ ] **T2.8** `fct_application_pipeline` (accumulating snapshot, touched-application recompute, MERGE semantics).
- [ ] **T2.9** `fct_interview` (grain, point-in-time interviewer key, weekly load, SLA flags).
- [ ] **T2.10** `fct_jobboard_event` + bot rules + `agg_jobboard_req_daily`.
- [ ] **T2.11** DQ framework + Phase 2 catalog (§12.2) + `ops.dq_results` + circuit breaker + alert sinks.
- [ ] **T2.12** Postgres warehouse DDL + loader (staging, MERGE / delete-insert, verification, ANALYZE) + ops tables.
  - Also: read every table through its live version (`versions.live_key`) and point pyarrow at that version's folder, never the table's root, which Spark and pyarrow both read as empty (ADR-0024). pyarrow moves from a dev dependency to a runtime one.
- [ ] **T2.13** Metrics SQL M01–M11 + `metrics` views + ground-truth checks (§13.2).
- [ ] **T2.14** Metabase bootstrap: WBR and Pipeline Health dashboards; screenshots in `docs/img/`.
- [ ] **T2.15** `make e2e` (tiny) in CI + `make pipeline PRESET=dev`; enforce the 85% coverage gate; add `e2e-tiny` to required checks (ask first); README quickstart.
  - Also a `make smoke PRESET=dev` target that runs every silver job on Spark's default 1 GB heap. In T2.5 the tests passed while the real HRIS runs at dev and full ran out of memory (ADR-0023); tests on small inputs can't catch that.

Exit: dev end-to-end clean; CI e2e green; ground truth reconciles. Ask Shubh before tagging **v0.1.0**.

## Phase 3: Orchestration and incremental processing (§15) → v0.2.0
- [ ] **T3.1** Airflow in compose (JRE 17 + pinned pyspark + wheel); thin DAG helpers.
- [ ] **T3.2** `hirestream_daily` DAG with gates + idempotency test (rerun → identical outputs).
- [ ] **T3.3** `hirestream_backfill` + bulk-vs-incremental equality test at `tiny`.
- [ ] **T3.4** Generator live-tail + `hirestream_live_tail` DAG.
- [ ] **T3.5** Drill `late_burst`: corrections reach gold and the warehouse; RUNBOOK entry.
- [ ] **T3.6** Drill `hris_partial_file`: the circuit breaker blocks publishing; RUNBOOK entry.

Exit: 14 consecutive simulated days through Airflow with no manual steps.

## Phase 4: AWS (§16, §17) → v0.3.0 · costs money, so every cloud step needs explicit approval
- [ ] **T4.1** CDK app + six stacks; `cdk synth` job in CI (no credentials, no lookups); add `infra` to required checks (ask first).
- [ ] **T4.2** Cost guardrails (budget, Redshift usage limit, EMR caps ≤ account vCPU quota (ADR-0003 G9) + auto-stop, lifecycle rules, tags) + COST.md estimate, all before any deploy.
- [ ] **T4.3** Spark packaging (`requirements-spark.txt`, zip) + `hirestream cloud submit` for EMR Serverless.
  - Also: check whether S3A supports S3's conditional writes (`If-Match`, `If-None-Match`) for the version pointer. If it doesn't, publish the pointer through the AWS SDK, with `If-Match` on the current pointer's ETag (`If-None-Match: *` for a source's first), so publishing is a real compare-and-swap instead of check-then-replace (ADR-0024).
- [ ] **T4.4** Redshift baseline DDL + Data API loader (`hirestream cloud load`) + verification.
- [ ] **T4.5** `deploy.yml` / `destroy.yml` (OIDC, environment approval) + RUNBOOK cloud section.
- [ ] **T4.6** Cloud demo run with Shubh present: deploy → full backfill to S3 → EMR silver/gold → Redshift → DQ → metrics sanity → live-tail through Kinesis / Firehose → micro-batch → destroy → verify nothing tagged remains → log actual cost the next day. Check every parity gap G1–G12 in ADR-0003.

Exit: reproducible cloud run from a clean deploy; costs logged; everything destroyed.

## Phase 5: Tuning and COE (§18, §19) → v0.4.0
- [ ] **T5.1** Benchmark harness + suite + results → TUNING.md.
- [ ] **T5.2** Postgres baseline + E4, E5, E6.
- [ ] **T5.3** Redshift baseline + E1–E3 in one bounded cloud session (estimate first).
- [ ] **T5.4** Spark E7–E9.
- [ ] **T5.5** COE-001 `silent_schema_break`: impact → write-up → action items (S-JB-03, drift check, contract test) → backfill → verify.

Exit: ≥ 4 measured experiments; COE-001 closed with merged action items.

## Phase 6: Polish (§21, §23) → v1.0.0
- [ ] **T6.1** README final (real numbers, diagram, screenshots, quickstart, limitations, next steps).
- [ ] **T6.2** DESIGN.md final, with the alternatives: Kinesis vs MSK vs self-managed Kafka; micro-batch vs Structured Streaming; Redshift vs Athena + Iceberg; CDK vs Terraform; custom DQ vs Deequ / Glue Data Quality; Airflow vs Step Functions; snapshot-based SCD2 vs CDC.
- [ ] **T6.3** TALKING_POINTS.md final + Leadership Principles story map.
- [ ] **T6.4** Optional stretch (at most two, ask first).
- [ ] **T6.5** Release v1.0.0 with notes; propose a Featured Work row for the `logn1602/logn1602` profile README (edit that repo only after approval).

## Session log
| Date | Task | PR | Outcome |
|---|---|---|---|
| 2026-09-22 | T0.1 | direct to main (bootstrap) | Kit committed with LICENSE, README stub, uv/Python 3.11 skeleton, Makefile skeleton |
| 2026-09-22 | T0.2 | ci/t0.2-tooling | ruff, strict mypy, pytest + coverage (report only), pre-commit, `ci.yml` (lint, test, secrets) |
| 2026-09-23 | T0.3 | build/t0.3-local-stack | Compose stack (Postgres 16.15 ×2 on 15432/15433, Metabase v0.63.18.1 on 3000), healthchecks, `make up/down/ps`, CI `stack` job |
| 2026-09-23 | T0.4 | [#3](https://github.com/logn1602/hirestream/pull/3) | ADR-0001 (ADR format), ADR-0002 (`emr-spark-8.1.0`, Spark 4.1.1, JDK 17, Python 3.11, ARM64; `pyspark==4.1.1` pinned + drift test), ADR-0003 (parity gaps G1–G12) |
| 2026-09-23 | T0.5 | [#4](https://github.com/logn1602/hirestream/pull/4) | Skeletons for DESIGN, DATA_MODEL, METRICS, DQ, TUNING, COST, RUNBOOK; NOTES and TALKING_POINTS given full structure; ADR and COE templates; `docs/img/` |
| 2026-09-23 | T0.6 | [#5](https://github.com/logn1602/hirestream/pull/5) | Ruleset `protect-main` active on main (PR required, 0 approvals, merge-only; lint, test, secrets, stack required; no force push, deletion, or bypass), versioned in `.github/rulesets/main.json` |
| 2026-09-24 | T1.1 | [#6](https://github.com/logn1602/hirestream/pull/6) | Strict config models + preset loading, fraction → date calendar, name-keyed SeedSequence streams (golden-value test), atomic run manifest, `hirestream generate backfill` + `make generate`; 65 tests, 98% coverage |
| 2026-09-24 | T1.2 | [#7](https://github.com/logn1602/hirestream/pull/7) | World builder (ADR-0004): steady-state tenure/time-in-role/leave, 5–9 span management tree, exact level/role/location quotas, hire-ordered ids, seeded Faker names + `.example` emails; tiny/dev/full build in 0.1/0.3/1.9 s; golden world fingerprint |
| 2026-09-24 | T1.3 | [#8](https://github.com/logn1602/hirestream/pull/8) | Workforce engine + daily HRIS snapshots with chaos (ADR-0005): invariants hold every day, rates track config; late exports carry true dates; byte-identical files per seed; full = 545 files, 12.8M rows, 378 MB in 84 s at 114 MB RSS |
| 2026-09-24 | T1.4 | [#9](https://github.com/logn1602/hirestream/pull/9) | Requisition engine (ADR-0006): backfills, monthly headcount plan, evergreen seats, go-live pipeline, capped Pareto popularity, hold/cancel/expiry, hiring-manager/recruiter upkeep; hooks for T1.6; HRIS hashes unchanged |
| 2026-09-24 | T1.5 | [#10](https://github.com/logn1602/hirestream/pull/10) | Job-board traffic (ADR-0007): external/internal (HT3)/bot sessions, §7.1 envelopes, schema v2, submissions for the ATS; tiny 251k events (9.8% bots), dev 1.93M (12.8%) in 24 s at 87 MB; HRIS hashes unchanged |
| 2026-09-25 | T1.6a | [#11](https://github.com/logn1602/hirestream/pull/11) | ATS engine (ADR-0008): direct channels, stage machine (HT2), offers only with a free seat (HT4), hires/transfers into the workforce and HRIS, no-starts, closure rejections; dev 377 hires from 26k applications in 37 s; req fill rate 39% flagged for T1.10 |
| 2026-09-25 | T1.6b | [#12](https://github.com/logn1602/hirestream/pull/12) | ATS source DDL + PostgresSink (ADR-0009): strict schema, atomic COPY load, payload hashes in the manifest, fail-fast connection check, `--skip-ats-db`; integration tests on a CI Postgres service |
| 2026-10-06 | T1.7a | [#13](https://github.com/logn1602/hirestream/pull/13) | Scheduling engine (ADR-0010): event-driven interviews, trained 10% pool, compounding load penalty, slowness spread over popularity; HT1 1.97 at dev (1.70–2.22 over 9 seeds, was 4.46); same-day agenda drop and reopened-req crash fixed |
| 2026-10-06 | T1.7b | [#14](https://github.com/logn1602/hirestream/pull/14) | Scheduling schema v2 + timezone bug (ADR-0011): versions by event time (1.2.4 → 1.3.0 → 1.3.1 → 2.0.0), 25% panels with per-panelist load and feedback, one format per loop; naive starts on their own stream (changes bytes, never reality); HT1 1.81–1.98 over 9 dev seeds |
| 2026-10-07 | T1.8a | [#15](https://github.com/logn1602/hirestream/pull/15) | Stream chaos + delivery queue + FileSink (ADR-0012): dev 1.83M events → 1.85M lines in 16.5k hourly parts (1.5% dup, 0.1% malformed, 3% late), simulation unchanged; orjson 4 KiB buffers fixed (peak RSS 247 → 181 MB); dev slower on WSL2 (hourly folders), T1.11 to tune |
| 2026-10-07 | T1.8b | [#16](https://github.com/logn1602/hirestream/pull/16) | KinesisSink (ADR-0013): PutRecords within 500 records / 5 MiB, only failed records resent with full-jitter backoff then StreamDeliveryError; moto tests incl. partial failures; boto3, moto, boto3-stubs added |
| 2026-10-07 | T1.9 | [#17](https://github.com/logn1602/hirestream/pull/17) | Event contracts (ADR-0014): 26 strict JSON Schemas + stdlib loader; every tiny event validates except the tz-bug build's 261 start events, which fail exactly as expected (= truth); chaos lines add exactly one violation each; jsonschema dev-only |
| 2026-10-07 | T1.10a | [#18](https://github.com/logn1602/hirestream/pull/18) | Ground truth, calibration and generation report (ADR-0015): truth from engine counters and the final ATS state, UTC months, hashed into the manifest; expected quarantine matches every tiny bronze line exactly; dev 17/18 within target (req fill rate 0.396 left for T1.10b), HT1–HT4 recovered (1.98 / 1.80 / 3.09 / declines), 94.6 s, 177 MiB |
| 2026-10-08 | T1.10b | [#19](https://github.com/logn1602/hirestream/pull/19) | Dev calibration tuned (ADR-0016): 17 of 18 on all five seeds (fill 0.86–0.89, was 0.40) via early applications, a funnel needing fewer, evergreen ×7 and a faster pipeline with a tail; HT4 at dev an explained miss (power); `make calibrate` five-seed sweep; dropped same-day closures fixed |
| 2026-10-09 | T1.11 | [#20](https://github.com/logn1602/hirestream/pull/20) | Full measured, nothing tuned (ADR-0017): 22.9M events, 18 of 18, 1.3 GiB, 824–1,417 s by the process's clock (wall time counted VM stalls and sleep); ATS load 51 s for 2.39M rows; three full runs byte-identical; contracts checked on full bronze (`-m full`); a reorg 'slowdown' traced to the host. Phase 1 complete |
| 2026-11-02 | T2.1 | [#21](https://github.com/logn1602/hirestream/pull/21) | Spark foundation (ADR-0018): one session factory, fixed settings verified at startup (UTC, ANSI, dynamic overwrite, micros Parquet), launch vs runtime confs; `Lake` via Hadoop FileSystem (Spark's hidden-file rule, write-once state, decoded `_metadata` keys); `_run_id`/`_ingested_at` passed in + content fingerprint; pipeline config; transitive import guard; UTC-pinned test run; 58 new tests (500 total) |
| 2026-11-02 | T2.2a | [#22](https://github.com/logn1602/hirestream/pull/22) | Scheduling silver transform (ADR-0019): rules (types, enums) from the contracts, every rule checked + one code by precedence, VARIANT parsing, naive starts read in their zone (java.time DST = §9.1), unknown zones quarantined not fatal, v1/v2 unified, earliest copy wins, `_source_line`; tiny: 4,541 events and 9 quarantined = ground truth, every line = jsonschema reference, every column = Python's reading |
| 2026-11-03 | T2.2b | [#23](https://github.com/logn1602/hirestream/pull/23) | Bronze manifest + incremental silver (ADR-0019): write-once per-run record as the commit point (objects, counts, touched), trailing 48 h hour-prefix window, anti-join merges for silver and quarantine, bulk = rebuild, `hirestream run silver --source scheduling`; incremental = bulk and crash retries change nothing (fingerprints); tiny bulk 4,541 written / 74 duplicates / 9 quarantined in 46 s; `list_files` via `binaryFile` (11–78 s → ~1 s). T2.2 done |
| 2026-11-03 | T2.3 | [#24](https://github.com/logn1602/hirestream/pull/24) | Job board silver (ADR-0020): shared contract checks for both stream sources (any nested path, contract `minimum`), `event_ts` epoch ms with the contracts' floor (seconds → UNPARSEABLE) and an overflow guard, `context` flattened, `context.session_id` as entity key, renamed `req_id` → null; `run silver --source jobboard`; tiny bulk 175,202 events / 2,635 duplicates / 180 quarantined = ground truth in 193 s; one Spark job per test module |
| 2026-11-04 | T2.4a | [#25](https://github.com/logn1602/hirestream/pull/25) | ATS incremental extract (ADR-0021; T2.4 split into a/b): one `REPEATABLE READ` snapshot for all five tables, COPY → CSV → Spark → Parquet with fixed schemas (`FORCE_QUOTE *` keeps `''` apart from NULL), watermarks from the data with the 1 h overlap, `change_id` strict, a write-once record per extract in `state/ats_watermarks/` as the commit point, reloaded sources (new table oids) need `--full`; `hirestream ingest ats`; full preset 2,390,992 rows = generator counts, 51 MB, 51 s; a quiet second extract re-reads 304 overlap rows |
| 2026-11-04 | T2.4b | [#26](https://github.com/logn1602/hirestream/pull/26) | ATS silver (ADR-0022): all five tables rebuilt from the current baseline (incremental runs only when a new extract arrived), latest `updated_at` wins with ties to the later extract, stage changes keep the first copy by `change_date`, bronze rows checked against the records, no quarantine (integrity is DQ's); `email_hash` = HMAC-SHA256 from `sha2`/`unhex` (RFC 4231) over an all-whitespace trim, the salt ≥ 32 chars and never `change-me`, pinned per lake by fingerprint; `run silver --source ats`; full 2,390,992 rows = generator counts, 80 MB, 89 s, nothing new 17 s; reads 8–26× faster with `extract_ts` as a partition column, same rows; tiny = its Postgres source row for row. T2.4 done |
| 2026-11-28 | (test fix) | [#27](https://github.com/logn1602/hirestream/pull/27) | CLI tests pinned to a 1000-column terminal through a shared `tests/cli.py` runner: typer's rich error panel wrapped long macOS tmp paths and left `│` borders mid-message, so `test_refuses_to_mix_runs_without_overwrite` failed on a Mac; the ATS sink test checking the same error uses it too |
| 2026-11-28 | T2.5 | [#28](https://github.com/logn1602/hirestream/pull/28) | HRIS silver (ADR-0023): each snapshot date rebuilt from its latest revision (`employees_YYYYMMDD_rN` supersedes; a file changed in place stops the run), MALFORMED_ROW checked explicitly (fields from one regex, rejoined must equal the line), SNAPSHOT_DATE_MISMATCH and CONFLICTING_DUPLICATE, identical copies collapsed, quarantine without raw lines, names dropped and emails hashed; `run silver --source hris`; tiny/dev/full = ground truth (full 14,275,450 rows in 163 s); fitting a 1 GB heap at full took no cache, filters above the dedup window, one task per date, and `read_lines` numbering lines without a shuffle; CLAUDE.md environment moved to macOS |
| 2026-11-30 | T2.15 (note) | [#29](https://github.com/logn1602/hirestream/pull/29) | T2.15 gains a `make smoke PRESET=dev` note: every silver job on Spark's default 1 GB heap, because the T2.5 tests passed while the real HRIS runs at dev and full ran out of memory |
| 2026-11-30 | T2.3 (fix) | [#30](https://github.com/logn1602/hirestream/pull/30) | Stream silver within Spark's default 1 GB heap (ADR-0019 amended): no cache; bulk writes each table in one job; counts are observed metrics, taken at the writes; `repartition(n, event_id)` before the dedup window, one task per 2 MiB of bronze (job board n = 54 at dev, 676 at full); the incremental merge plans without constraint propagation, which ran the planner out of memory on four lines; both sources equal the ground truth at dev and full, where main failed three of the four runs; the job board's 90 min at full is a known cost |
| 2026-11-30 | T1.10 (fix) | [#31](https://github.com/logn1602/hirestream/pull/31) | Ground truth `expected_duplicates` (ADR-0015 §8, version 2): the copies silver drops, an event's usable copies beyond the first. `duplicates` counts delivered copies, so a duplicated copy that chaos also malformed was counted twice (seed 1602: 1 and 60 lines at dev, 30 and 687 at full). Now lines = expected events + expected duplicates + expected quarantine, equal to silver at dev and full; a chaos test fails against the old count |
| 2026-11-30 | T2.3 (perf) | [#32](https://github.com/logn1602/hirestream/pull/32) | Each stream line is parsed once (ADR-0019 amended): pushing the keep and reject filters through the classification substituted the JSON parse into them 133 times (`PushDownPredicates` and its standalone `PushPredicateThroughNonJoin`, found by excluding rules in combination); the sources now observe the classified lines between the classification and the filters, a floor Spark never pushes a filter below; the job board's full bulk 5,389 s → 221 s, scheduling's 151 s → 42 s, all equal the ground truth on the 1 GB heap; a test counts the parse in the optimized plans; `_confs` applies settings inside its `try` |
| 2026-11-30 | T2.2 (follow-up) | [#33](https://github.com/logn1602/hirestream/pull/33) | Versioned silver tables (ADR-0024): a bulk run, every ATS rebuild and a source's first run fill a version folder (`_v_<run_id>`, which Spark and pyarrow skip at a table's root) and publish it by replacing `state/current/<source>.json` (one `os.replace` locally, one PUT on S3); a failed run leaves the old version live; the replaced version is kept for a rollback; incremental runs write into the live version; pre-versioning lakes need one bulk run; Iceberg stays §23's stretch; dev bulk times unchanged and equal to the ground truth; pyarrow added as a dev dependency for the load-path test |
| 2026-12-01 | T2.6 | [#34](https://github.com/logn1602/hirestream/pull/34) | Four gold dimensions (ADR-0025): xxhash64 surrogate keys and INT `yyyymmdd` date keys in `transforms/common/keys.py`; an unknown member `-1` in each (text "unknown"; natural key and ids null); a key guard before every publish (no null or shared keys, no real row keyed -1, exactly one unknown member); each gold table versioned with its own pointer, and `state/gold_runs/<run_id>.json` as the run's record; the four rebuild in full each run, since SCD1 keeps no history; `days_open` counts to the extract's watermark, the data's newest change, so re-extracting the same data gives the same gold (a test, and three extracts of dev with identical `dim_requisition`), where counting to the extract's time read 335 days high in a replayed lake; `hirestream run gold [--tables]`; at dev on a throwaway ATS database, rows equal the generated rows + 1, every key is unique and recomputes from its natural key, 5.5 s at a 285 MB peak heap |
| 2026-12-01 | T2.6 (follow-up) | [#36](https://github.com/logn1602/hirestream/pull/36) | Every em dash in docs/ and CLAUDE.md rewritten (159: 12 titles, 64 headings, 82 in body text, 1 in a code block), each sentence reworded rather than the character swapped; NOTES's older headings take its newer form; en dashes (173) are left for a separate change. The session drops Spark's "All paths were ignored" warning, which every read of a `_v_` version logged, with a log4j2 filter on that one message, so the `DataSource` logger's other warnings still print; a test reads a version folder and checks what the logger wrote; first opened as [#35](https://github.com/logn1602/hirestream/pull/35), which merged into #34's branch instead of main (NOTES) |
| 2026-12-01 | (process) | [#37](https://github.com/logn1602/hirestream/pull/37) | Pace rules in CLAUDE.md, Shubh's working mode from now on: plan, then implement and open the PR without waiting, stopping only for a new dependency, a SPEC deviation, deleting or rewriting data, or a design question SPEC doesn't answer; merge once CI is green and nothing is flagged, and chain tasks to the end of Phase 2; never stack PRs; lint and the touched modules' tests per commit, the full suite once before pushing; sized checks at dev, full runs only for performance or memory changes; docs per PR are the PROGRESS row and an ADR for a design decision. The session protocol, git rules and slash commands now match |
| 2026-12-01 | (test speed) | [#38](https://github.com/logn1602/hirestream/pull/38) | `make test` on 4 pytest-xdist workers with `--dist loadfile` (each test file on one worker, so a module's fixtures build once; each worker starts its own Spark session): locally 159 s to 87 to 91 s, with 806 tests passing and the coverage report equal file for file; 6 and 8 workers were no faster, since each adds a JVM to the same ten cores; `WORKERS=0` runs in one process |
