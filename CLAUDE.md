# CLAUDE.md: HireStream

## Project
HireStream is Shubh Dave's portfolio data-engineering project (GitHub: **logn1602**, repo `logn1602/hirestream`). It simulates the recruiting and internal-mobility systems of **Halcyon**, a fictional 25,000-person company, and builds the data platform behind them: multi-source event ingestion, a medallion lake (bronze/silver/gold), a Kimball warehouse, data-quality gates, WBR-style metrics, query tuning, and an AWS deployment via CDK.

Sources of truth, in order:
1. `docs/SPEC.md`: requirements and design. Read the sections a task references (§N) before touching code.
2. `docs/PROGRESS.md`: task checklist, current state, session log. Update it in every task branch.
3. `config/generator/base.yaml`: simulation parameters. Changing a probability, distribution, or calibration target requires an ADR.

If the spec is wrong, ambiguous, or out of date (library versions, AWS APIs), stop and propose an ADR in `docs/decisions/` instead of silently deviating. Verify versions against official docs at build time rather than trusting memory.

## Environment
- macOS on Apple silicon (arm64, the same architecture as the EMR release in ADR-0002). The repo lives at `~/code/projects/hirestream`. LF line endings only.
- Python 3.11 managed by `uv`. Java 17. Docker Desktop for Mac.
- PySpark is pinned to the exact Spark version of the chosen EMR Serverless release: `emr-spark-8.1.0` → `pyspark==4.1.1` (ADR-0002, `hirestream.versions`).
- Local services run via `docker compose` (see `docker/`).

## Commands
Created in T0.2; keep this list current as targets are added.
- `make setup`: `uv sync` + `pre-commit install`
- `make fmt` / `make lint` / `make test` / `make e2e`; `make test` runs on 4 pytest-xdist workers, one file per worker (`WORKERS=0` for one process), leaves out the `slow` and `e2e` tests, and fails under 85% coverage; `make e2e [PRESET=tiny|dev]` runs the whole pipeline through the CLI in a temporary lake and throwaway databases on `HIRESTREAM_TEST_ATS_DSN`'s server (CI's `e2e-tiny`; RUNBOOK "End to end"); `make equality` builds tiny in bulk and day by day and requires the same tables, about 26 minutes on a laptop; in CI, `equality.yml` runs it after the merge (on a push to main that changes what builds the lake, nightly, and on `gh workflow run equality.yml [--ref <branch>]`), 42 to 62 minutes by runner and stopped as a failure at 90, never on a PR and not a required check (ADR-0049, ADR-0050; RUNBOOK "Backfill")
- `uv run pre-commit run --all-files`: every hook on the whole tree (first run builds hook envs)
- `make up` / `make down` / `make ps`: the local stack (needs `.env`: `cp .env.example .env`); ats-db `localhost:15432`, warehouse-db `localhost:15433`, Metabase `localhost:3000`
- `make generate PRESET=tiny|dev|full [SEED=N] [HOLD_BACK=N]` runs `hirestream generate backfill --overwrite`, which **replaces** generated source data under `data/lake/` (HRIS in `bronze/hris/`, manifest, `ground_truth.json` and `generation_report.md` in `_runs/<run_id>/`); `HOLD_BACK=N` (`--hold-back-days N`) lands only through `sim_end` minus N days, and the ground truth and report wait for the live tail to land the rest (ADR-0052)
- `make live-tail DAYS=N [PACE=seconds]` (`uv run --env-file .env hirestream generate live-tail --days N [--seconds-per-day S]`): land the next N days of a held-back run, one simulated day a minute by default (`PACE=0`: back to back): each day's stream lines into bronze, the next day's HRIS file, and its ATS changes into the ats-db in one transaction with their true times; it replays the run from `sim_start` first, refuses a lake or ats-db that another config, seed or generator version wrote, and writes the ground truth when the window's last day lands; hold-back plus live tail equals a full backfill (ADR-0052; RUNBOOK "Holding days back and the live tail")
- `make calibrate PRESET=dev [SEEDS="1 2"]` runs `hirestream generate calibrate`, which backfills five seeds (default: `meta.seed` and the next four) into throwaway lakes and prints every calibration target per seed with its min and max; it never touches `data/lake` or ats-db (ADR-0016)
- `HIRESTREAM_FULL_LAKE=<lake root> uv run pytest -m full`: contracts checked on a full backfill's bronze lines (ADR-0017); ~11 min
- `uv run hirestream run silver --source scheduling|jobboard --mode bulk`: rebuild `silver.scheduling_events` or `silver.jobboard_events` (+ quarantine, manifest) from all of that source's bronze, as a new version published when it finishes; without `--mode bulk`, process objects new in the 48 h before `--as-of` into the live version (ADR-0019, ADR-0020, ADR-0024; RUNBOOK "Versioned silver tables", "Silver from stream bronze")
- `uv run --env-file .env hirestream run silver --source ats [--mode bulk]`: rebuild the five `silver.ats_*` tables from the current extract baseline (incremental: only when a new extract has arrived); needs `HIRESTREAM_PII_SALT` (ADR-0022; RUNBOOK "ATS silver", "PII salt")
- `uv run --env-file .env hirestream run silver --source hris [--mode bulk]`: rebuild `silver.hris_snapshots` (+ quarantine) for each snapshot date with a new file, from that date's latest revision (`employees_YYYYMMDD_rN.csv.gz` supersedes); incremental takes only the dates before `--as-of` (ADR-0049); needs `HIRESTREAM_PII_SALT` (ADR-0023; RUNBOOK "HRIS silver")
- `uv run --env-file .env hirestream ingest ats [--full]`: extract the ats-db into `bronze/ats/` by watermark; one write-once record per extract in `state/ats_watermarks/`; after `make generate` replaces the ats-db, `--full` starts a new baseline (ADR-0021; RUNBOOK "ATS extract")
- `uv run hirestream ingest hris --date D`: check that silver can read day D's HRIS export (the latest revision under `bronze/hris/snapshot_date=D/`: non-empty, gzip, a header naming the required columns); copies nothing, writes nothing; exits 1 on a file silver couldn't read and 0 on a day with no file, which S-HR-01 warns about (ADR-0047; RUNBOOK "HRIS landing")
- `uv run hirestream run gold [--tables dim_date,dim_employee] [--mode full] [--reprocess-days N]`: build gold tables, each into a new version published by `state/current/gold/<table>.json` after its check; reads the generator's run manifest and the live ATS and HRIS silver versions, no salt. The T2.6 dimensions rebuild in full, and an open requisition's `days_open` counts to the extract's watermark (ADR-0025). `dim_employee` (SCD2) reprocesses from the earliest snapshot date HRIS silver rebuilt since its last build, or the trailing `--reprocess-days` (in full once on a lake from before its `role_start_date`, ADR-0038), and `fct_employee_movement` is rebuilt from it (ADR-0026). `fct_application_pipeline` also reads scheduling silver, recomputes the applications silver's touched dates name, and merges them into a new version (ADR-0027). `fct_interview` is rebuilt in full from scheduling silver, with the pipeline config's `interviewer_weekly_soft_cap` (ADR-0028). `fct_jobboard_event` (partitioned by date, with the bot rules) rewrites only the dates job board silver touched inside its live version, and `agg_jobboard_req_daily` rebuilds from it (ADR-0029; RUNBOOK "Gold")
- `uv run --env-file .env hirestream load --target postgres [--tables dim_date,...] [--full]`: load gold's live versions into the local warehouse (`warehouse-db`), each table in one transaction: only the partitions whose files changed (`ops.load_state`), merged, reloaded by date or replaced, then verified against the Parquet by rows and per-column checksums; a mismatch rolls back, is recorded in `ops.load_audit` and exits 1, and `--full` reloads in full; each load also copies the recorded DQ attempts into `ops.dq_results` (ADR-0032, ADR-0033; RUNBOOK "Warehouse load")
- `uv run hirestream dq run --layer silver|gold|warehouse [--as-of T] [--run-id R] [--checks S-JB-01,...]`: run a gate's checks from `config/dq/checks.yaml` against the live tables; the logical date is the day before `--as-of` (for a backfilled lake, give the day after `sim_end`); the checks of a run judge the silver runs with the same `--run-id`; results append to `ops/dq_results/<run_id>/<layer>/<attempt>/` with a record in `state/dq_runs/`; exits 1 when a blocking check fails; alerts go to stderr, and to Slack with `HIRESTREAM_SLACK_WEBHOOK` (ADR-0030, ADR-0031, ADR-0033; RUNBOOK "DQ alerts"); the warehouse gate (X-04) counts the warehouse, so it runs with `uv run --env-file .env`, and after its alerts copies the recorded DQ results into `ops.dq_results` (ADR-0037)
- `uv run --env-file .env hirestream metrics refresh`: create or replace the `metrics` views from `sql/metrics/` (one per metric, portable SQL; docs/METRICS.md, ADR-0034), in one transaction, after applying the warehouse DDL
- `uv run --env-file .env hirestream metrics check-ground-truth [--run-id <generator run>]`: check the warehouse against the run's `ground_truth.json` (SPEC §13.2, ADR-0035): ATS counts and the job board exactly, interviews within the injected loss, HT1 to HT4 graded against what the data held (HT3 by `dim_employee`'s role starts, ADR-0038); exits 1 on a failure
- `make dashboards` (`uv run --env-file .env hirestream dashboards bootstrap [--public-links]`): set Metabase up (the first run creates the admin from `METABASE_ADMIN_EMAIL` and `METABASE_ADMIN_PASSWORD` in `.env`) and build the HireStream WBR and Pipeline Health dashboards from `src/hirestream/dashboards/`; idempotent by name, it rewrites its questions and archives what it no longer defines in its collection; `--public-links` turns public sharing on for screenshots (ADR-0036; RUNBOOK "Dashboards")
- `make pipeline PRESET=dev [SEED=N]`: replaces the lake's generated data and the ats-db (`generate backfill --overwrite`), runs `hirestream run pipeline --mode bulk`, then `metrics check-ground-truth` (ADR-0037)
- `uv run --env-file .env hirestream run pipeline [--date D] [--mode incremental|bulk] [--run-id R]`: the daily chain (the ATS extract, the HRIS landing check, silver for each source, the silver gate, gold, the gold gate, the load, the warehouse gate, the metrics views), each step a `hirestream` process of its own under one run id, as of D+1 00:00Z; it stops at the first step that fails and exits 1, after publishing the run's summary; without `--date`, the day is the last of the lake's generator run; `--mode bulk` rebuilds every layer, for a freshly backfilled lake's first run; `--step NAME` (with `--run-id`) runs one step, as each `hirestream_daily` task does (ADR-0037, ADR-0046; RUNBOOK "The whole pipeline")
- `uv run --env-file .env hirestream run summary --date D --run-id R --states JSON [--mode M] [--started-at T]`: publish a run's summary into the warehouse (`ops.pipeline_runs`, its steps, silver counts and quarantine by reason), after copying the DQ attempts the warehouse lacks; alerts once when the run failed; exits 0 once published. `run pipeline` always ends with it, and `hirestream_daily`'s `publish_run_summary` teardown runs it with Airflow's task states (ADR-0048; RUNBOOK "A failed run")
- `make smoke PRESET=dev|full [SEED=N]` (`uv run --env-file .env hirestream run smoke --preset P [--keep-lake]`): the generator, the chain in bulk with gold split per table, and the ground-truth check, in a lake under `data/smoke/<run id>/` and two throwaway databases on the stack's servers, every Spark job on the default 1 GB heap; reports each step's time, peak RSS and driver heap (from a GC log) in `report.md`; refuses to run while `config/pipeline` sets `spark.driver_memory` (ADR-0037; RUNBOOK "Smoke run")
- `make airflow-up` / `make airflow-down`: Airflow 3.4 beside the stack (`docker/docker-compose.airflow.yml` joins its project; UI `localhost:8080`; needs the `AIRFLOW_*` keys in `.env`); `make down` stops both. `make airflow-check` runs the `hirestream_check` DAG through the scheduler and waits. `make airflow-build` / `make airflow-test`: the image (`airflow/Dockerfile`: the official image, the pinned Temurin 17 JRE, hirestream in its own venv) and the DAG and image tests inside it. DAGs are thin BashOperators over the CLI from `airflow/dags/hirestream_common.py` (ADR-0044; RUNBOOK "Airflow")
- `make airflow-backfill DATE=D [CLEAR=1]`: run `hirestream_backfill`, the chain in bulk for simulated day D, through the scheduler and wait: how a freshly generated lake is built (give its `sim_end`); `make airflow-daily DATE=D [CLEAR=1]`: run `hirestream_daily`, the chain incrementally for day D (no schedule: a run processes the day of its logical date; `CLEAR=1` clears D's run and runs it again under its run id; ADR-0049). `make airflow-cli ARGS="..."` runs `hirestream ARGS` in the scheduler, as a task does (ADR-0046; RUNBOOK "A day through Airflow")
- `uv run [--env-file .env] hirestream doctor [--databases]`: checks Java 17, the pyspark pin, the files beside the package (`HIRESTREAM_HOME` in an installed image), the lake root, a Spark job with a Python worker, and the two databases; exits 1 on any failure (ADR-0044)
- `make cloud-*`: billable; see the guardrails below

## Session protocol (every task)
1. Verify identity: `git var GIT_AUTHOR_IDENT` must show `logn1602 <90748064+logn1602@users.noreply.github.com>`, and `gh auth status` must show `logn1602`. If not, stop and tell Shubh.
2. `git switch main && git pull --ff-only` (skip the pull while no remote exists, i.e. T0.1). The working tree must be clean.
3. Take the next unchecked task in `docs/PROGRESS.md` (or the one Shubh names). First, though: a failed `equality` run on main (a push, the nightly or a dispatch) that PROGRESS doesn't name by its run id makes fixing it the next task (ADR-0050; `/next-task` runs the check). Read its SPEC sections, related ADRs, and the code it touches.
4. Post a plan: goal, files, tests, commands, risks, branch name. Then go straight to implementation and PR, unless a stop condition in the pace rules applies.
5. Branch: `<type>/<task-id>-<slug>` (e.g. `feat/t1.3-hris-dynamics`).
6. Implement in small commits with tests alongside the code. Before each commit, `make lint` and the tests for the modules it touches pass; the full `make test` passes once before pushing.
7. Docs in the same branch: the task's PROGRESS row and tick, plus an ADR when there's a design decision. NOTES only for real incidents; TALKING_POINTS once at the end of each phase.
8. Push, open a PR that follows `.github/pull_request_template.md`, and wait for CI (`gh pr checks --watch`).
9. When CI is green and nothing was flagged, merge it yourself (`/merge`), report back ending with a "What to understand" section, and start the next task with `/next-task`. If something was flagged, report it and wait for Shubh.

Slash commands in `.claude/commands/` wrap this loop: `/next-task`, `/ship`, `/merge`.

## Pace rules
Shubh's working mode since 2026-12-01, for every session. These override anything else in this file except the cloud and cost guardrails, which still apply in full.
1. After planning a task, go straight to implementation and PR. Stop for Shubh's OK only if the task needs a new dependency, a deviation from SPEC, deleting or rewriting existing data, or a design question SPEC doesn't answer.
2. When CI is green and nothing was flagged, merge the PR yourself (`/merge`), delete the branch, sync main, and start the next task with `/next-task`. Keep chaining until a stop condition from rule 1, a failure you can't fix in two attempts, or the end of Phase 2.
3. Never stack PRs. Each PR branches from an up-to-date main.
4. Per commit: lint plus the tests for touched modules. Full `make test` once before pushing.
5. Sized checks at dev only. Full-preset runs only when a change touches performance or memory paths, and once at the end of Phase 2 via the smoke target (`make smoke`, from T2.15).
6. Docs per PR: the PROGRESS row, plus an ADR when there's a design decision. NOTES only for real incidents. TALKING_POINTS written once at the end of each phase.
7. Unchanged: CI must be green to merge, ground truth must match at dev, the identity and commit rules, and never raise driver memory to fix a plan.

## Git rules
- Every commit is authored by the configured git identity, `logn1602 <90748064+logn1602@users.noreply.github.com>`. Earlier commits, and the merge commits GitHub makes, show the name Shubh Dave with the same email. Never change git config, never pass `--author`, never commit as anyone else.
- Conventional Commits: `type(scope): imperative summary`, subject ≤ 72 characters, body explains *why*, footer `Refs: T<id>`.
  - types: feat, fix, test, docs, refactor, perf, ci, build, chore
  - scopes: repo, generator, ingest, bronze, silver, gold, dq, warehouse, metrics, dashboards, airflow, infra, ci, docs
- One task → one branch → one PR, branched from an up-to-date main; PRs are never stacked. Commits are atomic, and each one passes lint and the tests for the modules it touches.
- Never: commit to `main` after the T0.1 bootstrap, force-push, rewrite pushed history, use `--no-verify`, `git add -A` without reviewing `git status`, or commit `data/`, `.env`, credentials, account IDs, or any file over 1 MB.
- Tags only at phase milestones and only when Shubh asks: annotated `vX.Y.Z`.

## Cloud and cost guardrails (hard rules)
- Every billable operation goes through `hirestream cloud …` or `make cloud-*`. Before running one (or any `cdk deploy`, `cdk destroy`, or `aws` command that creates or changes resources), state what it will create, the expected cost, and the teardown step, then wait for explicit approval.
- Never create IAM access keys. Use the AWS SSO profile `hirestream`. Never print, log, or commit credentials or account IDs.
- After every cloud session, list resources tagged `project=hirestream` and remind Shubh to run `make cloud-destroy`.

## Code standards
- `src/` layout, type hints everywhere, mypy clean, ruff (line length 100).
- Spark code in `src/hirestream/transforms` and `src/hirestream/dq` imports only the stdlib, pyspark, and pure-Python packages listed in `requirements-spark.txt`.
- Spark 4 runs with ANSI mode on: parse untrusted input with `try_*` functions (`try_cast`, `try_to_timestamp`) and detect malformed JSON explicitly. Bad rows go to quarantine with a reason code; nothing is silently dropped.
- Deterministic and idempotent: seeded RNG; partition overwrite or MERGE on keys; re-running a job on the same inputs produces identical outputs.
- All timestamps are UTC after bronze. Durations are precomputed numeric columns in gold.
- HR data is treated as if it were real: no demographic or protected attributes anywhere; emails are salted-hashed in silver; gold contains no names or emails.
- Airflow DAGs stay thin; all logic lives in the package and is runnable from the CLI.
- Tests: pytest; PySpark tests use the shared session fixture (one session per pytest-xdist worker); slow tests are marked `slow`; coverage ≥ 85% on `src/hirestream` (infra excluded), enforced in CI from T2.15.

## Explain as you go
Shubh has to defend every decision in interviews. End each task report with **What to understand**: the key concept, the alternative you rejected and why, and one likely interview question with a strong answer. Add durable items to `docs/TALKING_POINTS.md` once at the end of each phase. Log real incidents (symptom → root cause → fix) in `docs/NOTES.md`, honestly and without polish.
