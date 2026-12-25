# ADR-0044: Airflow beside the stack, with hirestream in a virtualenv of its own

- **Status:** Accepted
- **Date:** 2026-12-03
- **Task:** T3.1

## Context
- **SPEC §2.1 and §15:** Airflow is the latest stable 3.x on the official image with
  LocalExecutor, extended with Java 17, the pinned pyspark and the project's wheel. DAGs are thin
  wrappers over the CLI (`@task.bash` or BashOperator) with 2 retries, exponential backoff,
  per-task timeouts and `max_active_runs=1`. The project's rule: all logic lives in the package.
- **Airflow 3.4.0** (2026-11-06) is the latest stable 3.x. Its `apache/airflow:3.4.0-python3.11`
  image is Debian 13 ("Docker Hardened Images"), Python 3.11.18, with the FAB, standard and
  postgres providers. It has no Java and no `ps`.
- **Airflow and hirestream disagree on versions:** Airflow 3.4.0's constraints pin pyarrow
  25.0.1, and hirestream's lock needs pyarrow 26.0.1 or later.
- **Decided (2026-12-03):** the 3.4.0 image and the Temurin 17 JRE, pinned to an exact
  patch tag or digest rather than `17-jre`; hirestream in its own virtualenv in the image; a CI
  job that builds the image and tests the DAGs, which, if it becomes a required check, always
  runs and exits early when `airflow/` and `docker/` are unchanged.
- **The package climbed from its own file** to `contracts/` and `sql/` (`parents[2]` and
  `parents[3]` in four modules). That works in a checkout; in an installed wheel it points into
  `site-packages`.
- **Compose resolves `${VAR:?}` in every service of the files it loads,** profile or not
  (checked with Compose 5.8.1): a required Airflow key in `docker-compose.yml`, even under a
  profile, would make `make up` fail on any `.env` without it.

## Decision
1. **The image** (`airflow/Dockerfile`):
   - `FROM apache/airflow:3.4.0-python3.11`;
   - Java: `/opt/java/openjdk` copied from
     `eclipse-temurin:17.0.21.1_2-jre-noble@sha256:b24150f4…`, an exact release by tag and digest.
     The digest is a multi-arch index, so the same pin builds on the laptop's arm64 and CI's
     amd64, and the JRE needs only libc;
   - hirestream: a virtualenv at `/opt/hirestream/venv` on the image's own Python, built by uv
     0.13.9 (pinned by digest) from `uv.lock`: the runtime dependencies and the `spark` group
     (pyspark 4.1.1), no dev tools, and the project installed from its wheel, not linked to the
     source. `hirestream` is linked onto the PATH;
   - `contracts/`, `sql/` and `config/` under `HIRESTREAM_HOME=/opt/hirestream`, where tasks run;
     the lake is mounted at `/opt/hirestream/data/lake`.

   Airflow's Python can't import hirestream and the virtualenv can't import Airflow: a test
   checks both.
2. **`hirestream.resources.home()`:** `HIRESTREAM_HOME` if set, else the checkout. The four
   lookups use it, fixed at import. It stays standard library only, since silver reads the
   contracts through it.
3. **Compose:** `docker/docker-compose.airflow.yml`, loaded with `docker-compose.yml` by the
   `airflow-*` targets, so it joins the `hirestream` project and network.
   - Services: `airflow-db` (Postgres 16.15, not published), `airflow-init` (migrates the
     metadata, creates the admin if missing), `airflow-apiserver` (`127.0.0.1:8080`),
     `airflow-scheduler`, `airflow-dag-processor`. No triggerer: no DAG defers.
   - LocalExecutor with `parallelism` 2 (`AIRFLOW_PARALLELISM`), one API worker, the FAB auth
     manager. The JWT secret, the metadata password and the admin's password come from `.env`,
     and `airflow-init` refuses `change-me`.
   - Only the scheduler, where LocalExecutor runs the tasks, gets the hirestream keys (the
     databases at `ats-db:5432` and `warehouse-db:5432`) and the lake (`AIRFLOW_LAKE_DIR`,
     default `data/lake`).
   - `make down` stops Airflow too (`--remove-orphans`), since its scheduler needs the
     databases; `make airflow-down` stops only Airflow.
4. **DAG helpers** (`airflow/dags/hirestream_common.py`):
   - `hirestream(task_id, *args, timeout=...)` returns a BashOperator running `hirestream <args>`,
     each argument quoted, from `HIRESTREAM_HOME`. The timeout is required, and exit code 99
     fails like any other instead of skipping;
   - `DEFAULT_ARGS`: 2 retries, the first after a minute, each wait doubling, at most 10 minutes.
     Airflow 3.4's `retry_exponential_backoff` is a float multiplier (0 is off), so it is 2.0;
   - `DAG_DEFAULTS`: `max_active_runs=1`, no catchup.
5. **`hirestream doctor [--databases]`:** checks Java 17, the pinned pyspark, the files beside the
   package, the lake root (by writing a temporary file and removing it), a Spark job with a
   Python worker, and with `--databases` both databases. The manual `hirestream_check` DAG runs
   it through the scheduler, so a check passes only if a real task does.
6. **Tests:**
   - in the image (`airflow/tests/test_dags.py`, standard library unittest, since Airflow's
     Python has no pytest): the DAGs parse as the DAG processor parses them (`BundleDagBag`),
     every DAG runs one run at a time, every task retries twice with backoff and has a timeout and
     runs the CLI from `HIRESTREAM_HOME`; the image has Temurin 17.0.21.1, the wheel, the pyspark
     pin and two separate environments, and `hirestream doctor` passes;
   - in the suite: `tests/unit/test_resources.py` and `tests/unit/test_doctor.py`.
7. **CI's `airflow` job:** builds the image, runs the in-image tests, starts the stack with
   Airflow on `.env.example` (random Airflow secrets, the runner's user id, a lake of its own)
   and runs `hirestream_check` through the scheduler. It runs on every PR and push; its first
   step compares with the PR's base, or the push's previous commit, and the job ends there when
   nothing in `airflow/`, `docker/`, `.dockerignore`, `pyproject.toml`, `uv.lock` or the
   workflow changed. The last three are included because they decide what the image holds.
   Making it a required check is a separate decision (RUNBOOK "Branch protection").

## Measured
On the laptop (Docker Desktop, 7.75 GiB and 10 CPUs) beside the running stack, 2026-12-03:

| What | Result |
|---|---|
| Image | builds in 40 s with the base pulled; 4.9 GB (Airflow's own is 3.3) |
| `make airflow-up` | every service healthy in 24 s |
| Idle | the stack 1.63 GiB (Metabase 1.31), Airflow 1.00 GiB (scheduler 399 MiB, API server 319, DAG processor 212, metadata 72) |
| `hirestream_check` | the task in 5 s; 8 of 8 checks pass |
| A dev smoke in the scheduler | every step and the ground truth pass in 4 min 06 s; peak 4.59 GiB in all, the scheduler's container 2.4 GiB |
| Two dev smokes at once (seeds 7 and 8, started together, so their heavy steps overlap) | both pass in 6 min 41 s; peak 6.41 GiB in all, the scheduler's container 4.48 GiB |

## Alternatives considered
- **hirestream in Airflow's own environment:** Airflow's constraints and the project's lock want
  different pyarrow versions, so one would have to bend, and upgrading either could break the
  other.
- **ExternalPythonOperator into the virtualenv:** it runs Python callables, which puts code in the
  DAG files. BashOperator over the CLI runs the same command line as the laptop and CI.
- **A compose profile in `docker-compose.yml`:** compose resolves required keys in every service,
  so `make up` would need Airflow's keys too.
- **CeleryExecutor, as in Airflow's own compose file:** Redis and workers for one machine. SPEC
  names LocalExecutor.
- **`eclipse-temurin:17-jre`, or Java from apt:** both move with every patch. A copied JRE from a
  digest is exact.
- **The contracts and SQL inside the wheel as package data:** SPEC §4 keeps them at the root, and
  `HIRESTREAM_HOME` serves both a checkout and the image.
- **A `paths` filter on the CI job:** a required check that never reports leaves a PR waiting.
  The job always runs and skips its own steps.

## Consequences
- **Code reaches Airflow in a new image.** `make airflow-up` rebuilds first, which the layer
  cache keeps to seconds when only the code changed. DAG files are mounted, so editing them needs
  no rebuild.
- **Memory:** two Spark tasks at a time peak at 6.41 GiB of Docker's 7.75 at dev, so
  `parallelism` 2 fits with 1.3 GiB to spare. A third task, or a bigger Metabase, would not:
  raise Docker's memory before raising `AIRFLOW_PARALLELISM`. Each JVM keeps Spark's default
  1 GB heap (ADR-0039).
- **No `ps` in the image,** so a smoke run inside it reports only Python's peak RSS. Container
  memory comes from `docker stats`.
- **T3.2** builds `hirestream_daily` on these helpers. A gate that exits 1 fails its task, which
  is SPEC §12's circuit breaker.

## References
- Airflow 3.4.0 release and its `docker-compose.yaml` (execution API URL, shared JWT secret, the
  entrypoint's `_AIRFLOW_DB_MIGRATE` and `_AIRFLOW_WWW_USER_*`).
- Adoptium's `eclipse-temurin` images, `17.0.21.1_2-jre-noble`.
- ADR-0002 (Spark and Java versions), ADR-0014 (contracts), ADR-0037 (`run pipeline`, the smoke).
