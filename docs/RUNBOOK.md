# RUNBOOK: HireStream

Alert → diagnosis → fix. Every DQ alert links to an anchor here. Anchors use the check ID
(e.g. `#s-jb-01`).

## Local stack
`make up` starts the stack from `docker/docker-compose.yml` and waits until every service is
healthy (Metabase is the slow one); it needs `.env` (`cp .env.example .env`). `make ps` shows
the services, and `make down` stops them, keeping their data volumes.

| Service | Port | Holds |
|---|---|---|
| ats-db | `localhost:15432` | the ATS source database `ats` (the generator loads it) |
| warehouse-db | `localhost:15433` | the warehouse: `gold`, `staging`, `ops`, `metrics` |
| metabase | `localhost:3000` | the dashboards (`make dashboards`) |

- **Starting over:** `docker compose -f docker/docker-compose.yml --env-file .env down -v`
  deletes the volumes too: the ATS database, the warehouse and Metabase's setup. `make
  pipeline` and `make dashboards` build them again.
- **Symptom:** in WSL, `docker` says it "could not be found in this WSL 2 distro", or `Cannot
  connect to the Docker daemon at unix:///var/run/docker.sock`, while Docker Desktop is running.
  - **Cause:** Docker Desktop's integration agent for the distro isn't running. Either it hasn't
    started yet, or it crashed: on 2026-10-09 it died with `running echo $HOME in Ubuntu-24.04:
    … The pipe is being closed`. The engine was fine; nothing served the socket inside WSL.
  - **Check:** `curl -s --unix-socket /var/run/docker.sock http://localhost/_ping` prints `OK`
    once it works.
  - **Logs:** the reason is in
    `/mnt/c/Users/<you>/AppData/Local/Docker/log/host/com.docker.backend.exe.log` (grep
    `wslintegration`).
  - **Fix:** in Docker Desktop, click **Restart the WSL integration**, or toggle the distro under
    Settings → Resources → WSL integration. Then run `hash -r`, in case the shell cached the
    Windows `docker` shim.
- **Saving memory:** the VM has 3 GB. For a full backfill with the ATS load, start only the
  database: `docker compose -f docker/docker-compose.yml --env-file .env up -d --wait ats-db`.
  Metabase isn't needed.

## Airflow
`make airflow-up` starts the stack and Airflow 3.4 together: `docker/docker-compose.airflow.yml`
joins the stack's compose project, so its scheduler reaches the databases by service name. The UI
is at `http://localhost:8080` (`AIRFLOW_PORT`); sign in as `AIRFLOW_ADMIN_USER`. `make
airflow-check` runs the `hirestream_check` DAG through the scheduler and waits for it. `make
airflow-backfill DATE=D` builds the lake in bulk up to a simulated day, `make airflow-daily
DATE=D` runs one day incrementally, and `make airflow-live-tail DATE=D` lands a held-back lake's
days up to D, each processed by a daily run (Pipeline runs: "Backfill", "A day through Airflow",
"The live tail through Airflow"). `make airflow-down` stops Airflow and leaves the stack up;
`make down` stops both (ADR-0044).

| Service | Port | Does |
|---|---|---|
| airflow-apiserver | `localhost:8080` | the UI, the REST API, and the execution API the tasks report to |
| airflow-scheduler | none | schedules runs and runs their tasks (LocalExecutor, two at a time); the only one with the lake and the hirestream keys |
| airflow-dag-processor | none | parses `airflow/dags/`, mounted, so an edit shows without a rebuild |
| airflow-db | none | Airflow's metadata, Postgres 16 |
| airflow-init | none | once per `up`: migrates the metadata and creates the admin if missing |

- **First start:** copy the `AIRFLOW_*` keys from `.env.example` into `.env` and replace each
  `change-me` with `python -c "import secrets; print(secrets.token_hex(32))"`. Hex matters for
  `AIRFLOW_DB_PASSWORD`, which sits inside a connection URL.
- **The image** (`airflow/Dockerfile`): the official `apache/airflow:3.4.0-python3.11`, Temurin's
  17.0.21.1 JRE, and hirestream with pyspark 4.1.1 in `/opt/hirestream/venv`, apart from
  Airflow's packages. `make airflow-build` builds it and `make airflow-test` runs the DAG and image
  tests inside it. A change to `src/`, `config/`, `sql/` or `contracts/` reaches Airflow only in a
  new image: `make airflow-up` rebuilds first, which takes seconds when only the code changed.
- **A task** runs `hirestream ...` from `/opt/hirestream` (`HIRESTREAM_HOME`), the folder that
  holds `contracts/`, `sql/` and `config/` in the image. To run the same command by hand:
  `docker compose -f docker/docker-compose.yml -f docker/docker-compose.airflow.yml --env-file
  .env exec airflow-scheduler hirestream doctor --databases`.
- **Memory:** idle, the stack takes 1.6 GiB (Metabase 1.3) and Airflow 1.0 GiB. With two Spark
  tasks at once at dev, the whole stack peaked at 6.4 GiB of Docker's 7.75 (ADR-0044). Raise
  Docker's memory before `AIRFLOW_PARALLELISM`.
- **Symptom:** `airflow-init` exits 1: "replace the change-me values of the AIRFLOW_* keys in
  .env". **Fix:** set them as above, then `make airflow-up` again.
- **Symptom:** `make airflow-up` fails at once with `required variable AIRFLOW_... is missing a
  value`. **Cause:** `.env` predates T3.1. **Fix:** add the keys as above. `make up` doesn't need
  them.
- **Symptom:** the admin's password from `.env` is refused. **Cause:** `airflow-init` creates the
  admin only when it is missing, so a later change to `AIRFLOW_ADMIN_PASSWORD` doesn't reach it.
  **Fix:** `docker compose -f docker/docker-compose.yml -f docker/docker-compose.airflow.yml
  --env-file .env exec airflow-apiserver airflow users reset-password --username admin`
  (it prompts for the new one).
- **Symptom:** `hirestream_check` fails on `lake ... is not writable`. **Cause:** on Linux the
  bind-mounted `data/lake` belongs to your user, and the container runs as user 50000. **Fix:**
  set `AIRFLOW_UID=$(id -u)` in `.env`, as CI does. On macOS, Docker Desktop maps the owner.
- **Starting over:** `make airflow-down`, then `docker volume rm hirestream_airflow-db-data
  hirestream_airflow-logs` deletes Airflow's metadata (runs, the admin) and its task logs. The
  next `make airflow-up` creates them again from `.env`.

## Generating source data
`make generate PRESET=tiny|dev|full [SEED=N]` runs `hirestream generate backfill --overwrite`. It
**replaces** the generated source data under `data/lake/` and writes a manifest to
`data/lake/_runs/<run_id>/manifest.json` (ADR-0005 §7).

| Preset | HRIS files | Stream parts | On disk | Time (WSL2) |
|---|---|---|---|---|
| tiny | 89 | ≈ 3,600 | ≈ 40 MB | ≈ 10 s |
| dev | 364 | ≈ 17,000 | ≈ 260 MB | 1 to 2 min |
| full | 545 | ≈ 26,300 | ≈ 2.0 GB, plus 363 MB in ats-db | 14 to 35 min (the ATS load ≈ 1 min), peak ≈ 1.3 GiB (T1.11) |

Use tiny or dev for day-to-day work. On WSL2, creating one folder per hour per stream source is
slow and erratic on its virtual disk (NOTES, 2026-10-07).

- **Full's time varies.** The run is CPU-bound, but this WSL2 VM doesn't always get the CPU: the
  same days took 1.7 s each in one run and 4 to 6 s in the next (NOTES, 2026-10-08).
  - **The report's runtime:** the process's monotonic clock.
  - **`/usr/bin/time` wall time:** can be longer, when the VM stalls and its clock is resynced.
  - **To compare two full runs:** use CPU time (`/usr/bin/time -v`), and expect even that to
    include time the host took away.
- **Full's memory:** grows with what the ATS keeps (about 2 MiB per simulated day) to about
  1.3 GiB. Leave about 2 GB free for the VM.

- **Symptom:** `Invalid value for --lake-root: … already holds generated data; pass --overwrite`.
  **Cause:** `hirestream generate backfill` was run directly against a lake that already holds a
  run. Backfill never mixes two runs. **Fix:** add `--overwrite` to replace the data, or point
  `--lake-root` (or `HIRESTREAM_LAKE_ROOT`) somewhere empty.
- **Check determinism:** run the same preset and seed into two lake roots and compare the
  manifests' file hashes. `RunManifest.deterministic_view()` ignores run id, time and git state.

### Bronze stream files
Backfill writes job-board and scheduling events, after chaos, as Firehose-style parts by arrival
hour (UTC): `bronze/{jobboard,scheduling}/yyyy=…/mm=…/dd=…/hh=…/part-<n>-<uuid>.jsonl.gz`
(ADR-0012). The CLI's `bronze:` line counts lines, duplicates, malformed lines and late arrivals.

- **Look at one:** `zcat data/lake/bronze/jobboard/yyyy=2025/mm=03/dd=01/hh=14/part-*.jsonl.gz | head -3`.
  A file's mtime is its latest arrival.
- **Expect dirt:** about 1.5% duplicates (same `event_id`), 0.1% malformed lines, and 3% arriving an
  hour to a week late, sometimes in the next hours' folders. That's chaos (§6.8), not a bug; silver
  quarantines and dedupes.
- **Incidents:** `--incident duplicate_storm` (job board), `silent_schema_break` (job board) or
  `late_burst` (scheduling); the `bronze:` line then adds their counts.
- **Check determinism:** every part is in the manifest with its sha256. The same seed writes the same
  bytes to the same paths.

### The ATS source database (ats-db)
Backfill loads the ATS's final state into the `ats-db` container at the end of the run (ADR-0009).
`make generate` needs the stack up (`make up`) and `.env` in place.

- **Look at it:** `docker compose -f docker/docker-compose.yml --env-file .env exec ats-db psql -U ats -d ats`,
  then e.g. `SELECT status, count(*) FROM applications GROUP BY 1;`
- **Symptom:** `no ats-db configured`. **Fix:** `cp .env.example .env` (fill in the values) and use
  `make generate`, or pass `--skip-ats-db` for a run without the database.
- **Symptom:** `cannot reach the ats-db at 127.0.0.1:15432/ats`. **Fix:** `make up`, then
  `make ps` until ats-db is healthy. The check runs before anything is deleted or simulated, so
  nothing was lost.
- **Symptom:** `the ats-db … already holds generated data; pass --overwrite`. **Fix:** add
  `--overwrite` (`make generate` already does). The replacement is one transaction: if a row is
  rejected, the old data stays.
- **Check determinism:** the manifest's `ats_tables` has `{rows, sha256}` per table. Two runs with
  the same seed must match.

### Ground truth and the generation report
Every run also writes `ground_truth.json` and `generation_report.md` beside its manifest in
`data/lake/_runs/<run_id>/` (ADR-0015). The CLI prints all three paths and a `calibration:` line.

- **Read the report first:**
  - calibration pass/warn for every target
  - the hidden-truth ratios against their bands
  - counts per source and event type
  - the chaos injected
  - runtime and peak RSS
- **A `warn` is not a failure.** Tiny is too small to calibrate. Dev and full should be within
  target (T1.10b, T1.11), or an ADR explains the miss.
- **Ground truth grades the pipeline.** It holds:
  - ATS counts by UTC month × channel × internal
  - stream events per source, and the events and duplicates silver should report
    (`expected_silver_events`, `expected_duplicates`)
  - the lines silver should quarantine, per reason
  - the HRIS faults, and the transfers and promotions a snapshot may not show as their own
    movement (`hris.may_not_show`, ADR-0041)

  **Look at it:** `uv run python -m json.tool data/lake/_runs/<run_id>/ground_truth.json | less`.
- **Check determinism:** its sha256 is the manifest's `ground_truth_sha256`, so the same seed
  writes the same bytes. The report isn't hashed: its runtime and memory change from run to run.
- **Measuring memory:** peak RSS is the whole process's peak. Use a CLI run for a preset's number,
  not a test session.

### Checking contracts at full
After a full backfill, run `HIRESTREAM_FULL_LAKE=<lake root> uv run pytest -m full` (ADR-0017 §6).
- **What it checks:**
  - every scheduling line classifies exactly as the ground truth's `expected_quarantine`
  - every 50th job-board line is valid, or carries exactly the fault chaos or the timezone bug
    explains
- **Cost:** about 11 minutes, at about 120 MiB.
- **Needs:** a lake holding exactly one run. Without the variable, the tests are skipped.

### Checking calibration over seeds
`make calibrate PRESET=dev` runs `hirestream generate calibrate` (ADR-0016).
- **What it does:** backfills `meta.seed` and the next four seeds, each into a throwaway lake, one
  at a time. It prints a line per seed, then a table of every target with its min and max and how
  many seeds missed.
- **Safe to run anytime:** it never touches `data/lake` or ats-db, and it needs neither `.env` nor
  `make up`.
- **Other seeds:** `make calibrate PRESET=dev SEEDS="7 8 9"`.
- **Cost:** about 95 s per dev seed, so 8 minutes for five. Peak memory is one run's.
- **When to run it:** after any change to `config/generator/base.yaml`. Paste its table into the
  ADR that justifies the change.
- **Expect HT4 to warn on some dev seeds.** Dev has too few offers to resolve the first bucket gap
  (ADR-0016 §4). Any other warn is a real miss.

### Holding days back and the live tail (T3.4b; ADR-0052)
A backfill can stop short of the window's end, and the live tail lands the rest a simulated day
at a time, as if it were happening. Together they write what a full backfill writes: the same
files, the same ats-db rows, the same ground truth.

- **Hold days back:** `make generate PRESET=tiny HOLD_BACK=14` lands through `sim_end` minus
  14 days and prints `held back: landed through …`. No ground truth or report yet: they describe
  the whole window.
- **Land them:** `make live-tail DAYS=3`, which runs
  `uv run --env-file .env hirestream generate live-tail --days 3`. One simulated day a minute by
  default; `PACE=0` (`--seconds-per-day 0`) lands them back to back. It takes the preset from the
  run's manifest. Each day prints `landed D: … stream lines in … files, hris … rows, ats … rows`,
  and landing the window's last day prints `complete: ground_truth=…`.
- **Up to a day instead:** `--through 2025-03-31` lands the days after the last landed one up to
  that day, and nothing if they have landed. Airflow's `hirestream_live_tail` uses it, so a retry
  lands only what is left (The live tail through Airflow, below).
- **Triggering Airflow from the laptop:** `--trigger-dag hirestream_daily` triggers a daily run
  for each landed day through Airflow's REST API at `http://127.0.0.1:${AIRFLOW_PORT}`, signed in
  as `AIRFLOW_ADMIN_USER` (ADR-0053). Without it, the days land with no run: trigger them with
  `make airflow-daily`.
- **What landing day D writes:** D's stream lines into bronze, D+1's HRIS file, and D+1's ATS
  changes into the ats-db in one transaction. The HRIS and the ATS run a day ahead of the
  streams, as they do in a backfill.
- **The pipeline on a held-back lake:** `run pipeline` without `--date` takes the last landed day
  (the manifest's `landed_through`). `metrics check-ground-truth` exits 1 until the window is
  complete, saying how far the run has landed.
- **Starting takes a while:** before landing anything, the tail replays the run from `sim_start`
  without writing: about 1 s at tiny, 10 s at dev and 3 min at full. A landed day then takes
  under a second.
- **Stopped halfway (Ctrl-C, SIGTERM, a crash):** run it again. A day whose ATS changes were
  committed but not yet recorded in the manifest isn't committed twice, and its files are written
  again with the same bytes.
- **Symptom:** `… live-tail.lock exists, held by process N on H`. **Cause:** a tail is running on
  this run, or one was killed outright on another host. A tail killed on this host (an OOM kill,
  a restarted container) leaves a lock the next tail takes over, since its process is gone; a
  container that was recreated has another host name, so its lock can't be judged. **Fix:** if no
  `hirestream generate live-tail` process is running, remove the file.
- **Symptom:** `replaying run … reproduced …`, or `… another config, seed or generator version`.
  **Cause:** this checkout's generator or config isn't the one that wrote the lake. **Fix:**
  regenerate with `make generate HOLD_BACK=N`.
- **Symptom:** `the ats-db holds {…}, but the replayed run has {…}`. **Cause:** the ats-db was
  replaced since the backfill (another `make generate`). **Fix:** regenerate both with
  `make generate HOLD_BACK=N`.
- **Symptom:** `a row of applications is … h older than the newest already committed, and the
  extract's overlap is 24 h`. **Cause:** a day's ATS rows reach further back than the extract
  re-reads, so it could skip them; the day wasn't committed. A change to the locations or to how
  the ATS stamps times does this. **Fix:** not a bigger overlap without an ADR (ADR-0052 §4).
- **Symptom:** `run … has landed its whole window`. **Fix:** nothing is left to land. To tail
  again, regenerate with `HOLD_BACK`.

## Branch protection
`main` is protected by the repository ruleset `protect-main`, versioned in
`.github/rulesets/main.json`: pull request required (0 approvals, merge commits only), required
checks `lint`, `test`, `secrets`, `stack`, `e2e-tiny` (from T2.15), `airflow` (from T3.2) and
`infra` (from T4.1) from GitHub Actions, no force pushes, no deletion, no bypass actors. `airflow`
always reports: when nothing it covers changed, it passes after its first step.

- **Show what applies to main:** `gh api repos/logn1602/hirestream/rules/branches/main`
- **Find the ruleset id:** `gh api repos/logn1602/hirestream/rulesets --jq '.[] | "\(.id) \(.name)"'`
- **Reapply after editing the file:** `gh api -X PUT repos/logn1602/hirestream/rulesets/<id> --input .github/rulesets/main.json`
- **Recreate from scratch:** `gh api -X POST repos/logn1602/hirestream/rulesets --input .github/rulesets/main.json`
- **Emergency disable** (admin only; re-enable straight after):
  `gh api -X PUT repos/logn1602/hirestream/rulesets/<id> -f enforcement=disabled`

**Symptom:** every PR shows a check as "Expected", with "Waiting for status to be reported", and can't merge.
**Cause:** a CI job was renamed or removed, so the required check name never reports.
**Fix:** rename a job in `ci.yml` and the context in `main.json` in the same PR, then reapply the
ruleset once it merges. Adding a required check (`e2e-tiny` in T2.15, `airflow` in T3.2, `infra`
in T4.1) follows the same path and is a decision of its own. A required job must report on every
pull request: a job skipped by a workflow-level `paths` filter never does, and blocks the merge.
So `equality-tiny` and `drills-tiny`, which run only after the merge (`equality.yml`,
ADR-0050; `drills.yml`, ADR-0057), are never required checks.

## Pipeline runs

### Backfill (T3.3; ADR-0049)
`hirestream_backfill` runs the daily chain in bulk for the simulated day of its logical date: a
new ATS baseline, every silver source rebuilt from all of its bronze, gold in full, and every
warehouse table replaced, then the gates for that day and the run's summary. It is how a freshly
generated lake is built; `hirestream_daily` carries on from the next day, incrementally.

- **From nothing, at dev** (`make airflow-up` done, `.env` holding the `AIRFLOW_*` keys):

  ```bash
  make generate PRESET=dev                # replaces data/lake and the ats-db
  make airflow-backfill DATE=2025-12-31   # the window's last day
  uv run --env-file .env hirestream metrics check-ground-truth
  ```

  Without Airflow, `uv run --env-file .env hirestream run pipeline --mode bulk` does the same
  (The whole pipeline, below).
- **The range:** a bulk run reads everything bronze holds, so it covers the lake from its first
  day, whatever the logical date. The date is the day the gates judge: give the window's last
  day, the generator's `sim_end`.
- **Run it again:** `make airflow-backfill DATE=D CLEAR=1` reruns the day's latest run under its
  run id, `backfill-<day>-<8 hex>`: silver and gold find their runs finished, the gates check
  again, and the load replaces the warehouse's tables. To rebuild from bronze again (after a fix
  to a transform), `make airflow-backfill DATE=D RERUN=1` runs the day again later on the same
  day, under a new run id, so every step runs (ADR-0055). Either works only for the latest day
  (A refused run, below): once daily runs have run, give the latest of their days, and start it
  while no daily run is going, since the two DAGs' runs don't wait for each other.
- **It equals the daily runs.** Built day by day from the lake's first day to the last day bronze
  holds (late deliveries land up to a week after `sim_end`), `hirestream_daily` gives the same
  silver, quarantine and gold tables. `make equality` checks that at tiny, in about 26
  minutes on a laptop (`HIRESTREAM_TEST_ATS_DSN`, as for `make e2e`).
- **In CI it runs after the merge** (`.github/workflows/equality.yml`, ADR-0050): 42 to 62
  minutes, depending on the runner, on a push to main that changes what builds the lake, every
  night at 07:23 UTC, and on demand. It never runs on a pull request and is not a required
  check. The step stops itself after 90 minutes, as a failure with an error line: GitHub would
  report a job past its own `timeout-minutes` as cancelled, like a run replaced while waiting.
  - **Check a branch before its merge:** `gh workflow run equality.yml --ref <branch>`, then
    `gh run watch` on the run it starts.
  - **Runs on main:** `gh run list --workflow equality.yml --branch main`. A failed run that
    `docs/PROGRESS.md` doesn't name by its run id is the next task, ahead of the next unchecked
    one (`/next-task` checks); the fix's PROGRESS row names every run it answers. The suspects are
    the commits since the last run that passed.
  - **The nightly stopped running:** GitHub disables a public repository's schedules after 60
    days without activity. Re-enable the workflow in the Actions tab, or
    `gh workflow enable equality.yml`.
- **`make equality` fails with tables listed:** those tables differ between the two builds. Rerun
  the test with a breakpoint after the builds (`tmp_path` keeps both lakes) and compare the
  tables' rows; a difference is an incremental path that misses a change (a touched partition
  not recorded, a trailing window too short) or a bulk path that keeps something the daily runs
  drop. Fix the transform, never the comparison.

### The whole pipeline (T2.15; ADR-0037)
One command runs the daily chain for a day, each step in a process of its own and all under one
run id: the ATS extract, the HRIS landing check, silver for each source, the silver gate, gold,
the gold gate, the load, the warehouse gate and the metrics views. Then, whatever happened, it
publishes the run's summary (A failed run, below).

- **From nothing, at dev** (the stack up, `.env` filled in):

  ```bash
  make pipeline PRESET=dev   # SEED=N for another seed
  ```

  It replaces the lake's source data and the ats-db with a new backfill, runs the chain in bulk
  mode, then checks the warehouse against the backfill's ground truth (Metrics, below). Then
  `make dashboards` shows the result.
- **One day:**

  ```bash
  uv run --env-file .env hirestream run pipeline --date 2025-12-31 [--mode bulk] [--run-id R]
  ```

  - The run is as of the next midnight (UTC), so the gates judge that day. Without `--date`, the
    day is the last one the lake's generator run simulated.
  - `--mode bulk` rebuilds everything: a new ATS baseline, each silver source from all of its
    bronze, gold in full, every warehouse table replaced. Use it for a freshly backfilled lake's
    first run: incremental silver takes only what arrived in the 48 hours before the run.
- **What it prints:** each step's command (`== silver-hris: hirestream run silver ...`), the
  step's own output, its outcome (`== silver-hris: ok in 28.8 s`), then a table of every step.
- **"run pipeline: dq-silver failed; not run: gold, ..."** (exit 1): a step failed, and nothing
  after it ran. A gate that fails prints its alerts above the table (and sends them to Slack).
  Find the check under DQ alerts, fix the cause, and run the pipeline again: each step is
  idempotent, so what already ran builds the same tables again.
- **"pass --date: ... holds a, b"** (or "holds none"): the lake holds several generator runs, or
  none. Name the day, or regenerate (`--overwrite` replaces earlier runs' folders too).
- **One step:** `--step silver-ats` (with `--run-id`, which the gates judge by) runs only that
  step of the day's chain. It is what each task of `hirestream_daily` runs (below).

### A day through Airflow (T3.2; ADR-0046)
`hirestream_daily` runs the same chain as `run pipeline`, a task per step, for the simulated day
of the run's logical date. It has no schedule: trigger it for a day. The four silver sources run
side by side (two tasks at a time), the ATS's after its extract and the HRIS's after its landing
check, and a gate that fails stops every task after it.

- **After a backfill** (above), the next simulated day, once its data has landed
  (`hirestream_live_tail` triggers these as it lands the days, below):

  ```bash
  make airflow-daily DATE=2026-01-01
  ```

  `make airflow-daily` triggers the run through the scheduler, waits for it, and prints each
  task's state and the logs of any that failed. The run is incremental: each silver source takes
  what is new since its last run (a stream the 48 hours before the run, HRIS the snapshot dates up
  to the day), and gold what silver touched. A daily run can also start on an empty lake, from its
  generator's first day: the first extract is a full one.
- **From the UI:** Trigger DAG, and set the logical date to the day at 00:00 UTC. A run triggered
  without a logical date fails at once: "trigger it with a logical date".
- **One run per logical date:** Airflow refuses a second run with the same logical date. To run
  a day again under its run id, clear its latest run: `make airflow-daily DATE=D CLEAR=1`, or
  Clear in the UI. The cleared run keeps its run id, `daily-<day>-<8 hex>`, so silver and gold
  find their runs finished and skip, each gate checks again under a new attempt, and the load
  and the metrics views run again. The tables come out the same. Two limits:
  - a clear reads no new data: a corrected file that lands after the run's silver tasks is read
    by the next run, or by the day again under a new run id (below);
  - only the latest run can run again. Once a later run has started, every task of an earlier
    run is refused before it writes, whether the whole run is cleared or one failed task (A
    refused run, below). T3.6's drill found that such a clear published an ATS silver rebuild
    under the earlier run's name, then failed with a `FileExistsError` (ADR-0054).
- **The day again under a new run id** (T3.8; ADR-0055): `make airflow-daily DATE=D RERUN=1`
  triggers `hirestream_daily` for D at the current time of day (UTC), which Airflow takes as
  another logical date and the DAG as the same simulated day. The run gets a run id of its own,
  reads what has landed since, such as a corrected HRIS file, and publishes it, with a summary
  of its own beside the first run's. From the UI: Trigger DAG, with the logical date set to the
  day at a later time, such as 06:00 UTC. Only the latest day can run again (A refused run,
  below), and the run waits for a daily run that is going. Through a local scheduler at tiny,
  the window's last day ran again in 84 s, and `CLEAR=1` then cleared the rerun, the day's
  latest run, which passed again in 65 s.
- **A run id** is the same for every task of a DAG run, retries and clears included: the gates
  judge the silver runs that share it. Find it in any task's log, on the line `run_id=daily-...`.
- **A task fails:** it retries twice, after 1 and then 2 minutes. A gate that fails on the data
  fails each try, each attempt recorded; the alerts are in its log and in Slack. Fix the cause,
  then clear the failed task (Clear, "downstream" on) so it and everything after it run again,
  while its run is the latest. When the fix is new source data, such as a corrected HRIS file,
  the clear won't read it: the next run does, or the day again under a new run id (above).
- **`publish_run_summary`** runs last in every run, after a failure too: it is the run's
  teardown (ADR-0048). It doesn't decide the run's state: a failed run stays failed, and a
  summary that can't publish shows as a failed task in a run that kept the chain's state. Its
  log shows what it published (A failed run, below).
- **Any command, as a task runs it:** `make airflow-cli ARGS="dq run --layer silver --as-of
  2026-01-01T00:00:00Z --run-id R"`, from `/opt/hirestream` in the scheduler.

### The live tail through Airflow (T3.4c; ADR-0053)
`hirestream_live_tail` lands a held-back lake's days as they happen, one simulated day a minute,
and triggers `hirestream_daily` for each day it lands. Phase 3's exit runs it for 14 days.

- **From nothing, at dev** (`make airflow-up` done):

  ```bash
  make airflow-cli ARGS="generate backfill --preset dev --hold-back-days 14 --overwrite"
  make airflow-backfill DATE=2025-12-17     # the last landed day: sim_end - 14
  make airflow-live-tail DATE=2025-12-31    # land through the window's end
  make airflow-cli ARGS="metrics check-ground-truth"
  ```

  The first command replaces the lake's source data and the ats-db, as `make generate` does.
  It takes about an hour: the backfill 5 min, the tail 14 min, then the 21 daily runs at 2 to 3
  min each, the last ending about 53 min after the tail starts (T3.4c's run).
- **What it does:** the DAG's one task, `land`, runs `hirestream generate live-tail --through
  <logical date> --trigger-dag hirestream_daily` in the scheduler. Each landed day triggers that
  day's daily run, named `live_tail__<day>__<generator run>`. The window's last day also lands
  the lines that arrive in the following days (up to 5 at tiny, 7 at dev), and triggers a daily
  run for each of those days too, so the pipeline sees every line. Daily runs run one at a time
  and start in the order they were triggered, so they fall behind the tail and catch up after it.
- **`make airflow-live-tail DATE=D`:** unpauses `hirestream_daily`, triggers the tail for D,
  waits for it and prints its log, then waits for every daily run created since and prints a
  line per run (day, state, seconds). It exits 1 if the tail or any of those runs failed.
  `PACE=0` lands the days back to back; `TIMEOUT=S` sets the wait (default 4 hours).
- **From the UI:** Trigger DAG on `hirestream_live_tail` with the last day to land as the logical
  date; `seconds_per_day` empty keeps one a minute. Unpause `hirestream_daily` first.
- **The tail failed:** fix the cause, then `make airflow-live-tail DATE=D CLEAR=1` (or Clear in
  the UI): the cleared task lands what is left. A day the stopped tail had triggered but not
  recorded is landed again with the same files, and its daily run is the one already triggered.
- **A daily run failed:** the tail goes on landing, as a source would, and later runs still run,
  one at a time. Once a later run has started, the failed one can't run again (A refused run,
  below): fix the cause, and the next run that passes publishes what the failed one held back,
  as T3.6's drill shows. While the failed run is still the latest, clear its failed task,
  downstream on (A failed run, below). A gate that failed on a source file's data waits for a
  corrected file instead, which the next run reads, or the day again under a new run id while
  it is the latest (A day through Airflow, above; Drills, `hris_partial_file`).
- **Symptom:** `hirestream_daily is paused`. **Fix:** `make airflow-live-tail` unpauses it; from
  the UI, unpause it, then clear the tail.
- **Symptom:** `hirestream_daily already has a run for D that isn't live_tail__…`. **Cause:** a
  run for that day from another lake (an earlier tail or `make airflow-daily`), since Airflow
  keeps one run per logical date. **Fix:** delete those runs (Browse, Dag Runs), or start Airflow
  over (Airflow, above), then clear the tail.
- **Symptom:** `Airflow at … refused admin's sign-in: HTTP 401`. **Cause:** the admin's password
  in Airflow isn't `.env`'s `AIRFLOW_ADMIN_PASSWORD` (`airflow-init` creates the admin only when
  it is missing). **Fix:** reset it (Airflow, above).
- **Alerts on the days after the window:** those days carry only late lines, so their gates warn
  or fail without blocking, and each result alerts (to Slack too, with a webhook): S-HR-01 (no
  HRIS snapshot), S-JB-06 (no job board events dated that day), S-SCH-05 (no scheduling line for
  over 26 h), at times S-JB-07 (a few copies among a few dozen lines). Expected; nothing to fix.
- **Memory and slots:** the tail holds one of the scheduler's two task slots while it runs, so
  daily runs go one task at a time until it ends. At dev the scheduler peaked at 3.0 GiB then,
  and the bulk backfill before it at 3.8 GiB.

### A failed run
Every run ends by publishing its summary into the warehouse (T3.2d; ADR-0048):
`publish_run_summary` in Airflow, the last step of `run pipeline` locally. When the run failed,
the summary sends one alert, to the console and to Slack:

```
RUN FAILED daily-20250330-1a2b3c4d for 2025-03-30 (incremental): ingest-hris failed; not run: silver-hris, dq-silver, ... · docs/RUNBOOK.md#a-failed-run
```

- **Find the cause:** the failed step's own output (its task's log in Airflow, the lines above
  `== <step>: failed` locally). A gate that failed also sent its checks' alerts: start from
  those, under DQ alerts below. Pipeline Health lists the runs and the newest failures.
- **In the warehouse:**

  ```sql
  SELECT * FROM ops.pipeline_runs ORDER BY finished_at DESC LIMIT 5;
  SELECT position, step, state FROM ops.pipeline_run_steps WHERE run_id = '<run id>' ORDER BY 1;
  ```

  `pipeline_run_silver` and `pipeline_run_quarantine` hold what each silver run of the run read,
  wrote and quarantined, by reason.
- **Do:** fix the cause, then clear the failed task with its downstream tasks (Airflow), or run
  `run pipeline` again with the same `--run-id`, while the run is the latest: the chain refuses
  a rerun behind a later run (A refused run, below). The summary publishes again over the run's
  rows.
- **The cause is a source file silver has read** (a gate failed on its data): a rerun under the
  same run id finds silver finished and won't read a correction. Land the corrected revision;
  the next run reads it and publishes what the failed runs held back. To publish sooner, run
  the latest day again under a new run id: `make airflow-daily DATE=D RERUN=1` (A day through
  Airflow, above), or `run pipeline --date D` without `--run-id` where there is no Airflow
  (Drills, `hris_partial_file`).
- **"the run's summary wasn't published"** (`run pipeline`), or `publish_run_summary` failed:
  the warehouse was unreachable, or its DDL couldn't be applied. Bring the warehouse back and
  clear `publish_run_summary` alone, or publish by hand:

  ```bash
  uv run --env-file .env hirestream run summary --date D --run-id R --states '{"gold": "success", ...}'
  ```

  A step the states don't name is recorded as `not_run`.

### A refused run (T3.7; ADR-0054)
Each step of the chain first checks the lake's run register, `state/chain_runs/<generator
run>/`, which records every run when its first step starts. Before it writes anything, a step is
refused when:
- **its run isn't the latest:** another run has started since, and a rerun would rebuild silver
  over what that run published. T3.6's drill cleared an earlier day's run this way: it published
  an ATS silver rebuild under its own name, then failed with a `FileExistsError`;
- **it is a new run for a day before the latest:** it would publish older data over newer;
- **its run id was registered for another day.**

A refused step exits 1 with the reason, and its run's summary publishes nothing, so
`ops.pipeline_runs` keeps what the run did write. The summary alerts once instead:

```
RUN REFUSED daily-20250323-3e5def28 for 2025-03-23 (incremental): run daily-20250323-3e5def28 (2025-03-23) isn't the latest run: daily-20250324-8c1d0f2e (2025-03-24) started after it, and a rerun would write over what a later run published (ADR-0054); nothing was written · docs/RUNBOOK.md#a-refused-run
```

- **In Airflow,** a refused task still retries twice (SPEC §15), the four tasks with nothing
  upstream side by side, so the run ends failed, and alerts, once their retries are spent.
  Through a local scheduler at tiny, a new run for an earlier day ended failed in 278 s, and a
  clear of the backfill's run, whose tasks had run once, in 600 s: a cleared task's tries are
  numbered after its earlier ones, and each wait doubles. A clear of tasks that had already
  retried waits the 10-minute cap twice, about 20 minutes (Drills, `hris_partial_file`). The
  first try's log shows the refusal at once; marking the run failed in the UI stops it sooner.
- **Do:** leave the earlier run as it is. The next run that passes publishes what it held back:
  stream silver lists the 48 hours before its run by arrival, HRIS takes the snapshot dates
  before its day, and the ATS extract goes by watermark. To publish sooner, run the latest day
  again under a new run id: `make airflow-daily DATE=<latest day> RERUN=1` (A day through
  Airflow, above).
- **See the register:** `ls data/lake/state/chain_runs/*/`. Each record holds a run's id, day,
  mode and when it registered. A regenerated lake (`generate backfill --overwrite`) starts a
  register of its own. Like the rest of `state/`, the register only grows: deleting a record to
  let an earlier run through brings back what the refusal prevents.
- **"the chain's run register is kept per generator run, but … holds none"** (or two): the lake
  needs exactly one generator run in `_runs/`, as `run pipeline` without `--date` does.
- **"needs a local lake":** `run pipeline` runs on a local lake. The lake in S3 has a register of
  its own, which `cloud pipeline` keeps (The whole chain on AWS, below).

### End to end (T2.15; ADR-0037)
`tests/e2e/test_pipeline.py` runs `generate backfill`, `run pipeline --mode bulk` and
`metrics check-ground-truth` through the CLI, in a temporary lake and two throwaway databases. It
requires every step and gate to pass, no gold table to be empty, and the ATS and job board counts
to match the ground truth exactly.

- **CI:** the `e2e-tiny` job runs it at tiny on every pull request against a Postgres service,
  within 10 minutes. It is a required check on main.
- **Locally:** it needs a Postgres server it may create and drop databases on, like the
  integration tests (`HIRESTREAM_TEST_ATS_DSN`, ADR-0009). The stack's ats-db server will do: the
  test makes databases of its own beside `ats` and drops them afterwards.

  ```bash
  HIRESTREAM_TEST_ATS_DSN=postgresql://<ATS_DB_USER>:<ATS_DB_PASSWORD>@localhost:15432/postgres make e2e
  ```

  `PRESET=dev` runs the slow dev variant. Without the variable, `make e2e` stops and says so.
- **A failure** names the command that failed, with its exit code and its whole output. To look
  at the lake it left, run `make smoke PRESET=tiny` with `--keep-lake` (Smoke run, below).

### Smoke run (T2.15; ADR-0037)
The whole pipeline on one preset, every Spark job on Spark's default 1 GB driver heap, each step
measured. Small test inputs can't show a job running out of memory (HRIS silver did at dev and
full, ADR-0023), so this runs at dev as work goes on and at full once per phase.

```bash
make smoke PRESET=dev   # = uv run --env-file .env hirestream run smoke --preset dev
```

- **What it touches:** a lake of its own under `data/smoke/<run id>/` with a random PII salt, and
  two throwaway databases (`hs_smoke_<token>_ats`, `hs_smoke_<token>_wh`) on the stack's ATS and
  warehouse servers, dropped at the end whatever happens. The stack's `ats` and `warehouse`
  databases and `data/lake` are never touched, and no alert goes to Slack.
- **What it runs:** the generator, the chain in bulk mode with gold split into a step per table,
  then the ground-truth check.
- **The report** (`data/smoke/<run id>/report.md`, and `report.json`), per step:
  - `time`, and `peak RSS`: the step's processes together, Python and the JVM, sampled every half
    second;
  - `heap max`: the driver's maximum heap, 1,024 MiB by default;
  - `after GC`: the most the heap held after a young, mixed or full collection. It includes the
    old generation's garbage until a mixed collection takes it;
  - `after old GC`: the most after a mixed or full collection, close to the live data;
  - `full GCs`: a full collection means G1 ran out of room to copy, so the job is at its limit.
  - The GC logs are under `gc/<step>/`. The driver's is the one with the 1 GB maximum; the other
    is spark-submit's launcher.
- **When a job comes close** (a full GC, `after old GC` above about 700 MiB, or an
  `OutOfMemoryError`): change the job's plan, as ADR-0023 did for HRIS silver. Never raise the
  driver's memory to fix it. The smoke refuses to run while `config/pipeline` sets
  `spark.driver_memory`, since it would no longer measure the default.
- **A failed step** stops it: the report says "stopped: a step failed", and the step's output is
  above the table. `--keep-lake` keeps the lake to inspect (several GB at full).
- **Killed hard** (`kill -9`, a crash), it can leave its databases behind. List and drop them:

  ```bash
  docker compose -f docker/docker-compose.yml --env-file .env exec ats-db \
    psql -U <ATS_DB_USER> -d postgres -c '\l hs_smoke_*'
  # then, for each: DROP DATABASE <name> WITH (FORCE);  (warehouse-db likewise)
  ```

### Versioned silver tables (ADR-0024)
Each source's silver tables, quarantine and manifest records live in version folders, and a
pointer names the live one:

```
silver/scheduling_events/_v_<run_id>/event_date=…/   quarantine/scheduling/_v_<run_id>/…
state/bronze_manifest/scheduling/_v_<run_id>/<run_id>.json
state/current/scheduling.json      {"source": "scheduling", "version": <run_id>, "previous": …}
```

- **A bulk run** (and every ATS rebuild, and a source's first run) fills a new version named after
  its run id, then publishes it by replacing the pointer. A run that fails before publishing
  leaves the previous version live and whole. Incremental runs write into the live version. Each
  run prints `version: <run_id>`, with `(published)` when it published one.
- **Read a table from its live version's folder,** never from the table's root:
  `cat state/current/<source>.json` gives the version, and `silver/<table>/_v_<version>/` is the
  table. Spark and pyarrow both skip `_v_` folders when they scan a root, so reading
  `silver/<table>/` finds nothing. In code: `versions.live_key` or `versions.read_live`.
- **Roll back a bulk run:** the version it replaced is kept until the next publish. With no
  silver job running for the source, edit `state/current/<source>.json`: set `version` to the
  value of `previous`, and `previous` to `null` (on S3, copy the object down, edit it, copy it
  back).
  Incremental runs then continue from what that version's records say it processed.
- **Lakes from before ADR-0024** have no pointer. An incremental stream or HRIS run refuses them
  ("these tables were written before versioned tables (ADR-0024); rebuild them with --mode
  bulk"); run `--mode bulk` once per source. ATS needs nothing: with no live version it rebuilds, and the old layout is pruned.
- **`VersionConflictError`:** another run published a version of the source while this one was
  building. Check that no other job for the source is running, then rerun.
- **What stays:** after a publish, the new version and the one it replaced; everything else
  under the source's folders is deleted.
- **Spark's "All paths were ignored" warning** no longer prints. Spark logged it for every read
  of a `_v_` folder, because the name starts with `_`, and then read the folder anyway. The
  session drops that one message (`session.drop_ignored_paths_warning`). The `DataSource`
  logger's other warnings still print, so a warning from it now means something else.

### Silver from stream bronze (T2.2b, T2.3; ADR-0019, ADR-0020)
Every command below takes `--source scheduling` or `--source jobboard`; the examples use
scheduling. Each source has its own table, quarantine and manifest, so they run independently.

- **Rebuild a source from all of its bronze.** Do this on first use, and after `make generate`
  replaces bronze:

  ```bash
  uv run hirestream run silver --source scheduling --mode bulk
  ```

  It builds a new version of `silver/scheduling_events`, `quarantine/scheduling` and
  `state/bronze_manifest/scheduling` (for the job board: `silver/jobboard_events`,
  `quarantine/jobboard`, `state/bronze_manifest/jobboard`) from everything, then publishes it
  (above). Bronze is never touched. Tiny takes about 45 s for scheduling and about 3 min for the job board (178k
  lines in 2,225 objects). At seed 1602 on a 10-core Mac, on Spark's default 1 GB heap,
  scheduling takes 24 s at dev and 42 s at full, and the job board 42 s at dev and about 4 min
  at full (ADR-0019, amended 2026-11-30).
- **Process what is new:**

  ```bash
  uv run hirestream run silver --source scheduling --as-of 2025-03-02T00:00:00Z
  ```

  It lists the 48 h of hour prefixes before `--as-of` (`listing_window_hours` in
  `config/pipeline/`) and skips objects a manifest record lists. Without `--as-of` it uses the
  current hour, which finds nothing in a lake of historical data.
- **What a run prints:** objects, lines, `written`, `duplicates` and `quarantined` by reason. `lines`
  always equals written + duplicates + quarantined; that is X-01's reconciliation. The `dedup:`
  line gives the tasks the deduplication's sort was spread over, one per 2 MiB of the batch's
  bronze and at least one per core.
- **Retrying:** run the same command with the same `--run-id`.
  - **The run had finished:** it says "already finished: nothing to do".
  - **It crashed before its commit:** the retry processes the same objects again. Rows and
    quarantine lines already written are not added twice.
- **`BronzeChangedError`:** an object a manifest record lists now has a different size or mtime.
  Bronze is append-only, so something rewrote it, almost always a regenerated lake. Rebuild with
  `--mode bulk`.
- **`unexpected bronze key`:** a file under `bronze/<source>/` is outside the
  `yyyy=/mm=/dd=/hh=/<object>` layout. Move it out. Names starting with `_` or `.` are ignored.
- **State on disk:**
  - `state/bronze_manifest/<source>/_v_<version>/<run_id>.json` is the run's record: objects,
    counts and touched partitions.
  - `state/touched_partitions/<run_id>/<source>.json` is what gold reads.
  - Both are write-once. `state/current/<source>.json` names the live version.

### ATS extract (T2.4a; ADR-0021)
Needs the ats-db (`make up`) and `.env`.

- **Extract what changed:**

  ```bash
  uv run --env-file .env hirestream ingest ats
  ```

  It reads all five tables in one snapshot and lands each table's new rows in
  `bronze/ats/<table>/extract_ts=YYYYMMDDTHHMMSSZ/`. Each line it prints shows a table's rows, what
  they were pulled after (`updated_at` minus the 24 h overlap, or `change_id`), and the new
  watermark. The first extract into an empty lake pulls everything (`mode=full`).
- **After `make generate`:** an incremental extract refuses with "the ats-db tables were recreated
  … run `hirestream ingest ats --full`". The generator replaced the database, so the old
  watermarks no longer apply. Run:

  ```bash
  uv run --env-file .env hirestream ingest ats --full
  ```

  That starts a new baseline. Earlier extracts stay in bronze, which is append-only, and ATS silver
  (T2.4b) ignores everything before the latest full extract.
- **The rows repeat on every run:** that is the overlap. Rows updated in the 24 hours before
  each watermark are pulled again on purpose, and silver drops the duplicates. A day the live tail
  commits holds rows up to about 13.5 h older than rows already extracted, which is why it is 24 h
  (ADR-0052).
- **"extracts are at least a second apart":** two extracts started in the same second. Run it
  again.
- **A crash mid-extract:** nothing moved. The watermark record is written last, so a retry pulls
  from the same watermarks. Directories without a record are orphans, and nothing reads them.
- **State on disk:** `state/ats_watermarks/<extract_ts>.json`, write-once, one per extract. The
  latest one holds the current watermarks.
- **Speed:** tiny's 17.7k rows take about 15 s, mostly Spark starting up. Full's 2.39 M rows take about 45 s, and
  an incremental extract with nothing new about 20 s.

### ATS silver (T2.4b; ADR-0022)
Needs at least one committed extract (`ingest ats`) and the PII salt (below).

- **Build or bring up to date:**

  ```bash
  uv run --env-file .env hirestream run silver --source ats
  ```

  It rebuilds `silver/ats_candidates`, `ats_requisitions`, `ats_applications`, `ats_offers` and
  `ats_stage_changes` from the current baseline (the latest full extract and every incremental
  after it) into a new version, and publishes it (above). When no extract has arrived since the last run, it says "nothing new: tables
  unchanged" and rewrites nothing. `--mode bulk` always rebuilds. `--as-of` is recorded but
  doesn't change what is read.
- **What a run prints:** the baseline and how many of its extracts are new, then per table the
  rows written, the rows read and how many were superseded (overlap copies and older versions).
  `read` always equals written + superseded.
- **After `make generate` and `ingest ats --full`:** the next silver run sees a new baseline,
  rebuilds from that extract alone, and reports "a new baseline". Rows the old source had and the
  new one doesn't are gone from silver.
- **"bronze holds N … rows for the baseline, but its extract records say M":** a committed
  extract directory was changed. Bronze is append-only, so find what wrote into it. To recover,
  take a new baseline with `ingest ats --full`.
- **"no committed ATS extract":** run `ingest ats` first.
- **Retrying:** the same command with the same `--run-id`. A finished run says "already finished:
  nothing to do". A crashed one rebuilds again, with the same result.
- **State on disk:** `state/bronze_manifest/ats/_v_<version>/<run_id>.json` (the run's record),
  `state/touched_partitions/<run_id>/ats.json` (what gold reads), both write-once, and
  `state/current/ats.json` (the live version).
- **Speed:** at full (2.39 M rows), a rebuild takes about 3 minutes on this VM, most of it
  writing stage changes' 548 `change_date` partitions. A run with nothing new takes about
  20 s, mostly Spark starting.

### HRIS landing (T3.2c; ADR-0047)
Checks that silver can read a day's HRIS export, before it does. It copies nothing: the
generator writes the export straight into `bronze/hris/`. No Spark, no `.env`, no record.

- **Check a day:**

  ```bash
  uv run hirestream ingest hris --date 2025-12-31
  ```

  It reads the latest revision under `bronze/hris/snapshot_date=2025-12-31/`, which is the file
  silver reads for the day, and prints its rows, any header name the alias map renames (`mgr_id
  -> manager_id`), and the earlier revisions it supersedes. About 0.3 s at every preset.
- **"nothing filed under ..."** (exit 0): the HRIS sent nothing for that day. The day's chain
  goes on, and S-HR-01 warns at the silver gate (below). The generator skips one day a year on
  purpose (ADR-0005).
- **A failed check** (exit 1) stops the day before `silver_hris`, and with it the silver gate
  and everything after. The message names the file:
  - "the file is empty": silver's listing would skip it, so the day would be read from an
    earlier revision or not at all;
  - "not a gzip file of UTF-8 text that reads to its end": a truncated or corrupt upload;
  - "the first line isn't a header": the first line doesn't name `snapshot_date`,
    `employee_id` and `employment_status` after the alias map, so it is data or a header silver
    can't read a row by. "names ... more than once" is a header with a repeated column;
  - "unexpected HRIS file" or "the file name's date isn't its folder's": a file outside the
    layout.
- **Do:** ask the HRIS for a corrected file and land it beside the broken one as
  `employees_YYYYMMDD_r2.csv.gz` (then `_r3`, ...); never rewrite a file in place. Then clear the
  day's `ingest_hris` task with its downstream tasks (or run `run pipeline` again). The landing
  passes on the new revision, and silver builds the day from it.
- **A short file passes:** the landing doesn't count rows. S-HR-02 compares the day with the
  one before at the silver gate, and blocks (the `hris_partial_file` drill, T3.6).

### HRIS silver (T2.5; ADR-0023)
Needs HRIS bronze (`make generate`) and the PII salt (below).

- **Build or bring up to date:**

  ```bash
  uv run --env-file .env hirestream run silver --source hris
  ```

  Each snapshot date with a new file is rebuilt from that date's latest revision, in both
  `silver/hris_snapshots` and `quarantine/hris` (in the live version). Dates with nothing new are
  left alone. `--mode bulk` builds a new version from every date and publishes it (above). `--as-of` is
  recorded but doesn't change what is read.
- **What a run prints:** new, read and superseded files; data lines; rows written; identical
  copies collapsed; rows quarantined, by reason. Lines always equal written + collapsed +
  quarantined.
- **A correction:** land it beside the original as `employees_YYYYMMDD_r2.csv.gz` (then `_r3`,
  …) and run again. It replaces that date entirely; the original stays in bronze and the run
  record lists it under `superseded`. Never rewrite a file in place.
- **"changed in place":** a file a run already processed has a new size or mtime (usually `make
  generate` replaced bronze). Rebuild with `--mode bulk`.
- **"it has no header" / "names … more than once":** the latest revision for that date can't be
  read. Land a corrected revision for the date; it supersedes the broken file, and the next run
  builds from it.
- **"unexpected HRIS file":** something other than `employees_YYYYMMDD[_rN].csv.gz` is under
  `bronze/hris/snapshot_date=…/`. Find what wrote it.
- **Reading the quarantine:** `quarantine/hris/_v_<version>/snapshot_date=…/` holds no raw line (it would hold
  names and an email). `_source_file` and `_source_line` locate it in bronze; `employee_id` says
  whom it concerns. CONFLICTING_DUPLICATE means that employee is missing from that date in
  silver.
- **Retrying:** the same command with the same `--run-id`. A finished run says "already finished:
  nothing to do"; a crashed one rebuilds the same dates.
- **State on disk:** `state/bronze_manifest/hris/_v_<version>/<run_id>.json` (the run's record: files,
  superseded files, counts, each file's unknown and missing columns) and
  `state/touched_partitions/<run_id>/hris.json` (the rebuilt `snapshot_date`s, for gold).
- **Speed (a 10-core Mac, 1 GB heap):** a bulk rebuild takes about 9 s at tiny, 24 s at dev and
  163 s at full (14.3 M rows). A run with nothing new takes 3 to 5 s. Silver at full is 1.1 GB,
  most of it email hashes, which don't compress.

### Gold (T2.6 to T2.10, T2.16; ADR-0025 to ADR-0029, ADR-0038)
Gold reads silver only, so it needs no salt. `dim_date` needs the generator's run manifest
(`make generate`); `dim_requisition` and `dim_candidate` need ATS silver, `dim_employee` HRIS
silver, and the facts scheduling and job board silver too. DATA_MODEL.md describes every table.

- **Build every gold table:**

  ```bash
  uv run hirestream run gold
  ```

  Each table is built into `gold/<table>/_v_<run_id>/`, checked (keys, grain), and published by
  replacing `state/current/gold/<table>.json`, one table at a time, dimensions before facts.
  `--tables dim_date,dim_candidate` builds only those.
- **Incremental, the default** (DATA_MODEL, "Reprocessing window"): each table reprocesses what
  silver touched since its last build, plus the trailing `--reprocess-days` (7, from
  `config/pipeline/`):
  - `dim_employee` folds from the earliest snapshot date HRIS silver rebuilt, and
    `fct_employee_movement` is rebuilt from it;
  - `fct_application_pipeline` recomputes the touched applications and merges them into a new
    version;
  - `fct_jobboard_event` rewrites the touched dates inside its live version, which stays live
    (nothing is published), and `agg_jobboard_req_daily` is rebuilt from it;
  - the four T2.6 dimensions and `fct_interview` rebuild in full every run.
- **`--mode full`** rebuilds everything from silver. Use it after changing a gold rule; a
  first build, a new ATS baseline (for the pipeline) or a new job board silver version (for its
  fact) does it on its own.
- **What a run prints:**
  - per table, its rows and version, with `(published)` when this run published it;
  - the inputs: the simulation window, the ATS silver version with the newest change its
    extract saw (`data as of`, which an open requisition's `days_open` counts to), the HRIS and
    scheduling silver versions;
  - per fact, what it found: where `dim_employee` folded from and its clamped effective dates;
    movements by type; applications recomputed and updated, by outcome; interviews by final
    status with the feedback medians (HT1's ratio); suspected bot events by rule and unresolved
    keys.
- **Read a gold table** from its live version, as for silver: `cat
  state/current/gold/dim_candidate.json` gives the version, and `gold/dim_candidate/_v_<version>/`
  is the table.
- **When to rerun:** after any silver run that rebuilt something, and after `make generate` (a
  new window for `dim_date`). Extracting unchanged data again (`ingest ats --full` on the same
  ats-db) gives the same gold: `days_open` counts to the data's newest change, not to when the
  extract ran.
- **A lake from before T2.16** (ADR-0038): its live `dim_employee` has no `role_start_date`, so
  the next build of it runs in full, once, and its run record says `"since": null`. The
  warehouse adds the column at its next load.
- **"no ATS silver yet":** run `ingest ats`, then `run silver --source ats`. Likewise for the
  other sources: build silver first.
- **"needs the simulation window from exactly one generator run":** `_runs/` holds no run
  manifest, or several. `make generate` leaves exactly one.
- **A `GoldKeyError`** (for example "1 row(s) with a req_id have requisition_sk -1, the unknown
  member's key", "share a candidate_sk", or a fact with two rows for one grain key, G-APP-01
  and G-INT-01):
  - the table was not published, and the old version stays live;
  - a real natural key hashed to -1, or two hashed to the same key (xxhash64; about 6 in a
    billion at full);
  - or silver let a null or duplicate natural key through. Look at the silver rows first.
  - A collision needs a code change (ADR-0025); don't edit the pointer by hand.
- **A `GoldCheckError`** (feedback submitted before its interview ended, G-INT-02): a fact broke
  a rule its ADR fixes. Nothing was published. Look at the silver rows it names; a fix is a
  code change.
- **`VersionConflictError`:** another gold run published the same table while this one built it.
  Check that no other gold job is running, then rerun.
- **Retrying:** the same command with the same `--run-id`. A finished run says "already finished:
  nothing to do" and prints what it built. A crashed one keeps the tables it had published and
  builds the rest; a job board date it was rewriting is written again whole.
- **State on disk:**
  - `state/gold_runs/<run_id>.json`, write-once: per table, its version, rows, `published` and
    what its build found; the inputs and the silver runs each fact has seen; mode, as-of and
    reprocess days;
  - `state/current/gold/<table>.json`: each table's live version.
- **Speed and memory:** `make smoke` measures each table alone (Smoke run, above).

### Warehouse load (T2.12a; ADR-0032)
Gold into the local Postgres warehouse (`warehouse-db`, `make up`). It reads gold's live versions
with pyarrow, so it needs no Spark and no salt, only the lake and the warehouse's `.env` keys.

- **Load every gold table:**

  ```bash
  uv run --env-file .env hirestream load --target postgres
  ```

  - `--tables dim_date,fct_interview` loads only those, in gold's order.
  - The warehouse comes from `HIRESTREAM_WAREHOUSE_DSN`, else from the `WAREHOUSE_DB_*` keys,
    which `--env-file .env` brings in. No message prints the password.
  - The DDL in `sql/ddl/postgres/` is applied first, every time; each statement is idempotent.
    A column gold gained later (T2.16's `role_start_date`) is added there, at the table's end.
- **What it does, per table, in one transaction:**
  - it compares the live version's files with what the warehouse holds (`ops.load_state`);
  - it copies what changed into `staging.<table>`;
  - it merges (the dimensions and `fct_application_pipeline`), reloads the changed dates
    (`fct_jobboard_event`), or replaces the table (the other facts);
  - it verifies against the Parquet, then commits and runs `ANALYZE`.
- **What it prints:** a line per table: `merged`, `replaced`, or `N dates loaded, M dropped`,
  the rows afterwards and `· verified`; or `unchanged` when the table's files hadn't changed.
- **Speed (a 10-core Mac, dev):** all ten tables, including 1,766,800 job board events, in 13 s.
  Nothing new: 2 s. One date gold rewrote: 1 s.
- **"doesn't match its Parquet"** (exit 1):
  - The table's load rolled back, so the warehouse kept its last good data. The attempt is in
    `ops.load_audit` with status `mismatch` and the details: rows, or a column's values and sum.
  - Usual cause: something changed the warehouse table outside the load. Rows a load didn't
    touch are counted, not reloaded.
  - **Do:** find what wrote to the table, then reload it in full from its Parquet:

    ```bash
    uv run --env-file .env hirestream load --target postgres --tables <table> --full
    ```
- **"no live version":** build gold first (`run gold`).
- **"no warehouse configured":** set the keys in `.env` (`.env.example` lists them) and run with
  `--env-file .env`, or set `HIRESTREAM_WAREHOUSE_DSN`.
- **DQ results:** each load also copies every DQ attempt the lake recorded and the warehouse
  lacks into `ops.dq_results` ("dq results: N attempts loaded"), so the silver and gold gates'
  results arrive with the load that follows them. The warehouse gate, which runs after the load,
  copies them itself once its alerts are out ("dq results: N attempts copied to the warehouse",
  ADR-0037). If it can't, it exits 1 and the next load brings them in.
- **State in the warehouse:**
  - `ops.load_state`: per table and partition, the gold version and the fingerprint of the
    files loaded;
  - `ops.load_audit`: one row per table per load attempt, with what was loaded and the checksum;
  - `ops.dq_results`: every DQ result, by run, layer and attempt.

### Metrics (T2.13; ADR-0034)
The metrics are views in the warehouse's `metrics` schema, one per metric, defined in
`docs/METRICS.md` and written in `sql/metrics/`.

- **Create or update them** (after a load, or after changing a file):

  ```bash
  uv run --env-file .env hirestream metrics refresh
  ```

  It applies the warehouse DDL, then every metrics file, in one transaction, and lists the views.
  They are plain views, so a load needs no refresh to show new data.
- **Read one:** `SELECT * FROM metrics.m07_offer_acceptance`. A percentile metric (M01, M02, M04,
  M05) has a row per unit: take `percentile_cont` over the cut you want. A ratio metric has its
  counts per period and cut: sum them, then divide.
- **"relation gold.<table> does not exist"** can't happen after a refresh, which creates the
  tables first; an empty warehouse gives empty views.
- **Check them against the ground truth** (ADR-0035):

  ```bash
  uv run --env-file .env hirestream metrics check-ground-truth
  ```

  - It reads `_runs/<run_id>/ground_truth.json` (the lake's only run; `--run-id` names another)
    and grades each check `pass`, `warn`, `fail` or `not checked`, then exits 1 on a failure.
  - **A failed exact check** (ATS counts, `streams.jobboard`): something lost or
    added rows between the source and the warehouse. Each line names the cells that differ.
    Look at the matching silver and gold rows; a lake changed by hand, as the T2.10 dev lake was,
    fails `streams.jobboard` by exactly what was added.
  - **`workforce`** passes a month when M09 is within its bounds (ADR-0041), and names each
    listed change gold has no movement for, with the reason: `first_snapshot` and
    `no_snapshot` ones always, a shared transition when another type won it. **Failing:** a
    month outside its bounds lost or invented a movement that isn't on the list; match the
    month's transfers or promotions in `gold.fct_employee_movement` against the generator's
    events by employee and day. Two transfers of one employee on one day are never listed: a
    generator defect (ADR-0040).
  - **A warning** is a hidden truth the generator itself didn't realize at this size (tiny's
    HT3 and HT4): nothing for the warehouse to recover.
  - **HT3's line** shows the warehouse's applications and employee-days, long and short in role,
    beside the truth's. They differ by about a day per hire and transfer (ADR-0038).
  - **HT3 failing with "active versions have no role start":** the warehouse's `dim_employee`
    came from a gold build older than T2.16. Run `run gold --tables dim_employee`, which
    rebuilds it in full on such a lake, then load it again.

### Dashboards (T2.14; ADR-0036)
Metabase's HireStream WBR and Pipeline Health dashboards, built over the `metrics` views.

- **First time:** set `METABASE_ADMIN_EMAIL` and `METABASE_ADMIN_PASSWORD` in `.env` (Metabase
  asks for at least 6 characters with a digit), then, with the stack up and the warehouse
  loaded and refreshed:

  ```bash
  make dashboards   # = uv run --env-file .env hirestream dashboards bootstrap
  ```

  It completes Metabase's setup with that admin, registers the warehouse, and builds both
  dashboards in the HireStream collection. Open `http://localhost:3000` and sign in as the admin.
- **After changing a question or the layout** (`src/hirestream/dashboards/questions.py`), run
  it again. It updates everything in place by name and prints what it created and archived. New
  data needs no re-run: the questions read plain views.
- **It overwrites hand edits** to its own questions. The HireStream collection belongs to it,
  and a question or dashboard there that the repository no longer defines goes to the trash.
  Keep your own work in another collection.
- **"can't sign in as <email>"**: Metabase keeps the admin of its first setup, so `.env` no
  longer matches it. Put the old credentials back, or reset Metabase (its state is disposable):

  ```bash
  docker compose -f docker/docker-compose.yml --env-file .env rm -sf metabase
  docker volume rm hirestream_metabase-data
  make up && make dashboards
  ```

- **"2 objects named ..."**: two collections, questions or dashboards share a name the bootstrap
  matches by. Archive the extra one in Metabase and run it again.
- **Empty charts:** the windows end at the data's newest event, not today, so they are empty
  only when the warehouse is. Load it (`hirestream load`) and refresh the views.
- **Screenshots** (`docs/img/`):
  1. `uv run --env-file .env hirestream dashboards bootstrap --public-links` turns public
     sharing on and prints a no-login link per dashboard (local only: the stack listens on
     127.0.0.1).
  2. Capture each link with headless Chromium from a fresh profile. Without the compositor and
     reduced-motion flags, a capture can catch the grid mid-layout, its cards overlapping:

     ```bash
     "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge" --headless=new \
       --disable-gpu --hide-scrollbars --no-first-run --force-prefers-reduced-motion \
       --run-all-compositor-stages-before-draw --user-data-dir="$(mktemp -d)" \
       --window-size=1600,3350 --virtual-time-budget=90000 \
       --screenshot=docs/img/metabase_wbr.png "<WBR public link>"
     ```

     Pipeline Health fits in `--window-size=1600,2070`. Google Chrome takes the same flags.
  3. Look at each image before committing it.
  4. Turn public sharing off again, in Metabase's admin settings (Public sharing): the bootstrap
     turns it on and never off. The links then answer HTTP 400.

### PII salt (ADR-0022)
`HIRESTREAM_PII_SALT` keys every `email_hash`. Set it once per lake and never change it.

- **First time:**

  ```bash
  python -c "import secrets; print(secrets.token_hex(32))"
  ```

  Put the output in `.env` as `HIRESTREAM_PII_SALT=…`, and keep a copy in your password manager:
  losing it is the same as changing it. Never pass it as a command-line argument, which `ps` and
  Airflow logs would show.
- **Refused before Spark starts:** unset, the `.env.example` placeholder `change-me` (public on
  GitHub), or under 32 characters.
- **"not the salt this lake's email hashes were made with":** the salt in the environment isn't
  the one recorded in `state/pii/salt.json` (its fingerprint, never the salt itself). A different
  salt would give every person a new hash and silently break joins. Restore the original salt.
- **Rotating on purpose** (the salt leaked): hashes are one-way, so every hash has to be rebuilt
  from the raw emails, which only bronze has. In S3, bronze expires after 30 days, so rotate
  while it still holds what silver was built from.
  1. Set the new salt in `.env`.
  2. Delete `state/pii/salt.json`.
  3. Rebuild every hashed silver table with `--mode bulk` (`--source ats` and `--source hris`),
     then gold.
  4. In the cloud, `make cloud-salt` refuses the new salt: run
     `AWS_PROFILE=hirestream uv run --env-file .env hirestream cloud put-salt --replace`, then
     delete the cloud lake's `state/pii/salt.json` and rebuild there too.

## Cloud
Every command here bills or writes to the AWS account. Approve it before it runs, against what it
creates or runs, the expected cost (COST.md) and how it stops. After a session,
`make cloud-destroy`, then `make aws-status`.

### Deploy and destroy (T4.5; ADR-0063)
A session's stacks go up and come down the same way from the laptop and from GitHub: GitHub's
workflows run the same make targets, signed in as the deploy role through OIDC once the
job is approved. `HirestreamMonitoring` and `HirestreamGithubOidc` stay between sessions and are
deployed from the laptop only: no workflow offers them.

**From the laptop:** `make cloud-deploy STACKS="HirestreamLake HirestreamCompute"` (it refuses
until the budgets are up), and at the end `make cloud-destroy`, which ends with `make aws-status`.

**Setting GitHub up, once** (free; IAM and GitHub settings):
1. Check the subject GitHub's tokens carry: `gh api
   repos/logn1602/hirestream/actions/oidc/customization/sub --jq .sub_claim_prefix` prints
   `repo:` and then `GITHUB_SUBJECT_REPO` from `infra/config.py`. A repository created after
   2026-07-15 gets GitHub's immutable form, with the owner's and the repository's ids
   (`repo:logn1602@90748064/hirestream@1382675152`). Then
   `make cloud-deploy STACKS=HirestreamGithubOidc`: the OIDC provider and the deploy role,
   which stay.
2. The environment, from the versioned settings (the owner as the only reviewer, only `main` may
   deploy), then its secret, which goes from one command to the other and never to the screen,
   twelve digits with no newline:
   ```bash
   gh api -X PUT repos/logn1602/hirestream/environments/aws-demo \
     --input .github/environments/aws-demo.json
   gh api -X POST repos/logn1602/hirestream/environments/aws-demo/deployment-branch-policies \
     --input .github/environments/aws-demo.branch-policy.json
   account=$(aws sts get-caller-identity --profile hirestream --query Account --output text \
     | tr -d '[:space:]')
   [[ $account =~ ^[0-9]{12}$ ]] && printf '%s' "$account" | gh secret set AWS_ACCOUNT_ID --env aws-demo
   unset account
   ```
   Check it: `gh api repos/logn1602/hirestream/environments/aws-demo --jq
   '[.protection_rules[].type], .deployment_branch_policy'` and `gh secret list --env aws-demo`.

**From GitHub:**
- `gh workflow run deploy.yml -f stacks="HirestreamLake HirestreamCompute"` (or Actions → deploy
  → Run workflow: Lake; Lake and Compute; Lake and Warehouse; those three; all four), then on the
  run's page **Review deployments** → `aws-demo` → **Approve**. `gh run watch` follows it. The
  run's summary says to destroy when done.
- `gh workflow run destroy.yml`, approve the same way. It stops the EMR application, destroys the
  four session stacks, sweeps their log groups and the warehouse's secret, and runs `aws-status`,
  which fails the job if anything of a session is left. Then `make aws-status` from the laptop as
  well, as after every session.
- The logs are public. The account id is a secret, so GitHub prints `***` for it everywhere; the
  stacks, their outputs and `aws-status`'s budget lines show.

**The queue.** Both workflows share the concurrency group `aws-demo`: one run at a time, the
others pending, and a running deploy or destroy is never cancelled for another, since stopping
CloudFormation midway leaves a stack half done. GitHub's default keeps only one pending run in a
group: **a newer queued run cancels the older pending one**, so a later deploy would silently
cancel a pending destroy. The workflows set `queue: max`, which keeps up to 100 pending runs
instead. Pending runs start in the order each began waiting on the group, which GitHub doesn't
guarantee is the order they were started in: when the order matters (a destroy, then a deploy),
start the next run only once the last one has finished.
- **After any cancelled destroy** (cancelled by hand, rejected at review, or replaced in the queue
  should GitHub ever drop `queue: max`), run `make aws-status` from the laptop: the session's
  stacks may still be up. Then `destroy.yml` again, or `make cloud-destroy`.
- `deploy.yml` checks first (`infra/check-last-destroy.sh`) and warns, as an annotation and in its
  summary, when the last `destroy.yml` run before it is still waiting, or ended cancelled or
  failed. It only warns: read it, and check `make aws-status`.

**Failures:**
- **"Not authorized to perform sts:AssumeRoleWithWebIdentity":** the job's token isn't for
  `repo:logn1602@90748064/hirestream@1382675152:environment:aws-demo`: the job lost its
  `environment`, the repository's subject format changed (step 1's check), or the trust
  changed; or `HirestreamGithubOidc` isn't deployed. The first run (T4.5b) failed this way: the
  trust named the repository without its ids.
- **The role's ARN shows as `arn:aws:iam:::role/...`, or "Request ARN is invalid":** the
  environment has no `AWS_ACCOUNT_ID`: set it again (step 2).
- **"Branch ... is not allowed to deploy to aws-demo":** the run was started from a branch: start
  it from `main`.
- **AccessDenied on a call in a target or a script:** the deploy role lacks it. Grant it in
  `infra/stacks/github_oidc.py` (`test_every_call_of_the_cloud_targets_is_granted` should have
  failed first), then `make cloud-deploy STACKS=HirestreamGithubOidc` from the laptop.
- **"could not stop EMR application ...: is a job still running?", or HirestreamCompute in
  DELETE_FAILED:** as below for the laptop: cancel the job, then run `destroy.yml` again.
- **Re-running a failed destroy** (Re-run jobs, approved again) is safe: a stack already deleted
  shows `not deployed, nothing to destroy`. `gh run view <id>` shows the run's last attempt;
  `gh run view <id> --attempt 1 --log` shows the first, which did the work.
- **The job stopped at 50 minutes, or "ExpiredToken":** the role's session lasts an hour, and
  the jobs stop before it ends. Look at the stacks' state (`make aws-status`), then run it again.

### The whole chain on AWS (T4.6; ADR-0064, ADR-0066)
`hirestream cloud pipeline` runs a day of the daily chain from the laptop, as `run pipeline` does
locally: the ATS extract and the HRIS check against the local lake, `cloud upload` of what landed,
silver, the gates and gold on EMR Serverless, then `cloud load`, the warehouse gate and the metrics
views on Redshift, all under one run id. It ends by publishing the run's summary into Redshift,
whether the chain succeeded or not. It bills EMR, Redshift and S3 requests, so it is approved first
like the commands it runs (COST.md).

It needs what those commands need: `aws login --profile hirestream`, HirestreamLake,
HirestreamCompute and HirestreamWarehouse deployed, the salt in SSM (`make cloud-salt`), the
ats-db up, and a local lake with one generator run.

```bash
export AWS_PROFILE=hirestream HIRESTREAM_LAKE_ROOT=data/cloud-dev
uv run --env-file .env hirestream cloud pipeline --mode bulk --dry-run   # the commands, no AWS call
uv run --env-file .env hirestream cloud pipeline --mode bulk [--flex]
```

- **A step failed:** nothing after it ran but the summary, which alerts (A failed run, above). The
  last line gives the command that runs the rest, `--run-id R --from <step>`: the steps before it
  aren't paid for twice, and the summary it ends with covers the whole run. A Flex job that got no
  executor goes on the same way, without `--flex`.
- **Ctrl-C:** it waits for the running step, which cancels its EMR job or its Redshift statement,
  then prints the same `--from`. No summary is published. A second Ctrl-C stops waiting; check for a
  job still running (Jobs on EMR Serverless, below).
- **"the run's summary wasn't published":** the line gives the `hirestream cloud summary …` command
  that publishes it, once what stopped it is fixed (a lost sign-in, the usage limit).
- **"refused: run … isn't the latest run"**, or a day before the latest: the lake bucket's
  register, `state/chain_runs/<generator run>/`, holds a later run (A refused run, above).
- **"holds generator run A, and the local lake B":** the bucket was filled from another lake.
  Destroy HirestreamLake and deploy it again, or point `HIRESTREAM_LAKE_ROOT` at A's lake.
- **"HirestreamWarehouse is not deployed":** all three stacks are checked before the first step.

### The live tail into Kinesis (T4.6b; ADR-0065)
`hirestream cloud live-tail` lands the local lake's next held-back day in the cloud lake: its stream
lines go through Kinesis and Firehose into the bucket's bronze, and `cloud pipeline` then runs that
day. It bills by what it sends, a fraction of a cent a dev day, and the two streams bill $0.03 an
hour while HirestreamStreaming is up (COST.md). Approve it with the session, as its chain runs.

It needs HirestreamStreaming besides the chain's three stacks, the ats-db the lake was generated
into, and a lake generated with `--hold-back-days` whose first `cloud pipeline --mode bulk` has run.

```bash
export AWS_PROFILE=hirestream HIRESTREAM_LAKE_ROOT=data/cloud-dev
for day in 2025-12-29 2025-12-30 2025-12-31; do
  uv run --env-file .env hirestream cloud live-tail --date $day &&
    uv run --env-file .env hirestream cloud pipeline --date $day || break
done
```

- **What a day takes:** the replay (about 10 s at dev), a few seconds to send, then Firehose's
  buffer of five minutes and CloudWatch's minute or two. The command returns once every line is in
  bronze, and the run's manifest says when (`arrived_by`). `cloud pipeline` passes that time to
  silver by itself (`--arrived-by` in its printed steps), and `cloud upload` leaves the day's stream
  parts at home.
- **"Firehose delivered … of … in 20 minutes":** the day isn't recorded, so the same command sends
  it again. Silver drops the copies, and S-JB-07 alerts on them. Nothing delivered at all, right after a deploy, usually
  means the lines went out before the Firehose was reading: a new one starts at the newest record.
  Nothing a second time: read the Firehose's log group, and S-FH-01 below.
- **"has no run of … yet":** run `cloud pipeline --mode bulk` first.
- **"the next day to land is …":** days land in order, one at a time.
- **S-SCH-05, S-SCH-06 and S-JB-05 say nothing here** (ADR-0003 G13): they compare real arrival times
  with simulated days, and always pass.

### Jobs on EMR Serverless (T4.3; ADR-0060)
Keep the laptop on power with the lid open for the whole session. `cloud submit` waits for each
job, and a laptop on battery with its lid closed sleeps whatever `caffeinate` says: the jobs still
run on EMR, but each one ends unseen and the next starts late (NOTES 2026-12-18). An `aws login`
session also expires after some hours; sign in again and carry on, since nothing on EMR depends
on it.

Before the first job:

1. Sign in: `aws login --profile hirestream`. Every `hirestream cloud` command runs as
   `AWS_PROFILE` and refuses without it. boto3 reads an `aws login` profile through awscrt, which
   `boto3[crt]` installs with the package (T4.3b).
2. Deploy the lake and the application: `make cloud-deploy STACKS="HirestreamLake
   HirestreamCompute"`.
3. Put the PII salt into SSM once per lake: `make cloud-salt`. It prints
   `/hirestream/pii-salt created (salt fingerprint …)`, then `unchanged` on later runs. It never
   prints the salt; the parameter stays after `make cloud-destroy`, free.

Then land data locally and copy it up:

```bash
make generate PRESET=tiny
uv run --env-file .env hirestream ingest ats --full
AWS_PROFILE=hirestream uv run hirestream cloud upload --dry-run   # what would go
AWS_PROFILE=hirestream uv run hirestream cloud upload
```

`upload` copies `bronze/`, `_runs/` and then `state/ats_watermarks/`, skipping what the bucket
already holds. **"N objects … differ from the local lake":** the bucket holds another lake's
files, from another seed or preset. Destroy and redeploy the lake for a fresh one, or pass
`--replace` if overwriting is what you want.

First check the store (ADR-0061): `AWS_PROFILE=hirestream uv run hirestream cloud submit check`.
The job writes only under `state/checks/<run id>/` and deletes it, and prints a line per
expectation: a second create of a key refused, a replace of what was read accepted, a replace of
what changed since refused, a first publish onto an existing pointer refused. It ends with
`storage check: passed`, or `N failed` and exit 1. The driver's stderr then shows two S3A WARN
lines for each of the three refusals ("Transfer failure of block", "Closing output stream
statistics while data is still marked as pending upload"): that is S3 refusing the write, as it
should (T4.3d). **A failure:** don't publish anything to that bucket. Publishing would fall back
to check-then-replace, which two writers can race; the first line names the file system and
whether it offers conditional creates.

Run the jobs, one at a time, in the chain's order, giving the day after `sim_end` as the as-of
for a backfilled lake:

```bash
export AWS_PROFILE=hirestream AS_OF=<day after sim_end>T00:00:00Z
for source in scheduling jobboard ats hris; do
  uv run hirestream cloud submit silver --source "$source" --mode bulk --as-of "$AS_OF" --run-id cloud-1
done
uv run hirestream cloud submit dq --layer silver --as-of "$AS_OF" --run-id cloud-1
uv run hirestream cloud submit gold --mode full --as-of "$AS_OF" --run-id cloud-1
uv run hirestream cloud submit dq --layer gold --as-of "$AS_OF" --run-id cloud-1
```

Each prints the application, the role, the package zip and the sizing first, then each state
the run passes through, the driver's output (it starts with `emr_main:` and the versions it ran
on), and `job run <id>: SUCCESS; billed … vCPU-hours …`. It exits 1 unless the run succeeded.
EMR reports the billed usage some seconds after the run ends, so the last line can wait up to a
minute for it. Add up the session's spend from those lines (vCPU-hours at $0.042094, GB-hours at
$0.004628; COST.md): Cost Explorer lags a day. In T4.3b each job took a few minutes from submit to
its last line, the dev job board silver about 8.

**Flex:** `--flex` on any `cloud submit` runs the executors on EMR's spare capacity, about 60% off;
the driver stays on standard. The sizing line ends `on Flex capacity`, and the result line
`executors on Flex` when EMR ran it so. A Flex job can wait up to 20 minutes for an executor and
then fails, with no fallback to standard; submit it again without `--flex`. Flex needs executors
of 4 vCPU or more, and refuses a smaller `executor_cores` in `config/pipeline/cloud.yaml` before
calling AWS. The billed line counts Flex at the standard rate (ADR-0060).

- **"HirestreamLake is not deployed":** deploy it (step 2).
- **"another run published while this one did":** two jobs published the same table; S3 refused
  the second's pointer (ADR-0061). The live version is the first's; run the second again if its
  input has changed since.
- **"AWS_PROFILE is not set"**, or an expired sign-in: `aws login --profile hirestream`.
- **A FAILED run:** the driver's stderr is printed after the states. The full logs are under
  `s3://<artifacts bucket>/emr-logs/applications/<application id>/jobs/<job run id>/`.
- **Ctrl-C, or the laptop stops waiting** (EMR's 60-minute timeout plus 10): the run is
  cancelled. If the cancel fails, EMR's timeout still ends it; to see runs still going, read-only:
  `aws emr-serverless list-job-runs --application-id <id> --states RUNNING --profile hirestream`.
- **"the PII salt is required" or "the spec names no salt":** only `--source ats` and `hris` need
  it; run `make cloud-salt` first.
- **"profile hirestream: Missing Dependency … botocore[crt]":** the environment lacks awscrt:
  `uv sync`.
- **FAILED at once, "Maximum value of spark.executor.instances … must be between …":** a job's
  starting executors exceed its `max_executors`. Submit starts one; a `spark.executor.instances`
  or `initialExecutors` in `config/pipeline/cloud.yaml`'s `spark.conf` would override it.

Tear down at the end of a session: `make cloud-destroy`, which ends with `aws-status`. It stops
the EMR application first (`infra/stop-emr.sh`) and waits: CloudFormation can't delete a started
application, and one stays started for 15 idle minutes after a job. It refuses while a job runs:
cancel the job, or wait for it. **HirestreamCompute in DELETE_FAILED** (an older destroy, or a
job that started in between): run `make cloud-destroy` again. `aws-status` skips the destroyed
application and its job runs, which the tagging index lists, TERMINATED, for a while. After the
destroy, `infra/sweep-logs.sh` deletes the log groups the stacks' Lambdas made (the buckets'
auto-delete handler, Redshift's usage limit), which CloudFormation never made and so never
deletes; it keeps the log groups of a stack still deployed, and exits 1 when it can't tell. A
session stack's log group left over counts in `aws-status`: run `./infra/sweep-logs.sh` once its
stack is gone. A persistent stack's are only listed. Then `infra/sweep-secrets.sh` deletes the
warehouse's admin secret, without recovery, once HirestreamWarehouse is gone (ADR-0062): Redshift
made it for the namespace, outside CloudFormation. `aws-status` lists secrets scheduled for
deletion too, so one waiting out a recovery window counts as left behind; run
`./infra/sweep-secrets.sh` once the stack is gone.

### Redshift load (T4.4; ADR-0062)
`hirestream cloud load` loads gold's live versions from the lake bucket into Redshift
Serverless, as `hirestream load` does into Postgres: only the tables and dates whose files
changed, each copied into staging, checked against its Parquet, then published in one transaction
that checks it again. It signs in with the namespace's admin secret through the Data API: no
network route, no password to handle. The workgroup bills RPU-seconds while statements run, with
a 60 s minimum each time it wakes (COST.md).

Before the first load:

1. Sign in: `aws login --profile hirestream`.
2. Deploy the lake and the warehouse: `make cloud-deploy STACKS="HirestreamWarehouse"` (it
   deploys HirestreamLake with it; the EMR stack isn't needed).
3. Build gold locally (`make pipeline PRESET=dev`, or a lake already built), then copy its live
   versions up:

   ```bash
   export AWS_PROFILE=hirestream
   uv run hirestream cloud upload --gold --dry-run   # what would go
   uv run hirestream cloud upload --gold
   ```

   It copies each gold table's live version, then `state/current/gold/*.json`, last, so a
   pointer never names a version whose files aren't all there.

Then load, one small table first:

```bash
uv run hirestream cloud load --tables dim_source_channel --run-id rs-1
uv run hirestream cloud load --run-id rs-2
```

It prints the bucket, the workgroup, the database and the run id first, then for each table
`staging N files` and `publishing`, and at the end a line per table as the local load does:
`<table>: merged, N rows (version …) · verified`, `fct_jobboard_event: N dates loaded, N dropped,
…`, or `unchanged` when the warehouse already holds those files. Every load applies
`sql/ddl/redshift/` first; each statement is idempotent. `--full` replaces every table from its
Parquet, whatever the warehouse holds: the way back after a mismatch. It ends by copying the DQ
attempts the lake recorded and Redshift lacks (ADR-0066). Look at the result in Query
Editor v2: `SELECT * FROM ops.load_audit ORDER BY started_at DESC`.

**Signing in to Query Editor v2** (Redshift console, us-east-1): choose the workgroup `hirestream`,
then **AWS Secrets Manager** and the secret `redshift!hirestream-hirestream_admin`, then the database
`hirestream`. Don't choose "Database user name and password": it saves the password in a new secret
(`sqlworkbench...`) that `make cloud-destroy` doesn't know and that would go on billing. For a
screenshot, crop the console's top bar, which shows the account id.

- **"staging.<t> does not match its Parquet: …"**: the rows COPY staged differ from the files;
  the message names each column whose count or sum differs. Gold is untouched, and
  `ops.load_audit` has a `mismatch` row. In T4.4b, COPY read gold's timestamps as UTC instants;
  a timestamp column off by hours would mean that changed, and plain TIMESTAMP columns are the
  fallback (ADR-0062).
- **"… gold.<t> does not match its Parquet: rows is …, expected …"** (from `ops.require_checks`):
  the upsert left gold different from the Parquet, and the whole publish step rolled back. The
  label says which check: `rows`, or a column.
- **"partition … files have the columns …; staging.<t> takes …"**: the Parquet's columns aren't
  staging's, in order: gold's schema changed without the DDL. Nothing was copied.
- **"statement N of M failed: …"**: Redshift refused a statement of a batch; the line after names
  it. All of that batch rolled back; a `failed` row is in `ops.load_audit`.
- **Every statement refused for the rest of the day:** the workgroup's usage limit, 5 RPU-hours
  a UTC day, is spent and its breach action stops queries (ADR-0059). It takes them again the
  next UTC day.
- **"HirestreamWarehouse is not deployed"**: step 2. **"the namespace hirestream has no admin
  secret"**: the stack was deployed without its managed password; deploy it again.
- **Ctrl-C, or 30 minutes on one statement**: the statement is cancelled. A publish step commits
  whole or not at all, so a table is either loaded or as it was.
- **"… is not in the lake bucket"**: the lake read isn't the bucket COPY reads; nothing was copied.
- **"statement N of M failed: …" naming `ops.require_checks` with a type error**: something in the
  procedure clashes with a PL/pgSQL name. Inside a procedure, `found` is the FOUND variable even
  where a column is meant, which is why the procedure reads `ops.load_check_failures` (T4.4b).
- **`AttributeError: 'str' object has no attribute 'get'` from botocore**: botocore older than
  1.45.5 can't describe a failed statement; `uv sync` takes the locked version.

What a session billed, in Query Editor v2 or through the Data API: `SELECT start_time,
charged_seconds FROM sys_serverless_usage ORDER BY start_time`. Each active minute charges at
least 240 RPU-seconds (60 s at 4 RPU), at $0.375 an RPU-hour (COST.md); T4.4b's four loads came to
2,400. Read it before `make cloud-destroy`, which takes the view with the workgroup. Don't price a
session from CloudWatch's `ComputeSeconds`: that is compute used, without the minimum charge, and
in T4.6d it read less than a third of what was charged (NOTES 2026-12-25). During Redshift's free
trial this view is the only record: billing and the budgets show nothing of it (COST.md).

Teardown: `make cloud-destroy`. Redshift deletes the namespace's admin secret with the namespace,
without a recovery window; `infra/sweep-secrets.sh` deletes it if one is still listed.
`aws-status` describes a VPC endpoint, subnet, VPC or security group that the tagging index still
lists after the destroy, and skips those EC2 no longer has: the index kept the warehouse's
endpoint for more than an hour in T4.4b.

### The warehouse after the load, on Redshift (T4.6c; ADR-0066)
`cloud pipeline` runs all of this but the ground-truth check. By hand, each command bills a few
RPU-seconds, a minute at least when the workgroup was idle, and the gate an EMR job as well:

```bash
export AWS_PROFILE=hirestream HIRESTREAM_LAKE_ROOT=data/cloud-dev
uv run hirestream cloud submit dq --layer warehouse --as-of "$AS_OF" --run-id cloud-1   # X-04
uv run hirestream cloud metrics refresh
uv run hirestream cloud metrics check-ground-truth
uv run hirestream cloud summary --date D --run-id R --states '{"load": "success", ...}'
```

- **The gate** counts Redshift's ten gold tables from the laptop, sends the counts with the job, and
  copies the DQ results into `ops.dq_results` when the job ends, passed or blocked. **"cannot count
  the warehouse's tables":** no job was started. **"the results stay in the lake, not copied to the
  warehouse":** the gate ran, and the step still fails; the next `cloud load` or `cloud summary`
  copies them.
- **`metrics refresh`** replaces the views in one transaction: if it fails, the old ones are there.
- **`check-ground-truth`** reads `ground_truth.json` from the local lake. After a held-back
  backfill there is none until the last day has landed.
- **The summary** records a step the states don't name as `not_run`, except the steps before the
  first one named: those keep the state last published for the run, or count as succeeded.
  **"refused: run … isn't the latest run":** nothing is published; Redshift keeps what that run
  published when it was the latest.
- **Look at them** in Query Editor v2 (as after a load, above): `SELECT * FROM ops.pipeline_runs`,
  `SELECT * FROM metrics.m11_dq_results`.

## DQ alerts
`hirestream dq run` checks one gate's checks from `config/dq/checks.yaml` against the live tables
(ADR-0030; the catalog is in `docs/DQ.md`). Each warning or failure prints an alert linking to
its check's section below.

- **Check a gate:**

  ```bash
  uv run hirestream dq run --layer silver --as-of 2026-01-01T00:00:00Z
  uv run hirestream dq run --layer gold --as-of 2026-01-01T00:00:00Z
  uv run --env-file .env hirestream dq run --layer warehouse --as-of 2026-01-01T00:00:00Z
  ```

  - The warehouse gate counts the warehouse's gold tables first, so it needs the warehouse's
    keys (`--env-file .env`) as the load does (ADR-0033).

  - The logical date is the day before `--as-of`'s UTC date. `--as-of` defaults to now, to the
    hour; for a backfilled lake, give the day after `sim_end` (dev: `2026-01-01T00:00:00Z`).
  - `--checks S-JB-01,S-JB-04` runs only those. `--run-id` names the run; the DAG passes its
    own, so both gates of one day share it.
  - **The checks of a run** (S-SCH-02, S-JB-02, S-JB-07, S-HR-05, X-01) judge the silver runs
    whose run id is the gate's: give silver and the gate the same `--run-id`, as a pipeline run
    does. Without such a run they have nothing to judge, pass, and show `-` (ADR-0031).
  - It needs every table its checks read to be live, and S-SCH-04 and S-JB-04 also need the
    generator's run manifest (`_runs/`).
- **What it prints:** a line per check with its status, observed value and threshold (and the
  date, for a dated check), then the counts and where the results went. Alerts go to stderr.
- **Exit codes:**
  - 0: no blocking check failed, though warnings and non-blocking failures may have alerted.
  - 1: a blocking check failed, named on the last line, so what comes after the gate must not
    run; or a table had no live version, and nothing was checked.
  - 2: a bad argument, or a bad `checks.yaml`, named by check id.
- **Results on disk,** append-only:
  - `ops/dq_results/<run_id>/<layer>/<attempt>/`: one Parquet file, a row per check, with up to
    20 violating rows as JSON in `violations_sample` (keys and the checked columns only);
  - `state/dq_runs/<run_id>/<layer>/<attempt>.json`, written last: the counts by status and the
    blocking failures.
- **Retrying:** fix the cause, then rerun the same command with the same `--run-id`. It checks
  again under a new attempt (the time it started); earlier attempts stay, and the latest
  recorded one is the gate's result.
- **Slack:** set `HIRESTREAM_SLACK_WEBHOOK` (an `https://` incoming webhook) in `.env`, and run
  with `uv run --env-file .env`. One message per gate holds every alert. The URL is a secret and
  is never printed: a failed send says only what kind of error it was ("slack alert not sent:
  HTTPError 404"), and the gate's result doesn't change. A non-https value prints "slack alerts
  off".
- **"no live version of ...":** build those tables first (`run silver`, `run gold`).
- **A blocking check failed but the data is right:** the check is wrong. Fix it in
  `config/dq/checks.yaml` through a PR, with tests; never by editing results or pointers. To let
  the pipeline run while a known source problem is fixed, set the check's `blocking: false` in a
  PR that says why, and revert it after.

### S-SCH-01
`event_id` is unique after dedupe in `silver.scheduling_events` (blocking).
- **Means:** silver kept two copies of an event. The sample lists each `event_id` and its count.
- **Usual causes:** an incremental run merged a copy whose first copy it didn't see, or a
  producer reused an id for two different events.
- **Do:** find the copies (`_source_file`, `_arrival_ts`), then rebuild with `run silver
  --source scheduling --mode bulk`, which dedupes across all of bronze, and rerun the gate.

### S-SCH-02
The run quarantined at most 1% of the scheduling lines it read, or fewer than 3 lines (blocking;
a warning above 0.3%, and for 1 or 2 lines past 1%).
- **Means:** the run's quarantined lines over the lines it read, from its record; the sample
  holds both counts.
- **Usual causes:** a producer sending what the contracts don't allow (a release, or the
  timezone bug's `UNRESOLVABLE_TIMEZONE`). On a quiet day (17 to 205 lines at dev) one or two
  malformed lines pass 1%, so those only warn (ADR-0045).
- **Do:** count the run's quarantine by reason (`quarantine/scheduling/`, rows with the run's
  `_run_id`). A producer problem: fix it at the source. A warning for one or two stray lines on a
  quiet day needs nothing; the same reason on several days running is a producer problem.

### S-SCH-03
Every scheduling enum (event_type, interview_type, interview_format, reason, initiated_by,
no_show_party, recommendation) holds a value its contracts allow (blocking).
- **Means:** a value silver should have quarantined as `INVALID_ENUM` got through.
- **Usual causes:** a contract gained a value and `checks.yaml` didn't (a test keeps them equal),
  or silver's enum check changed.
- **Do:** compare the sample's values with `contracts/scheduling/`. Silver is the guard; this is
  the second line.

### S-SCH-04
`event_ts` lies within [`sim_start` - 1 day, newest arrival + 1 day] (blocking).
- **Means:** an event time far outside the period the data covers.
- **Usual causes:** a time parsed in the wrong unit or zone (the scheduling timezone bug,
  ADR-0019), or a producer's clock. Silver already quarantines times more than an hour after
  their object arrived (`OUT_OF_RANGE_TIMESTAMP`).
- **Do:** look up the sample's `event_id` in silver for `_source_file`, find the line in bronze,
  and fix the parsing or the contract.

### S-SCH-05
The newest scheduling arrival is within 26 h of the logical date's end (a warning).
- **Means:** nothing new arrived for over a day, as of the logical date's end. A negative value
  means arrivals after it ended: normal for a backfill or a late run.
- **Do:** compare the newest hour prefix in `bronze/scheduling/` with silver. If bronze has newer
  objects, rerun silver (an object outside the 48 h listing window needs `--mode bulk`). If
  bronze is stale too, the stream stopped: the generator's live tail locally, Kinesis and
  Firehose in the cloud.

### S-SCH-06
No late burst: of the scheduling lines that arrived on the logical date over 24 h after they
were sent, at most half of any 6-hour window of sends, counted from 5 such lines (a warning;
T3.9, ADR-0056).
- **Means:** lines sent within a few hours of each other arrived together, days later: the
  scheduling service, or the stream between it and the lake, held them back. Ordinary lateness
  scatters (3% of lines arrive an hour to a week late), so a window's late share stays low: at
  most 0.058 at dev in a year, and tiny never has 5 late lines in one window. The observed value
  is the largest share; the sample lists the windows by their last hour, with `left` the late
  lines and `right` every line sent in the window that had arrived by the logical date's end.
- **Do:** nothing to repair. Silver deduplicates the lines and files them by event date, so the
  run rebuilt the days they belong to, and gold and the warehouse caught up on this run (Drills,
  `late_burst`). Numbers already published for those days moved: interviews, feedback and the
  pipeline's milestones. Tell whoever reads the WBR, and ask the scheduling service's owners
  about the outage; repeated bursts mean the producer or the stream buffers too long.

### S-JB-01
`event_id` is unique after dedupe in `silver.jobboard_events` (blocking). As S-SCH-01, with
`--source jobboard`.

### S-JB-02
The run quarantined at most 1% of the job board lines it read (blocking; a warning above 0.3%).
As S-SCH-02, with `quarantine/jobboard/`. The job board's volume makes this one stable: at dev no
day went over 1%, and one went over 0.3%.

### S-JB-04
`event_ts_utc` lies within [`sim_start` - 1 day, newest arrival + 1 day] (blocking). As S-SCH-04.
Silver already quarantines a time below the contracts' minimum or past year 9999
(`UNPARSEABLE_TIMESTAMP`), so what reaches this check is a plausible time in the wrong place: a
producer's clock, or old events replayed.

### S-JB-05
The newest job board arrival is within 26 h of the logical date's end (a warning). As S-SCH-05,
with `bronze/jobboard/`.

### S-JB-06
The logical date's job board events are in line with the same weekday's last four weeks (alerts,
doesn't block).
- **Means:** `observed` is the robust z-score: the day's rows against the median of the four
  weekdays before, in units of 1.4826 x their MAD (floored at 10% of the median). The sample
  holds the day's rows, the median, the MAD and the four counts. It warns above 3 and fails
  above 4.
- **Usual causes:** a drop means a lost delivery or a slice quarantined (a schema change); a
  spike means bots or duplicates getting through, or a real surge (a very popular requisition).
- **Do:** count the day's rows by hour against the same weekday; look at the day's quarantine;
  check G-JB-02's bot share. A real swing needs nothing: that is why it doesn't block.

### S-JB-07
At most 5% of the run's job board lines were copies of an event (alerts above 5%, warns above
3%, doesn't block).
- **Means:** the copies dedupe dropped, over the lines read. At dev it is about 1.5% a day.
- **Usual causes:** the producer or Firehose retrying (the `duplicate_storm` incident). Silver
  records duplicates as what's left of the lines read, so a dedupe bug that dropped real events
  would show here too, and as a low day in S-JB-06.
- **Do:** compare the day's events with the same weekday; look for a burst of copies of the same
  `event_id`s in bronze.

### S-FH-01
Firehose left nothing under `bronze/_firehose_errors/` (alerts, doesn't block). Only the lake in S3
has that prefix, so it always passes locally.
- **Means:** each object holds records that Firehose read from Kinesis and couldn't process, so they
  are in no table. The sample names the source, the object and its size. Each line gives an error
  code and the record, base64, in `rawData`. Records that S3 itself refused aren't here: Firehose
  keeps retrying those, and `cloud live-tail` times out waiting for them.
- **Usual causes:** a change to the Firehose's processing in `infra/stacks/streaming.py`.
- **Do:** read the error in the Firehose's log group first (it is kept a week); the bucket lets only
  the pipeline's roles read bronze. Fix the stack, then land the lake again, or accept the loss: the
  ground-truth check says how much it was. The alert repeats every run while the object is there; it
  goes with the lake, or after 30 days.

### S-ATS-01
One row per primary key in each ATS silver table (blocking): `req_id`, `candidate_id`,
`application_id`, `offer_id`, `change_id`.
- **Means:** silver's newest-row-per-key choice let two through (ADR-0022).
- **Do:** rebuild with `run silver --source ats --mode bulk`. If the copies persist, look at the
  baseline's extracts in `bronze/ats/`: a source reloaded under the same ids needs `ingest ats
  --full`, a new baseline.

### S-ATS-02
Every reference resolves (blocking): an application's candidate and requisition, an offer's
application, a stage change's application.
- **Means:** the sample names the column, the table it points to, and the value that isn't
  there.
- **Usual causes:** a row deleted in the source; watermark extracts can't see hard deletes
  (ADR-0021). Or tables from different baselines.
- **Do:** look the value up in the extracts in `bronze/ats/`. A full extract (`ingest ats
  --full`) starts a consistent baseline.

### S-ATS-03
Every stage change is one the ATS state machine allows (blocking): a submission enters
`applied`; an active application advances one stage or ends where it is; hired and
offer_declined happen only at `offer`; a hire may become a no-start.
- **Means:** the sample shows the change's stages and statuses.
- **Do:** read the application's whole history in `silver.ats_stage_changes`, ordered by
  `change_id`. If the source is right and the machine is out of date, change S-ATS-03 and the
  generator's state machine together (SPEC §6.4).

### S-ATS-04
No incremental extract moves a table's watermark back from the extract before it (blocking).
- **Means:** the sample names the extract, the table, its watermark and the one before.
  `ingest ats` and `run silver --source ats` refuse such a history too, so they fail first.
- **Usual causes:** the source's clock moved back, rows rewritten with an older `updated_at`, or
  a restored backup.
- **Do:** start a new baseline with `ingest ats --full` (ADR-0021); a full extract resets the
  watermarks.

### S-HR-03
An employee appears once per snapshot (blocking). Two checks share the id:
- `silver.hris_snapshots`: no duplicate (snapshot_date, employee_id) in the table. Silver
  guarantees it, so a failure is a silver bug.
- `quarantine.hris`: no `CONFLICTING_DUPLICATE` rows. The HRIS file held an employee twice
  with different values, so silver kept neither, and the employee is missing from that snapshot
  (ADR-0023). The sample names the date, the employee, and the file and line of each copy.
- **Do:** ask for a corrected file, `employees_YYYYMMDD_r2.csv.gz` in the same date's folder.
  The next `run silver --source hris` rebuilds that date from it and the check passes. Gold
  must not publish meanwhile: consumers keep the last good data.

### S-HR-01
The logical date has an HRIS snapshot (a warning).
- **Usual causes:** the HRIS didn't send that day (the generator skips one on purpose, ADR-0005),
  or the file landed under another date.
- **Do:** look in `bronze/hris/snapshot_date=<date>/`. Silver builds the date when its file
  lands. Meanwhile S-HR-02 and S-HR-04 have nothing to judge for it.

### S-HR-02
The logical date's snapshot has within 10% of the rows of the latest snapshot before it
(blocking; a warning above 5%).
- **Means:** the sample shows both dates and counts. At dev the count moves at most 0.17% a day.
- **Usual causes:** a partial file (the `hris_partial_file` drill), a file of malformed rows, or
  an export run twice.
- **Do:** compare the file's lines with the previous day's; ask for a corrected revision,
  `employees_YYYYMMDD_r2.csv.gz`, which the next run's silver rebuilds the date from. Clearing
  the failed run doesn't read it (Drills, `hris_partial_file`). Until the revision lands, the
  next day's run fails here too, as it is compared with the bad day.

### S-HR-04
At most 0.5% of the previous snapshot's active employees are missing from the logical date's
(blocking). An employee quarantined that day isn't missing (ADR-0023).
- **Means:** the sample holds the missing count and the active count. At dev no active employee
  ever vanished; terminations stay in the export for 90 days.
- **Usual causes:** a partial file, or employees left out of the export.
- **Do:** as S-HR-02. After a partial file, the next day passes this check, since nobody active
  in the partial file is missing from the next one, and fails S-HR-02.

### S-HR-05
Every file the run read has the expected columns after the alias map, and no others (a warning).
- **Means:** the sample names the file and its missing or unknown columns. A rename the alias
  map knows (`mgr_id`) is fine.
- **Do:** a new alias goes in `silver_hris.ALIASES`, with a test. A missing column is null in
  silver for that file: ask the HRIS for a corrected revision.

### X-01
Every line the run read is written, quarantined or a dropped copy, as its record says (blocking).
- **Means:** per table, each count the run recorded (`left`) against what is there (`right`):
  its rows in the live table and in quarantine, by `_run_id`, and, for ATS, the rows its
  extracts landed. `accounted` fails when the run wrote and quarantined more than it read.
- **Usual causes:** a write that didn't keep every row, a later step removing rows, or a version
  published without its tables.
- **Do:** compare the record (`state/bronze_manifest/<source>/_v_<version>/<run_id>.json`) with
  the table; rebuild the source with `--mode bulk`. An HRIS date that a later run rebuilt holds
  that run's rows, so judge a run right after it ran.

### X-02
An external hire who started two weeks or more before the logical date is in the HRIS (a warning).
- **Means:** the sample lists the application, the candidate and the start date. No snapshot has
  an employee with that `ats_candidate_id`. A no-start isn't a hire, so it is left out. The ATS
  records a no-start up to 10 days after the start, and until then it reads `hired`, so X-02
  waits two weeks (ADR-0042).
- **Usual causes:** the HRIS export lags, or the hire's `ats_candidate_id` was never set.
- **Do:** look the candidate up in `silver.hris_snapshots`.

### X-04
Every gold table has as many rows in the warehouse as in its Parquet (blocking; the warehouse
gate).
- **Means:** per table, the warehouse's count (`left`) against gold's live version (`right`). A
  table the warehouse lacks counts as 0.
- **Usual causes:** something wrote to or deleted from the warehouse outside the load; a load
  that failed for one table, which kept its old rows while gold moved on; or a table never
  loaded. A load skips tables whose files are unchanged, so this gate is what catches drift
  in them.
- **Do:** look at the table's latest rows in `ops.load_audit`. Reload it in full:
  `uv run --env-file .env hirestream load --target postgres --tables <table> --full`.

### G-EMP-01
Exactly one current version per employee in `gold.dim_employee` (blocking).
- **Means:** the sample lists employees with no current version or with several.
- **Do:** this is the SCD2 build's invariant (ADR-0026), so look at that employee's snapshots
  in silver and the build. `run gold --tables dim_employee --mode full` rebuilds from scratch.

### G-EMP-02
An employee's versions neither overlap nor leave gaps, and each ends after it starts (blocking).
- **Means:** the sample shows the version, its range, and where the next one starts.
  `effective_to` is exclusive: it equals the next version's `effective_from`.
- **Do:** as G-EMP-01.

### G-APP-01
One row per `application_id` in `gold.fct_application_pipeline` (blocking). Gold's build
refuses this before publishing (ADR-0027), so a failure means the live version came from
somewhere else: check `state/current/gold/fct_application_pipeline.json`.

### G-APP-02
Milestones never go back in time: applied <= recruiter_screen <= ... <= offer_decision <=
start, over the ones reached (blocking).
- **Means:** the sample shows an application's milestone date keys.
- **Usual causes:** stage changes whose `changed_at` disagree with their order, or an offer
  decided before it was extended.
- **Do:** compare with the application's stage changes and offer in ATS silver.

### G-APP-03
The outcome and current stage agree with the milestones (blocking). The stages reached are
exactly those up to `current_stage`. An ended application has `outcome_stage = current_stage`.
Hired has an offer decision and a start; offer_declined and no_start have a decision and no
start; the others have neither.
- **Means:** the sample shows the stage, outcome and offer milestones.
- **Usual causes:** a stage change missing from silver (an extract gap), or a late correction
  (a no-start) not yet merged.
- **Do:** check the application in ATS silver, then rerun gold; a full build (`--mode full`)
  rules out the incremental merge.

### X-03
An internal hire who started two weeks or more before the logical date has its
`internal_transfer` movement (a warning).
- **Means:** the sample lists the applications. `fct_employee_movement` matches an internal hire
  to a change in the employee's own HRIS rows within 7 days of the start (ADR-0026). X-03 waits
  two weeks: an internal no-start reads `hired` for up to 10 days, and the HRIS can export a move
  up to 14 days late (ADR-0043).
- **Usual causes:** the move was exported late together with another change, which gold typed
  instead (a leave start or end, ADR-0041), or nothing about the employee changed.
- **Do:** look at the employee's versions in `gold.dim_employee` around the start date.

### G-INT-01
One row per (interview, interviewer) in `gold.fct_interview` (blocking). Gold's build refuses
this before publishing (ADR-0028); see G-APP-01.

### G-INT-02
`feedback_latency_hours >= 0` (blocking). Also refused by the build. A failure means feedback
timed before the interview ended: check the sample's interview events in scheduling silver.

### G-INT-03
At most 0.1% of interviewer keys are unresolved, -1 (alerts, doesn't block).
- **Means:** interviewers not found in `dim_employee` on the interview's date.
- **Usual causes:** a missing HRIS snapshot, or an interviewer id the HRIS doesn't know.
- **Do:** look the sample's interviewer ids up in `silver.hris_snapshots` around the date.

### G-JB-01
At most 0.1% of the job board events that name a requisition leave it unresolved, -1 (alerts,
doesn't block).
- **Means:** events for requisitions ATS silver doesn't have.
- **Usual causes:** an ATS extract behind the job board, or a renamed field (COE-001's
  `requisition_id`).
- **Do:** compare the newest extract's time with the events' times; extract and rebuild if the
  ATS is behind.

### G-JB-02
At most 15% of job board events come from suspected bots (a warning).
- **Means:** the bot rules flagged more than usual (dev: 11.9%, tiny: 13.0%).
- **Do:** count by `bot_rule` in `gold.fct_jobboard_event`. A real bot storm needs nothing; a
  rule flagging people means a rule change (ADR-0029).

## Drills
An incident the generator injects (`--incident NAME`, SPEC §6.8), run through the daily chain to
see what an operator would see and what the pipeline does about it (SPEC §19). Each drill is also
a test in `tests/e2e/test_drills.py`: `make drills [PRESET=tiny|dev]`, with
`HIRESTREAM_TEST_ATS_DSN` set as for `make e2e` (End to end, above). It runs each drill in a
pytest process of its own and fails at the end if one failed; a drill's steps share one Spark
session (T3.10b). Both take about 9 minutes at tiny on a laptop, about 29 at dev.

- **In CI they run after the merge** (`.github/workflows/drills.yml`, T3.10, ADR-0057), at tiny:
  on a push to main that changes what the drills run or read, every night at 06:41 UTC, and on
  demand. They never run on a pull request, since with a runner's setup they don't fit
  `e2e-tiny`'s 10 minutes (SPEC §17), and they are not a required check. The step stops itself
  after 45 minutes, as a failure with an error line, as `equality.yml`'s does (Backfill, above).
  - **Check a branch before its merge:** `make drills`, or `gh workflow run drills.yml --ref
    <branch>`, then `gh run watch` on the run it starts.
  - **Runs on main:** `gh run list --workflow drills.yml --branch main`. A failed run that
    `docs/PROGRESS.md` doesn't name by its run id is the next task, ahead of the next unchecked
    one (`/next-task` checks it with `equality`'s); the fix's PROGRESS row names every run it
    answers. The suspects are the commits since the last run that passed.
  - **A drill fails:** the step's log has the drill's summary line (for `late_burst` the days
    each table differed and S-SCH-06's warnings, for `hris_partial_file` each run's gate) and
    the assertion that failed. Run it on the laptop with `make drills`, and fix the pipeline,
    never the comparison: a drill's lake without the incident is what the other must become.
  - **The nightly stopped running:** GitHub disables a public repository's schedules after 60
    days without activity. Re-enable the workflow in the Actions tab, or
    `gh workflow enable drills.yml`.

### `late_burst` (T3.5)
The scheduling service's events sent during six hours of one day arrive three days late (SPEC
§6.8, ADR-0012). SPEC §19 promises that the corrections reach gold and the warehouse when the
events arrive, with nothing for anyone to do.

- **The burst, at seed 1602** (`generate backfill` prints the count: `incidents: …, 8 held
  back`):
  - **tiny:** Saturday 2025-03-22, sent 02:24 to 06:57 UTC: 8 interviewers' `feedback_submitted`,
    arriving Tuesday 2025-03-25;
  - **dev:** Monday 2025-11-24, sent 03:41 to 06:34 UTC: 16 events, arriving 2025-11-27. They are
    8 completions, 4 `interview_scheduled`, 2 feedbacks, a reschedule and a no-show. The 4
    interviews whose scheduled event is late have no rows in gold until it arrives.
- **Run it through Airflow** (`make airflow-up` done). The first command replaces the lake's
  source data and the ats-db, as `make generate` does. The tail then lands the days from the
  burst on in three goes, so the warehouse can be looked at in between:

  ```bash
  make airflow-cli ARGS="generate backfill --preset tiny --incident late_burst --hold-back-days 10 --overwrite"
  make airflow-backfill DATE=2025-03-21           # the day before the burst
  make airflow-live-tail DATE=2025-03-24 PACE=0   # the burst's day and the two after it
  ```

  Query the warehouse (below), then land the day the burst arrives and query it again:

  ```bash
  make airflow-live-tail DATE=2025-03-25 PACE=0
  ```

  Last, the rest of the window and its late days, and the ground truth:

  ```bash
  make airflow-live-tail DATE=2025-03-31 PACE=0
  make airflow-cli ARGS="metrics check-ground-truth"
  ```

- **The query** (warehouse-db): the feedback submitted on the burst's day, by its own time. The
  totals move every day with the day's new data, so they can't show the correction on its own.
  M05's within-48-h share for the week of 2025-03-17 went from 0.564 to 0.591 in the arrival
  day's run, partly from the burst and partly from the day's own new data.

  ```sql
  SELECT count(*) FROM gold.fct_interview
  WHERE feedback_submitted_at_utc >= '2025-03-22' AND feedback_submitted_at_utc < '2025-03-23';
  ```

- **What it shows** (T3.5's run through the local scheduler):
  - after the run of 03-24, 17 rows: in gold the burst's 8 interviewers still owe feedback,
    though they sent it on the 22nd;
  - after the run of 03-25, 25: the 8 arrived, with latencies of 9 to 231 h, 5 of them within
    48 h, and the 7 applications they belong to owe 8 fewer feedbacks between them;
  - at the end, 16 runs (the backfill and 15 daily runs), each 12 of 12 steps, and the ground
    truth 9 of 10 with HT3's usual warning at tiny, in 39 min with other work beside it;
  - no DQ warning or failure from 03-21 to 03-31; the days after the window alert as usual (The
    live tail through Airflow, above).
- **How the correction travels:**
  - silver lists bronze by arrival hour (48 h of prefixes, Silver from stream bronze, above), so
    the burst's files are new objects on the day they land, whatever their events' dates;
  - silver writes each event into its `event_date` partition and records that date as touched;
  - gold rebuilds `fct_interview` in full (ADR-0028), and `fct_application_pipeline` recomputes
    the applications whose interviews have an event on a touched date (ADR-0027 §8);
  - the load replaces `fct_interview` and merges the changed pipeline rows (ADR-0032).
  `--reprocess-days` (7) is only a net on top: the touched dates carry an event of any age.
- **Detection: S-SCH-06, on the arrival day** (T3.9). All of the burst's lines arrive over a
  day late from one 6-hour window of sends, 8 of 8 at tiny and 16 of 16 at dev: a share of 1.0
  against the warning's 0.5 (S-SCH-06, above). Before the arrival day nothing warns: S-SCH-05
  warns only when nothing at all has arrived for 26 h. The signs are in the metrics: feedback
  that came counts against M05 until it arrives, and the pending feedback runs high. The
  lateness itself is in scheduling silver: `_arrival_ts` against `sent_ts`, row by row.
- **The test** (`make drills`): two lakes from the same seed, one with the incident, both holding
  back the days from the burst on. Each is built in bulk for the day before, then the tail lands
  a day at a time and the chain builds and loads it. Until the arrival day the late lake lacks
  the burst's events, and only scheduling silver, `fct_interview` and `fct_application_pipeline`
  differ. From the first day both hold the same events, every silver, quarantine and gold table
  and every warehouse table matches, run stamps aside. Chaos moves only when events arrive
  (ADR-0012), so matching the lake without the incident is being corrected. Both caught up on the
  arrival day: 3 min at tiny, 17 min at dev (beside another run).

### `hris_partial_file` (T3.6)
One day's HRIS export holds only its first 60% of rows (SPEC §6.8, ADR-0005). SPEC §19 promises
that S-HR-02 and S-HR-04 trip the circuit breaker and nothing is published: gold and the
warehouse keep the day before, and so does everyone who reads them (SPEC §12.1).

- **The day, at seed 1602:**
  - **tiny:** Sunday 2025-03-23, 181 of 302 rows;
  - **dev:** Monday 2025-12-01, 1,902 of 3,171 rows.

  The file keeps its first rows, in employee id order, so the day's hires, whose ids are the
  newest, are all left out (four at dev).
- **Run it through Airflow** (`make airflow-up` done). The first command replaces the lake's
  source data and the ats-db, as `make generate` does:

  ```bash
  make airflow-cli ARGS="generate backfill --preset tiny --incident hris_partial_file --hold-back-days 9 --overwrite"
  make airflow-backfill DATE=2025-03-22           # the day before the partial file
  make airflow-live-tail DATE=2025-03-23 PACE=0   # its day: the run fails, and so does make
  ```

- **What it shows** (T3.6's run through the local scheduler):
  - `dq_silver` fails on each of its three tries, about 6 minutes in all with the backoff, and
    logs (and sends to Slack, with a webhook):

    ```
    DQ FAIL (blocking) S-HR-02 silver.hris_snapshots: observed 0.4007 vs threshold 0.1; ... · run daily-20250323-3e5def28 · docs/RUNBOOK.md#s-hr-02
    DQ FAIL (blocking) S-HR-04 silver.hris_snapshots: observed 0.4069 vs threshold 0.005; ... · run daily-20250323-3e5def28 · docs/RUNBOOK.md#s-hr-04
    ```

  - gold, `dq_gold`, `load_warehouse`, `dq_warehouse` and `refresh_metrics` don't run, and
    `publish_run_summary` sends one alert: `RUN FAILED daily-20250323-3e5def28 for 2025-03-23
    (incremental): dq-silver failed; not run: gold, dq-gold, load, dq-warehouse, metrics; 2 DQ
    failures`;
  - the warehouse is as the backfill left it: its newest job board day is still 2025-03-22.
    The breaker holds back every source's day, not only the HRIS's: the job board and
    scheduling events of the 23rd wait too.
- **The query** (warehouse-db): the runs, and the newest day of job board events in gold.

  ```sql
  SELECT logical_date, status, failed_step FROM ops.pipeline_runs ORDER BY finished_at;
  SELECT max(event_date_key) FROM gold.fct_jobboard_event;
  ```

- **Do: land the corrected file.** Ask the HRIS for the day's full export and land it beside the
  partial one as `employees_YYYYMMDD_r2.csv.gz`; never rewrite a file in place (ADR-0023). In
  the drill, the full file is the one the same seed writes without the incident:

  ```bash
  uv run hirestream generate backfill --preset tiny --skip-ats-db --hold-back-days 8 --lake-root /tmp/hris-resend
  cp /tmp/hris-resend/bronze/hris/snapshot_date=2025-03-23/employees_20250323.csv.gz \
    data/lake/bronze/hris/snapshot_date=2025-03-23/employees_20250323_r2.csv.gz
  ```

  Then the next run reads it:

  ```bash
  make airflow-live-tail DATE=2025-03-24 PACE=0
  ```

  Its `silver_hris` rebuilt both days (`files: 2 new, 2 read, 1 superseded · lines: 605`), the
  gates passed with no warning, and the warehouse's newest job board day moved from the 22nd to
  the 24th, in 139 s. **To publish before the next day's run,** run the day again under a new
  run id: `make airflow-daily DATE=2025-03-23 RERUN=1` (A day through Airflow). The test does
  the same through the chain's commands.

  Last, the rest of the window and its late days, and the ground truth:

  ```bash
  make airflow-live-tail DATE=2025-03-31 PACE=0
  make airflow-cli ARGS="metrics check-ground-truth"
  ```

  At the end, `ops.pipeline_runs` held 15 runs (the backfill and 14 daily runs), each 12 of 12
  steps but the 23rd's, which stays `failed` at `dq-silver`, since the 24th's run published its
  day. The ground truth passed 9 of 10 with HT3's usual warning at tiny. The drill took 54
  minutes, 22 of them the clear below.
- **Clearing the failed run doesn't help.** A cleared run keeps its run id, so `silver_hris` and
  `silver_ats` find the run finished ("already finished: nothing to do"), the gate checks the
  same partial snapshot, and the run fails again. It took 22 minutes: Airflow numbers a cleared
  task's tries after its earlier ones, and the backoff doubles with the try number, so each
  retry waits the cap of 10 minutes. Once a later day's run has started, a clear of the earlier
  day is refused before it writes (A refused run, above).
- **If the revision comes after the next day's run,** that run stops too, on S-HR-02 alone: the
  24th has 67% more rows than the partial 23rd. S-HR-04 passes, since nobody active on the 23rd
  is missing on the 24th. The first run after the revision lands publishes both days.
- **If no revision comes,** the third day's gate compares it with the second and passes, and
  gold builds over the partial snapshot. Gold comes out as the full file would have made it but
  for `_first_seen_date` on the versions the file left out: at tiny one `dim_employee` row (a
  termination of the 23rd), at dev five (four hires and a termination of 12-01), each first
  seen the next day. Absence never closes a version, and every change carries its effective
  date (SPEC §10.3), so the versions, movements and facts are the same. `silver.hris_snapshots`
  keeps the short day.
- **The test** (`make drills`): two lakes from the same seed, one with the incident, both
  holding back the days from the partial day on, each built in bulk for the day before and then
  day by day through every step of the chain, gates and summary included. In the partial lake:
  - the partial day's run stops at `dq-silver` with exactly S-HR-02 and S-HR-04 failing, and the
    next day's with S-HR-02 alone; gold and the warehouse are unchanged by either, and their
    summaries say `failed` at `dq-silver`;
  - the revision lands, and a clear of the latest run fails the same way, its HRIS silver
    finished;
  - that day run again under a new run id passes, after which both lakes match, every silver,
    quarantine and gold table and every warehouse table, run stamps aside, and still do the day
    after.

  4 min at tiny, 16 min at dev (beside the Airflow drill).
