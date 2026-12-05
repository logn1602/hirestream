# ADR-0053: The live tail through Airflow: a DAG lands the days and triggers each day's run

- **Status:** Accepted
- **Date:** 2026-12-05
- **Task:** T3.4 (T3.4c)
- **Clarifies:** SPEC §15 (`hirestream_live_tail`) and §5.3 (`generate live-tail`)
- **Amends:** ADR-0052 (when `on_landed` runs, and the lock)

## Context
- **What SPEC asks:** §15's `hirestream_live_tail` (manual) advances the simulation N days in
  real time, one simulated day per wall-clock minute by default. Phase 3's exit is 14 consecutive
  simulated days through Airflow with no manual steps.
- **What there was:** ADR-0052's tail (`generate live-tail --days N`) lands a held-back run's
  days and calls `on_landed` for each. `hirestream_daily` processes the simulated day of its
  logical date, one run at a time, and has no schedule (ADR-0046).
- **Shubh's call (2026-12-05):** the tail starts each day's `hirestream_daily` run through
  Airflow's REST API.
- **What was left to settle:**
  - **Retries:** Airflow retries a task with the same command, so a task told to land N days
    would land N more on each try.
  - **Once per day:** the tail can stop at any point, an exception, a SIGTERM or a kill, and no
    landed day may go without its run, or get two.
  - **The days after the window:** the window's last day writes the lag tail, the lines that
    arrive in the days after `sim_end` (up to 5 at tiny, 7 at dev). The ground truth's job board
    count is exact (`streams.jobboard`), so the pipeline has to see those lines too.
  - **Signing in:** the tail runs in the scheduler, and Airflow 3's REST API wants a token.
  - **A lock a killed tail left:** ADR-0052 left it for a person, which is a manual step.

## Decision
1. **One DAG, one task.** `hirestream_live_tail` runs `hirestream generate live-tail --through
   <day> --trigger-dag hirestream_daily [--seconds-per-day S]` in the scheduler, as task `land`.
   - **The day** is the simulated day of the run's logical date, as in the other two DAGs: here,
     the last day to land. A run without a logical date fails at once.
   - **One parameter,** `seconds_per_day`: empty keeps the generator config's pace (one simulated
     day a minute); 0 lands the days back to back.
   - **A 12-hour timeout:** 700 simulated days at one a minute, so any preset's whole window.
2. **A target, not a count.** `--through D` lands the days after the last landed one up to D, and
   nothing once they have landed. A retry, or a cleared run, lands only what is left. `--days N`
   stays for the laptop.
3. **Triggered before recorded, under a name that marks the day.**
   - **When:** `on_landed` now runs once a day's files and ATS changes are written and before the
     manifest records the day. ADR-0052 called it after the record, which a killed tail could
     leave as a landed day with no run.
   - **The run's id:** `live_tail__<day>__<generator run id>`, which Airflow's default run id
     pattern takes. Every try at a day sends the same one, and another lake's run has another.
   - **A tail that stops in between** lands the day again on its next try: the same files, its
     ATS changes found committed and skipped (ADR-0052). It triggers the day again; Airflow
     answers 409, since it keeps one run per run id and per logical date, and the tail then finds
     a run with its own id, so the day keeps its one run.
   - **A 409 with no run of that id** means the day has another run, another lake's or one
     triggered by hand. The tail stops with an error, since its day would otherwise go
     unprocessed while it reported success.
   - **Before landing anything,** the tail checks that the DAG exists and isn't paused: a run
     triggered for a paused DAG waits in the queue without a word.
4. **The days after the window get runs too.** `LandedDay.arrival_days` is the day itself, and
   for the window's last day every day up to the last one its lag tail's lines arrive on,
   consecutive. The tail triggers a daily run for each. The simulation still never goes past
   `sim_end` (ADR-0052): the pipeline processes the days on which data lands, as a real one
   would.
5. **The tail signs in as the admin.**
   - **How:** `POST /auth/token` (the FAB auth manager's route) with `AIRFLOW_ADMIN_USER` and
     `AIRFLOW_ADMIN_PASSWORD`, which the compose file now passes to the scheduler, beside
     `HIRESTREAM_AIRFLOW_URL=http://airflow-apiserver:8080`. On the laptop the URL defaults to the
     published port. An expired token is replaced once.
   - **Why the admin:** the scheduler already holds Airflow's database password and the secret
     that signs its tokens, so the admin's password gives it nothing it couldn't do. It needs no
     new `.env` key.
   - **The client:** `hirestream.airflow_api`, standard library only, like the Metabase client.
6. **A lock a tail killed on this host left is taken over.** The lock now holds the tail's process
   id and host name.
   - **Taken over:** a lock naming a process of this host that has ended, such as a tail killed
     by the OOM killer or in a container Docker restarted, which keeps its host name.
   - **Left for a person:** a lock from another host. A container that was recreated has a new
     host name, and a laptop's tail beside a container's can't be judged from either side.
7. **Order and slots.**
   - **Order:** `hirestream_daily` keeps `max_active_runs=1`, so the tail's runs wait in the
     queue. The scheduler starts queued runs by `run_after`, the time of the trigger, so they run
     in the order of their days.
   - **Slots:** the tail holds one of the scheduler's two task slots while it runs, so the daily
     runs go one task at a time until it ends.
8. **`make airflow-live-tail DATE=D [PACE=S] [CLEAR=1]`** unpauses `hirestream_daily`, triggers
   the tail and waits for it, prints its log, then waits for every daily run created since the
   trigger and prints a line per run. It exits 1 if the tail or any of those runs failed.
9. **CI's `airflow` job runs a 2-day tail.** The tiny lake holds its last two days back. Then:
   - `hirestream_backfill` for 2025-03-29, which is cleared and run again;
   - the tail through 2025-03-31 at pace 0, which starts 7 daily runs (the two days and the five
     days of late lines);
   - the ground truth check, and a summary row per run;
   - the failing day moves to 2025-04-06, after the last day the tail triggered.

## Alternatives considered
- **A task per day in the DAG, or `TriggerDagRunOperator`:** the DAG would have to know the days,
  but it can't read the lake. Each task would replay the run (3 minutes at full). Waiting a minute
  between days needs a sensor holding a slot, or a triggerer the stack doesn't run. Shubh chose
  the REST API from the tail.
- **Trigger after the record, as ADR-0052 had it:** a tail killed in between leaves a landed day
  with no run, and finding it afterwards means telling the tail's days from the backfill's.
- **Airflow's own run ids (`manual__<time>`):** Airflow would still refuse a second run for the
  day, but the 409 couldn't tell the tail's earlier try from another lake's run.
- **`airflow dags trigger` in the scheduler:** it writes Airflow's database directly, which
  Airflow 3 keeps away from tasks, and it doesn't work from the laptop.
- **A user of its own with the `User` role:** least privilege in name only, while the scheduler
  holds the database and the token key, and one more `.env` key for every setup.
- **`fcntl.flock` or a Postgres advisory lock,** released when the process dies: a lock taken on
  a Docker Desktop bind mount isn't seen from the Mac's side, and a run without an ats-db has
  nothing to hold an advisory lock in.
- **Leave the days after the window to a person, or end with a bulk run:** a manual step, or a
  different chain from the one the 14 days check.

## Consequences
- **Phase 3's exit, at dev through the local scheduler,** with no manual step: RUNBOOK's four
  commands, against throwaway databases, `make airflow-live-tail DATE=2025-12-31` at the default
  pace.
  - **Before the tail:** the generator held the last 14 days back (31 s), and the backfill to
    2025-12-17 took 298 s.
  - **The tail:** it replayed the run in 13.1 s, then landed a day a minute, 14 days in 800 s, and
    triggered 21 daily runs: the 14 days, and the 7 after the window that its late lines arrive
    on.
  - **The daily runs:** every one succeeded with 12 of 12 steps, in 132 to 188 s. The four that
    ran beside the tail, one task at a time, took 178 to 188 s. The last ended 52 min 39 s after
    the tail started, 58 min after the generator did.
  - **The ground truth check:** 10 of 10. The job board's 1,630,695 events are exact, and HT3 is
    3.142.
  - **Memory:** Docker's containers peaked at 5.90 GiB of 7.75, during the bulk backfill (the
    scheduler at 3.78 GiB). The scheduler peaked at 3.04 GiB while the tail ran, and 2.96 GiB
    after.
- **At tiny, through the local scheduler** (the CI job's flow):
  - the backfill to 2025-03-29 took 94 s;
  - the tail replayed in 1.0 s and landed both days in 7 s;
  - the seven daily runs it triggered took 79 to 99 s each, 10 min 55 s in all, one at a time;
  - the ground truth check passed 9 of 10, with HT3's usual warning at tiny. Its numbers equal
    a full bulk build's (17,984 and 8,276 employee-days), and the job board's 175,202 events are
    exact;
  - all eight runs' summaries show 12 of 12 steps.
- **CI's `airflow` job takes 47 min, up from 12 to 16:** on the runner, the tail's seven daily
  runs took 28 min 42 s, about 4 min each. The job's timeout goes from 40 to 75 min, and the
  tail's wait gets 50, since the same work takes up to half as long again on a slower runner
  (ADR-0050). The job still stops after its first step when nothing it covers changed.
- **The days after the window run the gates on almost no data:** at dev, 969 job board lines
  arrive on the first and 53 down to 1 on the others; 11 scheduling lines, then 3 or fewer. No
  run stops, but every warning and failure alerts:
  - S-HR-01 warns on each of them: no HRIS snapshot comes;
  - S-JB-06's volume check (an error, not blocking) finds no events dated after `sim_end`: it
    failed on 6 of the 7 and warned on the other;
  - S-SCH-05 warned on 3, when no scheduling line had arrived for over 26 h;
  - S-JB-07 failed once, when 4 of 36 job board lines were copies.
- **X-03 warns on every day at dev,** the backfill included: A000015091, E001278's internal hire
  of 2025-07-08, whose move the ground truth lists among those the HRIS may not show
  (`late_export`, ADR-0041). It isn't the tail's doing.
- **A tail killed in a container that is then recreated** (`make airflow-up` rebuilding it
  mid-tail) leaves its lock for a person (RUNBOOK "The live tail through Airflow").

## References
- `docs/SPEC.md` §5.3, §15
- ADR-0046 (the daily DAG), ADR-0048 (the run's summary), ADR-0049 (the backfill), ADR-0052 (the
  live tail)
- Airflow 3.4.0, checked in the image: `POST /auth/token` (FAB auth manager), `POST
  /api/v2/dags/{dag_id}/dagRuns` (409 on a unique-constraint violation), `[scheduler]
  allowed_run_id_pattern`, and the scheduler's queued-run order (`DagRun.run_after`)
