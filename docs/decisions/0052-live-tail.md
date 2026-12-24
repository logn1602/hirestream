# ADR-0052: The live tail: a backfill that holds days back, replayed and continued a day at a time

- **Status:** Accepted
- **Date:** 2026-12-05
- **Task:** T3.4 (T3.4b)
- **Deviates from:** SPEC §8 (the ATS extract's overlap: 1 h becomes 24 h) and SPEC §5.3
  (`generate live-tail --sink kinesis` waits for Phase 4)
- **Amends:** ADR-0021 (the overlap)

## Context
- **What SPEC asks:**
  - §15's `hirestream_live_tail` advances the simulation N days in real time, one simulated day
    per wall-clock minute by default (`live_tail.sim_days_per_wall_minute`), to exercise
    streaming ingestion.
  - §5.3 lists `hirestream generate live-tail --days N [--sink kinesis]`, and §6.6 says the live
    tail applies the ATS's daily inserts and updates.
  - Phase 3's exit is 14 consecutive simulated days through Airflow with no manual steps (T3.4c).
- **What the generator could do:** only a backfill. It simulates the whole window, then loads
  the ATS's final state and writes the ground truth. Nothing could stop a run partway and go on
  later.
- **Shubh's calls (2026-12-05):**
  - The tail plays the window's last days and never goes past `sim_end`. A backfill holds them
    back, and the backfill plus the tail that lands the rest must equal a full backfill.
  - `--sink kinesis` waits for Phase 4, recorded here as a deviation.
  - The tail starts each day's `hirestream_daily` run through Airflow's REST API (T3.4c).
  - The ATS keeps its true times and the extract's overlap grows to 24 h, as a change to SPEC
    §8. The worst lateness is measured at full too, a test fails if it comes within a few hours
    of 24 h, and the tail refuses to commit a day that would exceed the overlap.
- **Why the overlap has to grow:**
  - **How the ATS stamps times:** a day's rows carry times local to each city. Decisions fall in
    business hours, and submissions come from the job board's sessions, which follow each city's
    day. The six cities run from UTC-8 (Seattle) to UTC+5:30 (Bengaluru).
  - **A day spans about 37 hours of UTC:** from 18:30 UTC the day before (midnight in
    Bengaluru) to 08:00 UTC the day after (midnight in Seattle), plus sessions that run past
    midnight.
  - **Committed a day at a time:** the next day's earliest rows can be older than the newest rows
    already committed.
  - **What the extract skips:** its watermark is the newest `updated_at` it has seen, and it
    re-reads only `updated_at > watermark - overlap`. With 1 h, it would skip any row committed
    more than an hour behind.
- **Measured:** how far each day's oldest new `updated_at` is behind the newest its table
  already held, over each preset's whole window (seed 1602, generator after ADR-0051):

  | Preset | Days | ATS rows committed | Worst | Where |
  |---|---|---|---|---|
  | tiny | 90 | 23,460 | 12.23 h | applications, 2025-01-09 |
  | dev | 365 | 240,314 | 13.42 h | applications, 2025-01-30 |
  | full | 546 | 3,230,830 | 13.46 h | applications, 2026-02-11 |

  Only applications are ever late. A day's new candidates, offers and requisitions are always
  newer than the newest already committed, by 2.5 h or more. The numbers are the same before
  and after ADR-0051, which moves decision times but no submission.

## Decision
1. **A backfill can hold days back.** `generate backfill --hold-back-days N`
   (`make generate HOLD_BACK=N`, `hold_back_backfill`) lands through L = `sim_end` - N, for N
   from 1 to the window's days less one. Its result has no ground truth or report, so
   `run_backfill`'s result keeps both without a `None`.
   - **It simulates through L+1:** the delivery queue runs a day behind the simulation
     (ADR-0012), so L+1's first hours complete L's streams.
   - **What it writes for L+1:** L+1's own stream lines stay in the queue, unwritten. Its HRIS
     file and its ATS changes are written, so the HRIS and the ATS run a day ahead of the
     streams, as they do at every moment of a full backfill.
   - **What waits:** the ground truth and the report describe the whole window, so they wait for
     its end. The manifest records `landed_through = L`.
   - **Who reads it:** `run pipeline` without `--date` takes `landed_through` as the lake's last
     day, and `metrics check-ground-truth` says the run is still landing.
2. **The tail replays, then continues.** `generate live-tail --days N`
   (`make live-tail DAYS=N [PACE=s]`):
   - **Replay:** it rebuilds the run's state by simulating again from `sim_start`, with the
     manifest's seed and incidents and the same config (the hashes must match), writing nothing.
     Every file the replay would write must be in the manifest with the same record count, and
     the replayed list must equal the manifest's. Otherwise `ReplayMismatchError`: another
     config, seed or generator version wrote the lake.
   - **Each landed day D**, one every `--seconds-per-day` (default 60 /
     `sim_days_per_wall_minute`, so 60 s; 0 lands them back to back):
     - it simulates D+1, which writes D's stream parts and D+1's HRIS file;
     - it commits D+1's ATS changes;
     - it records `landed_through = D` in the manifest;
     - it reports the day to `on_landed`, which T3.4c uses to start the day's DAG run.
   - **The window's last day** only flushes the queue's lag tail. It then writes the ground
     truth, the report, and a manifest whose `ats_tables` are the final snapshot's digests: what
     a full backfill's load records.
3. **The ATS commits a day at a time, with true times.**
   - **`AtsTracker`** finds a day's changes without comparing the whole ATS:
     - stage changes and candidates only grow, so the day's are the new ones;
     - an application changes only through a stage change, so the day's stage changes name
       them;
     - offers and requisitions are few and are compared row by row.
   - **`PostgresSink.commit_day`** writes them in one transaction, in load order so every
     foreign key holds:
     - each table's rows are staged in a temporary table and merged by primary key
       (`INSERT ... ON CONFLICT DO UPDATE`);
     - stage changes are inserted with their ids, and the `change_id` sequence moves past them.
4. **The extract's overlap is 24 h** (`OVERLAP_HOURS`, SPEC §8 changed).
   - **The bound:** lateness is bounded by the spread of the locations' UTC offsets (13.5 h)
     plus a session's run past local midnight. The measured worst, 13.46 h at full, leaves
     10.5 h.
   - **Three guards:**
     - `check_overlap` refuses a day whose lateness reaches the overlap, before committing it
       (`OverlapError`);
     - `test_a_days_ats_rows_stay_well_inside_the_extracts_overlap` fails if tiny's worst comes
       within 4 h of the overlap;
     - `test_the_locations_keep_a_days_lateness_inside_the_overlap` fails, for every preset, if
       the offsets' spread plus an hour comes within 4 h. A city further east or west would fail
       there first.
5. **A tail that stops can run again.**
   - **One tail per run:** `live-tail.lock` beside the manifest, created exclusively and
     removed on exit. The manifest is read again once the lock is held.
   - **Stopping:** Airflow stops a task with SIGTERM to its process group
     (`BashOperator.on_kill`). The CLI turns SIGTERM into an exit like Ctrl-C's, so the lock
     goes and an open ATS transaction rolls back. A tail that is killed outright (SIGKILL, a
     crash) leaves the lock, and the next tail's error says to remove it.
   - **The ATS is caught up first:** a day's ATS commit comes before its manifest record. Before
     its first commit, the tail compares the ats-db's row counts and largest `change_id` with
     the replay's:
     - equal to the state before the day: it commits the day;
     - equal to the state after it: a tail that stopped between commit and record already
       committed the day, and it isn't committed again;
     - anything else: another run wrote the ats-db, and the tail refuses (`ReplayMismatchError`).
   - **Files:** written atomically and deterministically, so a stopped tail's unrecorded files
     are written again with the same bytes and mtimes.
6. **Kinesis waits for Phase 4.** The tail writes stream parts through the `FileSink`, as the
   backfill does. The cloud demo (T4.6) is the first that needs `--sink kinesis`, and the
   `KinesisSink` (ADR-0013) takes deliveries from the same queue. (Amended by ADR-0065,
   2026-12-24: it is `hirestream cloud live-tail`, which writes the parts and sends the lines.)
7. **A held-back run's `ats_tables`** stay what the backfill loaded (through L+1) until the tail
   lands the last day, which replaces them with the final snapshot's digests. The manifests in
   between don't recompute them: a digest of the whole ATS for every simulated day would cost
   more than the day itself.

## Alternatives considered
- **Write each ATS row once its time has passed (a clock cutoff):** keeps the 1 h overlap, but
  a child can be stamped before its parent. A requisition that opens on a day is stamped in its
  city's business hours, while visitors further east apply to it from the start of their own
  day: at tiny, 32 of 4,151 applications are stamped before their requisition's `opened_at`, 31
  of them on the day it opened. Those applications would land before their requisition, the
  foreign key would refuse them (S-ATS-02 checks the same rule in silver), and a day would stop
  being one transaction.
- **Move each day's ATS times into its UTC day:** falsifies the times that silver, gold and the
  ground truth agree on.
- **Commit per hour of timestamps:** the clock cutoff's orphans, with 24 transactions a day.
- **Save the simulation's state instead of replaying it:** a pickle is tied to the classes'
  layout, so every generator change would break the lakes already written. A replay costs the
  simulation's time up to the last landed day and checks itself against the manifest.
- **Run past `sim_end`:** a longer window needs recalibrating (ADR-0016), and the ground truth
  would describe a window that keeps growing. Shubh chose the hold-back.
- **A cursor on `(updated_at, primary key)`, or CDC:** more machinery for the same guarantee.
  CDC is a stretch goal (§23).

## Consequences
- **Equal to a full backfill, tested at tiny:**
  - `test_hold_back_and_live_tail_write_the_full_backfills_lake` compares every file, byte for
    byte and with the stream parts' mtimes, and the manifests.
  - `tests/integration/test_live_tail.py` compares every ats-db row and the sequence, including
    after a tail killed between its commit and its record.
- **The extract re-reads a day:** every incremental extract re-reads the rows updated in the
  24 h before each watermark, about a day's changes to the four mutable tables (152 rows at
  tiny, 380 at dev, 3,406 at full, on average). ATS silver supersedes them (ADR-0022), and
  bronze grows by as much per extract.
- **Starting a tail costs a replay:** 0.9 s at tiny, 10 s at dev and 177 s at full on this
  laptop, before the first day lands. A landed day then takes 0.1 s at tiny and dev, and under a
  second at full.
- **The tail needs the backfill's config and generator:** a config change is refused at once (the
  hash), and a generator change shows up as a replay mismatch.
- **T3.4c:** the `hirestream_live_tail` DAG, the REST trigger, a 2-day tail in CI and the
  14-day run.

## References
- `docs/SPEC.md` §5.3, §6.6, §6.10, §8, §15
- ADR-0005 (determinism), ADR-0012 (the delivery queue), ADR-0013 (Kinesis), ADR-0021 (the
  extract), ADR-0022 (ATS silver), ADR-0051 (decision times)
- Airflow's standard provider: `BashOperator.on_kill` calls `SubprocessHook.send_sigterm`, which
  sends SIGTERM to the task's process group (checked in `apache/airflow:3.4.0-python3.11`)
