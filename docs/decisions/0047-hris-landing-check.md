# ADR-0047: HRIS landing checks the day's file and copies nothing

- **Status:** Accepted
- **Date:** 2026-12-03
- **Task:** T3.2 (T3.2c)
- **Clarifies:** SPEC §8 ("HRIS landing checks that the file exists, is non-empty, and has a
  header, then copies it unchanged")

## Context
- **SPEC §4:** the HRIS drop is local files into `bronze/hris/`, and in the cloud the generator
  uploads its daily files to S3 `bronze/hris/`. Either way the export arrives already in bronze,
  in its final layout. There is no landing zone to copy from.
- **SPEC §12.2:** S-HR-01, "Snapshot present for the logical date", is a warning that doesn't
  block. One missing snapshot day is always on in the simulation (§6.8, ADR-0005).
- **SPEC §19's `hris_partial_file` drill (T3.6):** a short file reaches silver, and S-HR-02 and
  S-HR-04 trip the circuit breaker at the silver gate.
- **HRIS silver (ADR-0023)** reads each date's latest revision (`employees_YYYYMMDD_rN.csv.gz`
  supersedes). It stops on a file outside the layout, and on a latest revision with no header or
  a column named twice after the alias map. Its listing skips empty files, as Spark's file index
  does.
- **SPEC §15 and ADR-0046:** `ingest_hris` is a task of `hirestream_daily`, a step of the chain,
  and T3.2b left it for T3.2c.

## Decision
1. **`hirestream ingest hris --date D`** checks the file that decides day D, which is the latest
   revision filed under `bronze/hris/snapshot_date=D/`. It copies nothing, because the generator
   already wrote the file there. The file passes when:
   - its name is in the layout (`employees_YYYYMMDD.csv.gz`, or `_rN` with N ≥ 2, for D);
   - it is non-empty;
   - it reads as gzip to the end of the stream, as UTF-8;
   - its first line is a header: it names `snapshot_date`, `employee_id` and
     `employment_status` after the alias map, with no column twice. These are the columns a row
     can't be read without, so a first line that lacks them is data, or a header silver could
     read no row by. A missing optional column passes, and S-HR-05 warns about it.
2. **A failed check exits 1.** The day stops before silver: `silver_hris` is downstream, and so
   is everything after the silver gate. A corrected revision lands beside the file, and the run
   is cleared or run again.
3. **A day with no file passes** (exit 0) and says that S-HR-01 will warn. SPEC makes a missing
   snapshot a warning, and the simulation always skips a day. A missing file that failed the
   landing would stop one day a year, every year, for something SPEC calls non-blocking.
4. **A short file passes.** Comparing counts with the day before is S-HR-02's job, at the gate,
   and T3.6's drill depends on the file reaching it.
5. **Hidden names are skipped,** as silver's listing skips them (names starting with `.` or `_`).
   A folder among the files fails.
6. **No Spark, no record.** The check reads one local file of a few megabytes, in about 0.3 s
   with the CLI's start: dev's 3,194 rows and full's 27,295 both take that long. It writes
   nothing, so it takes no run id. Its output is in the task's log. In the cloud (Phase 4) the
   same checks read the S3 object; for now a non-local lake fails with a message saying so.
7. **The chain:** `ingest-hris` follows `ingest-ats` in `pipeline.steps()` (12 steps), and in
   `hirestream_daily`, `ingest_hris` is upstream of `silver_hris` alone.

## Alternatives considered
- **Fail on a missing file:** that would contradict S-HR-01's non-blocking warning, and every
  simulated year has a missing day. A source that sends nothing can't be fixed by stopping the
  run, while a source that sends something unreadable can.
- **Copy into bronze from a landing folder:** both environments write straight into bronze
  (SPEC §4). A second copy would double the HRIS bytes and add a step that can fail halfway.
- **Check every revision, not only the latest:** a broken original that a correction replaced
  would fail every day it is in the window, although silver never reads it.
- **Let silver find these problems:** it does, but only for a file it lists. An empty correction
  is invisible to its listing, so silver would quietly build the day from the revision the
  correction meant to replace. A failed landing also names the file before Spark starts.
- **Count the rows against the day before here:** that duplicates S-HR-02, and it would stop
  the partial-file drill before the gate it exists to test.

## Consequences
- **Every simulated day of tiny and dev passes the landing.** At dev, 364 days land, the missing
  day (2025-05-26) passes with no file, and the renamed `mgr_id` day (2025-09-12) maps through
  the alias. A unit test checks the same for a tiny backfill against its ground truth.
- **A file the landing passes can still fail silver**, through a malformed row (quarantined) or
  a count the gate judges. The landing only guarantees that silver can open the file and read
  its header.
- **SPEC §8's sentence stands.** This ADR records what "copies it unchanged" means when the file
  is already in bronze: nothing is copied.
- **`run pipeline` and `make e2e` run 12 steps; `run smoke` runs 14.**
