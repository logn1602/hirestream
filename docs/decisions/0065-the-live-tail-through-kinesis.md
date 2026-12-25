# ADR-0065: The live tail through Kinesis: silver lists a day by when it arrived

- **Status:** Accepted
- **Date:** 2026-12-24
- **Task:** T4.6b
- **Amends:** ADR-0052 decision 6 (`--sink kinesis`), ADR-0019 (the listing window), ADR-0060
  (what an upload may replace), ADR-0013 (pacing), ADR-0003 G3 and a new G13
- **Clarifies:** SPEC §5.3 (the command), §8 (the listing window), §12.2 (S-FH-01)

## Context
- **What was missing:** the `KinesisSink` had been written and tested since T1.8 and nothing used
  it. ADR-0052 left `generate live-tail --sink kinesis` to Phase 4.
- **Two clocks:** a simulated day keeps its own dates, and an incremental silver run lists the 48
  hour prefixes before its as-of, the end of that day. Firehose names an object's prefix after the
  real time its oldest record arrived. A tail day of December 2025 sent in December 2026 lands
  under 2026 prefixes, so silver would list the wrong year and find nothing. The run would go on
  and publish the day without its events: S-JB-06 alerts on the volume but doesn't block, and no
  blocking check counts a day's stream events.
- **Delivery takes minutes:** Firehose holds records for 300 s or 64 MiB, whichever comes first. A
  dev day is about 3,000 lines, so it is always the 300 s. A chain started right after sending
  would find an empty bronze.
- **The upload would send the day twice:** `cloud upload` copies the local lake's bronze, stream
  parts included, and refuses an object that changed. The tail changes the run's manifest with
  every day it lands.
- **Shubh's calls (2026-12-24):** a separate arrival-time setting for stream silver's listing, the
  as-of by default; no drain-day runs, since every late line of the window's end is sent with the
  last day and arrives with it.

## Decision
1. **`hirestream cloud live-tail [--date D]`** lands the local lake's next held-back day. SPEC §5.3
   had it as `generate live-tail --sink kinesis`, but §16 puts every billable action under
   `hirestream cloud`, and a command's name should say whether it needs approval.
   - One day at a time, the next one only: the day's chain runs before the next day lands.
   - It refuses to start unless the bucket holds this generator run and a chain run of it. A tail
     goes on from a backfill.
2. **The day goes to both places.** The tail (ADR-0052) takes a `Transport`: a sink that gets each
   landed line after the files do, and whose `settle()` returns once they have all arrived.
   - The local parts stay, as the reference copy: the next day's replay checks itself against
     them, the ground truth is written as before, and a local chain can be compared with the
     cloud's.
   - The HRIS file and the ATS changes land locally, and `cloud pipeline` extracts and uploads
     them as on any day (ADR-0003 G4).
3. **Delivered means Firehose says so.** `settle()` polls `DeliveryToS3.Records` in CloudWatch,
   from the minute the first record was sent, until each source's count reaches what was sent. It
   gives up after 20 minutes (`--timeout-minutes`). The day is then not recorded, and the next
   try sends it again; silver keeps one of each event (SPEC §9.1).
4. **The run's manifest records when each day had arrived** (`arrived_by`, a time per day). Two
   things read it, so nobody passes times by hand:
   - **`cloud pipeline`** gives it to the two stream silver jobs of an incremental run as
     `cloud submit silver --arrived-by T`. The listing window then ends at T instead of the as-of.
     Everything else about the run, its logical date and its gates included, stays on the as-of.
   - **`cloud upload`** leaves those days' stream parts at home. It also leaves a part that no
     manifest lists, which a tail that stopped before recording its day wrote.
5. **An upload replaces a run record that changed.** Files under `_runs/` are the one thing a lake
   rewrites. Everything else that differs is still refused, so another lake's bronze still stops
   the upload before anything is sent.
6. **The sink can pace itself,** and does here: 800 records a second per stream, below the 1,000 a
   shard takes. A simulated day goes out in one burst, and `PutRecords` would be throttled batch
   after batch, against five retries.
7. **S-FH-01** fails, without blocking, while an object is under `bronze/_firehose_errors/`. That is
   the check ADR-0003 G3 promised.
8. **The streams' names are outputs of HirestreamStreaming** (ADR-0013), with their Firehoses'.

## Alternatives considered
- **Move the as-of to the real time:** the as-of is also the logical date the gates judge and the
  bound on HRIS dates, so the run would be for a day in 2026.
- **List all of bronze and rely on the manifest of processed objects:** correct, and it reads the
  whole listing every day. The window exists so that a day's cost doesn't grow with the lake.
- **A wider window:** a year of prefixes to cover the gap between the clocks.
- **Firehose's dynamic partitioning on the event time:** files by event, not arrival, which SPEC §8
  rules out. A late event would land in a prefix silver has stopped listing. It also bills extra.
- **Shift the simulated dates to today:** a new window, calibration and ground truth (ADR-0016).
- **Wait a fixed ten minutes:** too long on most days, silently too short on a bad one.
- **Count S3's objects instead:** a listing says nothing about records, and the bucket lets only
  the pipeline's roles read bronze.
- **`--arrived-by` typed by hand for `cloud pipeline`:** forgetting it is the silent failure this
  ADR is about. The setting stays on `cloud submit silver`, where a person runs one job.
- **Kinesis instead of the local files:** the replay, the ground truth and the comparison with a
  local run all need the files.

## Consequences
- A held-back day goes through the real path, and its chain runs with the same commands as any
  other day.
- **The delivered count is at least once, like Firehose.** A record delivered twice could complete
  the count while another is still on its way. That one lands within the next run's 48 hours.
- **A Firehose reads a stream from its newest record when it is created.** Lines sent before it is
  attached never arrive; the wait times out and the next try sends them again.
- **Arrival times on S3 are real ones** (ADR-0003 G13): S-SCH-05, S-SCH-06 and S-JB-05 compare them
  with simulated days, so in the cloud they pass whatever happens. They stay useful locally, where
  the drills test them.
- Tested with moto's Kinesis and S3 and a scripted CloudWatch, at tiny. T4.6d was the first time
  real Firehose timing met it: three dev days, each delivered in full 339 to 371 s after the tail
  started, well inside the 20 minutes it waits.

## References
- [Amazon Data Firehose: custom S3 prefixes](https://docs.aws.amazon.com/firehose/latest/dev/s3-prefixes.html)
- [Amazon Data Firehose: CloudWatch metrics](https://docs.aws.amazon.com/firehose/latest/dev/monitoring-with-cloudwatch-metrics.html)
- [Amazon Data Firehose FAQs: where it starts reading a Kinesis stream](https://aws.amazon.com/firehose/faqs/)
- ADR-0003, ADR-0013, ADR-0019, ADR-0052, ADR-0060, ADR-0064
