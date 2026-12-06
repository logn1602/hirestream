# TALKING_POINTS: HireStream

Decisions, trade-offs, numbers, and likely interview questions, by phase. Each entry: decision,
rejected alternative, and a question with a strong answer. Finalised in T6.3.

## Phase 0: Bootstrap

### Pinning local Spark to the EMR release (ADR-0002)
- **Decision:** `emr-spark-8.1.0` (Spark 4.1.1, JDK 17, Python 3.11, ARM64). Local `pyspark==4.1.1`
  pinned exactly. `hirestream.versions` holds the pins; `tests/unit/test_versions.py` fails on drift.
- **Rejected:** the spec's `emr-spark-8.0.0`. It had the same runtimes, but an older Spark and
  shorter support, and it was written before 8.1.0 (LTS, supported to 2029) existed. Also rejected:
  `emr-7.14.0`, because Spark 3.5 has ANSI mode off by default, which would be a silent semantic
  difference.
- **Q: "Why pin pyspark exactly instead of `>=4.1`?"** A: Local runs are how I prove correctness
  before paying for EMR. A different minor version can change query plans, defaults such as ANSI
  mode and timestamp parsing, and Parquet writer behaviour. Then a green local run proves nothing
  about the cloud. The exact pin plus a test makes version drift a CI failure instead of a
  surprise in production.

### Naming parity gaps instead of claiming parity (ADR-0003)
- **Decision:** one code path. Twelve named gaps (Spark build, S3A vs POSIX, Firehose vs FileSink,
  Postgres vs Redshift, quota, …), each with its containment and the test that covers it.
- **Q: "How do you know your local pipeline behaves like production?"** A: I don't assume it. I
  list every difference and design around the dangerous ones. For example, nothing relies on
  rename-as-commit, because S3 has no atomic rename. Silver reads from a manifest instead of
  trusting that an hour prefix is complete, because Firehose delivers late. Correctness is checked
  on outputs (DQ and ground truth), which are engine-independent. What can't be tested locally
  goes on the cloud-demo checklist.

### Protecting main as a solo developer (T0.6)
- **Decision:** a repository ruleset, kept in `.github/rulesets/main.json`: PR required with 0
  approvals, four required checks pinned to the GitHub Actions app, merge-only, no force push,
  deletion, or bypass.
- **Rejected:** classic branch protection. Rulesets can be layered, can be exported as JSON, and can
  run in `evaluate` mode first. Also rejected: requiring 1 approval, because a solo owner can't
  approve their own PR, so it would force an admin bypass on every merge and teach the habit of
  bypassing.
- **Q: "What's the point of branch protection with no reviewers?"** A: It turns "CI must pass" and
  "history is never rewritten" from habits into guarantees, even for admins, since there are no
  bypass actors. Pinning checks to the Actions integration ID means another app can't satisfy a
  required check by posting a status with the same name.

## Phase 1: Generator

### Deterministic generation with name-keyed random streams (T1.1)
- **Decision:** one `SeedSequence(seed, spawn_key=(sha256(name)[:4],))` per subsystem (world,
  workforce, requisitions, jobboard, ats, scheduling, chaos), PCG64 pinned, and golden first-draw
  values in a test.
- **Rejected:** `SeedSequence(seed).spawn(7)` by position. It works until someone adds or reorders a
  subsystem; then every stream after it shifts and every dataset silently changes. Also rejected: one
  shared generator, where any change in how many numbers one subsystem draws reshuffles all the rest.
- **Q: "How do you make a simulation reproducible and still easy to change?"** A: Give each
  subsystem an independent stream derived from the run seed and the subsystem's name. Changing how
  the job board consumes randomness then leaves the ATS output byte-identical, so a diff in
  downstream metrics points at the subsystem that changed. Pin the bit generator and keep golden
  values in a test, so a library upgrade that changes streams fails CI instead of quietly changing
  the data. Record the seed, config hash, and git commit in a run manifest.

### Starting the simulation in steady state (T1.2, ADR-0004)
- **Decision:** draw the initial workforce from the distribution the configured dynamics would
  produce after running for a long time. Tenure is piecewise exponential from growth and attrition
  (with the first-year multiplier). Time in role is the time since the last role change, from the
  promotion, lateral-move and location-change rates. Leave on day 1 is rate × mean duration. One
  new parameter, `company_founded`, caps tenure.
- **Numbers (full):** 16% in their first year, median tenure 3.9 years, 64% at or beyond HT3's
  548 days in role, 3,647 managers (14.6%).
- **Rejected:** hire dates uniform since founding, which gives about 4% first-year employees, so
  first-year attrition climbs for the whole simulation. Also rejected: separate tenure parameters,
  which would drift from the workforce rates.
- **Q: "Why does the starting state of a simulation matter?"** A: If day 1 isn't in steady state,
  every metric has a warm-up trend: attrition rising, promotions ramping, leave climbing from zero.
  On a WBR 6-12 chart that looks like a real business trend. Deriving the start from the same rates
  the simulation runs on removes it, and tuning a rate later reshapes the start consistently.

### Building an org chart with constraints (T1.2)
- **Decision:** a top-down split. A manager with more than 9 people below takes k reports in 5–9,
  j of them managers, and splits the rest evenly. The rule hi ≥ 2·lo − 1 is validated so a split
  always exists. Levels are assigned after the tree is built: L8 to org leaders, L7 preferred for
  managers of managers, L6 for first-line managers, and the remaining levels shuffled across ICs.
- **Q: "How did you test it?"** A: With invariants rather than examples. Exact headcount; every
  manager L6+ with 5–9 reports; every management chain ends at an org leader with no cycles; level,
  role and location counts exactly equal to the rounded shares. Plus a golden fingerprint that fails
  if a Faker or numpy upgrade silently changes the people.

### Workforce dynamics with invariants (T1.3, ADR-0005)
- **Decision:** a day-stepped engine with one draw per hazard per employee per day, and at most
  one hazard firing. When a manager leaves, their reports move to the next manager up. When a
  team manager or org leader leaves, the highest-level report takes over, promoted to L6 or L8 if
  needed. Lateral moves and manager changes apply only to ICs, so nothing cascades.
- **Numbers (full, 546 days):** 4,247 terminations, 2,521 promotions and 6,921 manager changes, in
  about 1 s. Tests check the org invariants on **every simulated day**: one L8 leader per org, L6+
  managers, reporting lines only to people still employed, no cycles.
- **Q: "How do you keep an org chart valid while people leave every day?"** A: Decide the
  succession rules up front, then test invariants rather than outcomes. I run the engine under
  heavy churn and in a deliberately tiny one-team org, and assert the rules after every day. That
  is how I found which edge cases needed rules: an org leader nobody can succeed, and a team whose
  last member leaves.

### An HRIS export that behaves like a real one (T1.3, ADR-0005)
- **Decision:** the export keeps its own *published* view of each employee, separate from the
  true state. 10% of changes appear 1–14 days late, carrying their true `job_effective_date`.
  Every change to an HRIS field sets that date, so SCD2 can place each version on the right day
  even across a missing file. Gzip uses `mtime=0` and no embedded file name, so the same data
  gives the same bytes and the manifest hashes are a real determinism check.
- **Numbers:** full = 545 files, 12.8M rows, 378 MB, 84 s, 114 MB peak memory. Each employee's
  CSV line is cached and rebuilt only when that employee changes.
- **Q: "What's the difference between event time and processing time in your HR data?"**
  A: `job_effective_date` is when a change took effect. The snapshot date is when HR's export first
  showed it. A late-entered promotion appears in the file for day E+k with an effective date of
  day E. The SCD2 build honours the effective date as long as it's after the current version
  starts. The generator records both, so the pipeline can be checked against the truth.

### Closing the loop: ATS hires become employees (T1.6, ADR-0008)
- **Decision:** each stage's outcome is drawn when an application enters it, so the outcome and
  its timing stay consistent, and HT2 is simply a multiplier at the first gate. Offers only go out
  while a req has a free seat (open seats minus undecided offers). An accepted offer takes the
  seat. On the start date the candidate becomes an employee, or an internal transfer that can
  open a backfill.
- **Numbers (dev):** 26,118 applications → 524 offers → 377 hires (82 internal), in 37 s. HT2's
  referral / career-site first-gate ratio is 1.8, inside its [1.5, 2.1] band.
- **Q: "How do you stop a simulated req from filling more seats than it has?"** A: Reserve seats at
  offer time, not at acceptance: free seats = open seats − undecided offers. An accepted offer takes
  a seat, and a no-start gives it back. A test checks that no req ever records more hires than its
  headcount.

### Loading a source database you can trust (T1.6b, ADR-0009)
- **Decision:** a strict vendor schema (PKs, FKs, CHECKs), loaded with `COPY` in one transaction.
  A rejected row rolls the whole replacement back, so `--overwrite` is atomic. Rows are formatted
  as CSV by our code and the exact bytes are hashed into the manifest, so the determinism check
  covers the database, not just lake files. The connection is checked before anything is deleted
  or simulated.
- **Q: "Why put constraints on synthetic data?"** A: They're free tests. A generator bug, like an
  offer whose application doesn't exist, fails at load time with a named constraint, instead of
  surfacing weeks later as an S-ATS-02 failure in silver. Real ATS vendors enforce them too.
- **Q: "How do you make a database load reproducible?"** A: Don't let the driver choose the bytes.
  Format rows yourself (NULLs, timestamp precision, booleans), hash what you send, and record the
  hash. Two runs with the same seed must produce the same per-table sha256.

### Making a hidden effect measurable: HT1 (T1.7a, ADR-0010)
- **Decision:** interview stages are now event-driven. Interviews are booked, moved, cancelled,
  replaced, missed or completed, and the ATS decides only when the feedback is in (or the 7-day
  cap passes), so slow feedback really slows hiring.
- **What it took to make HT1 measurable:**
  - only a trained 10% of employees interview
  - the over-cap penalty compounds
  - chronic slowness is spread evenly over popularity (blocked randomization)
  - the truth labels feedback by final weekly load, exactly as the warehouse will
- **Q: "Your effect is a ×2 multiplier; why did you measure 4.5?"** A: Overload barely happened. At
  dev, 1% of feedback came from 5 overloaded interviewers, and most of them happened to be
  chronically slow, so the ratio measured slowness. The fix is structural: concentrate interviewing
  on a trained pool, so overload spreads over dozens of people, and don't let luck decide whether
  the busiest people are slow.
- **Q: "Isn't stratifying the slow interviewers cheating?"** A: Every interviewer still has the same
  8% chance of being slow. Stratification only removes chance imbalance between popularity bands,
  as blocked randomization does in a clinical trial. The effect being measured doesn't change; the
  seed-to-seed noise does.
- **Q: "How do you know the generator and the warehouse agree on 'overloaded'?"** A: A test rebuilds
  every interviewer's weekly load from the emitted events alone (final start, not cancelled, ISO
  week of the UTC date) and asserts it equals the generator's own counter, interview for interview.

### Schema evolution and a producer bug, on purpose (T1.7b, ADR-0011)
- **Decision:**
  - **Versions:** follow each event's time. `1.2.4`, then the buggy `1.3.0` for 14 days, the
    `1.3.1` hotfix, and `2.0.0` from schema v2. The bump is major because `interviewer_id` becomes
    the array `interviewer_ids`.
  - **Panels:** a panel counts for both panelists, and each writes their own feedback, which
    matches the exploded `fct_interview` grain.
  - **The bug:** it writes start times without their offset, and 2% of those events drop the
    timezone.
- **Q: "How do you inject a bug without changing what you're simulating?"** A: Give the bug its own
  random stream, and make its formatting a pure function of the event's time. Then prove it: a test
  moves the bug window and raises its drop rate from 2% to 50%. Every interview, stage change and
  workforce event stays identical; only bytes differ, and converting the starts back to UTC makes
  the events identical too.
- **Q: "Why bump to 2.0.0 for one field?"** A: A scalar becoming an array breaks every consumer
  that reads `interviewer_id`. That's a breaking change, so it's a major version. Silver unifies
  them as `array<string>`, wrapping v1's scalar.

### Chaos that tests the pipeline but never the simulation (T1.8a, ADR-0012)
- **Decision:**
  - **Chaos:** applied per delivered copy (duplicates, a lag mixture, three malformed kinds, three
    incidents), with a fixed ten draws per event from its own stream.
  - **Delivery:** a queue flushed one day behind the simulation.
  - **Files:** Firehose-style hourly parts with deterministic names. Each file's mtime is its
    latest arrival.
- **Numbers (dev):** 1.83M events became 1.85M lines in 16.5k parts (258 MB): 1.5% duplicates, 0.1%
  malformed, 3% more than an hour late. Every simulation number is unchanged.
- **Q: "Why a fixed number of random draws per event?"** A: If I drew a malformed kind only when a
  line is malformed, turning on an incident would change how many draws happen and reshuffle every
  later decision. With fixed draws, a run with an incident differs from one without only where the
  incident acts. A test checks exactly that, which makes incident drills and the COE comparable to
  the baseline.
- **Q: "How did you find the memory problem?"** A: Peak RSS rose 100 MB, but the queue was small.
  tracemalloc showed 4 KiB allocations at one line, `orjson.dumps`: the library returns bytes that
  keep their output buffer. Copying each line to its own size cut memory 9× per line.

### Retrying a partial PutRecords failure (T1.8b, ADR-0013)
- **Decision:** batches within 500 records and 5 MiB. Only failed records are resent, with
  full-jitter exponential backoff, and after five retries the sink fails loudly. Tests use moto,
  plus a wrapper that throttles chosen records, because moto can't fail part of a batch.
- **Q: "Why not just let the SDK retry?"** A: A partial `PutRecords` failure is an HTTP 200 with
  `FailedRecordCount > 0`, so the SDK sees success. You have to read each result, resend only the
  failed records (resending the batch duplicates the rest), and back off with jitter so throttled
  producers don't retry in lockstep.
- **Q: "Does that keep per-entity order?"** A: Not quite. A retried record lands after later
  records of the same key that succeeded. Strict order needs `PutRecord` with
  `SequenceNumberForOrdering` per event, which costs throughput. Silver orders by `event_ts` and
  dedupes on `event_id`, so arrival order was never the contract.

### Contracts that catch the faults you inject (T1.9, ADR-0014)
- **Decision:**
  - 26 strict JSON Schemas, one per event type and version: closed objects, every sent key
    required, `const` versions, lower-case enums, backslash-free patterns that mean the same in
    Python and Java.
  - The known producer bug (1.3.0's offset-less start times) isn't written into the contract.
    The tests require it to fail exactly where the bug is, with counts matching the truth.
- **Q: "Why not make the contract accept the buggy timestamps?"** A: Then the contract is loose
  for every producer, forever: a future release that drops offsets would pass. Keeping the promise
  strict and treating the repair (read the naive time in its zone) as a consumer policy keeps the
  contract a detector. The test proves it detects the bug we know about.
- **Q: "How do you test that a schema actually catches things?"** A: Mutation tests, one fault each,
  must give exactly one expected violation. Chaos then breaks real events in three ways, and every
  broken line must show exactly one new violation of its recorded kind. Plus a two-way enum check:
  every value a contract declares must really be sent, which catches typos that silently widen a
  contract.

### Ground truth that can grade the pipeline (T1.10a, ADR-0015)
- **Decision:**
  - **`ground_truth.json`:** every run writes what really happened, taken from the engines' own
    counters and the ATS's final state, before chaos.
  - **Grading:** the warehouse will be checked against it: ATS counts exactly, stream counts within
    the injected loss, HT1–HT4 within bands.
  - **Comparable by construction:** each calibration target is defined the way the warehouse
    metric computes it, with UTC months, so an exact match is achievable.
  - **Measure first:** T1.10a moves no simulated number; T1.10b tunes, with an ADR.
- **Q: "How do you know your pipeline is right if the data is synthetic?"** A: Because I know the
  answer. The generator records the true counts before it injects faults, and the pipeline has to
  recover them: exactly for the ATS, within the known loss for streams. I also pre-computed how
  many lines silver must quarantine, per reason. A test classifies every bronze line with the
  contracts and gets exactly those counts.
- **Q: "Why not compute the expected counts from the bronze files?"** A: Then I'd be grading the
  pipeline with its own input, and a bug in reading the files would be on both sides of the
  comparison. Truth has to be recorded upstream of the faults.
- **Q: "Why split measuring from tuning?"** A: The first measurement found the req fill rate far off
  (0.40 against 0.80–0.92). Fixing it changes every number the simulation produces. Mixed with a
  new reporting layer, nobody could review either. First a ruler you trust, then adjust what it
  measures.
- **A finding worth telling:** at tiny, HT2 came out at 2.11 against a configured 1.8. My first
  theory blamed the measurement. Recording the ratio as drawn showed 2.14 at the draw itself:
  sampling noise, since four other seeds draw 1.73–1.85. Measure at the source before theorising.

### Calibrating against targets that pull against each other (T1.10b, ADR-0016)
- **Decision:**
  - **Diagnosis first:** the req fill rate was 0.40 against 0.80–0.92. Regular reqs got too few
    applications, the funnel needed about 60 per hire, and the two evergreen reqs absorbed any
    gain in conversion.
  - **Thirteen values, four problems:**
    - applications early in a posting's life (less popularity skew, more views and applies, slower
      decay)
    - a funnel that needs fewer (later-stage pass rates)
    - evergreen ×25 → ×7, so its hiring stays put
    - a faster pipeline with a realistic tail
  - **Evidence:** `make calibrate` checks five seeds. 17 of 18 targets pass on every seed.
- **Rejected:**
  - **More traffic alone:** applications per hire would pass 150, and full would produce 60 M+
    events.
  - **Sourcing that ignores popularity:** a spec change, and sourced applications would reach
    about 30% of the mix.
  - **Wider bands:** they hide the problem.
- **Q: "How do you calibrate 18 targets without overfitting one seed?"** A: I diagnosed before I
  tuned. Listing the expired reqs showed many with 50–90 applications and no hire, which pointed
  at the funnel, not the traffic. I worked out what the targets jointly require: to fill in under
  60 days, a typical req needs about 0.05 eventual hires a day when it's posted. Then I compared
  candidates over five seeds, because one parameter change reshuffles the random path and moves a
  single seed by ±0.04. The evidence is a command anyone can rerun.
- **Q: "You shipped with a check failing. Why?"** A: HT4's strict monotonic check fails about half
  the time at dev on correct data. Acceptance decay starts at day 30, so the first two buckets
  differ by about 2–3 points, while dev's sample gives about ±3 points of noise. I showed that
  with a power calculation, kept the check strict, and documented the dev miss, as the spec
  allows. At full, with 12× the offers, a chance failure has odds of about 0.3%. Loosening the
  check would have made it pass, and also made it unable to tell a decline from no effect.
- **Q: "Why change thirteen parameters?"** A: There were four distinct problems, and two of the
  changes only compensate for others. The direct channels scale with the apply rate so the
  channel mix holds, and evergreen popularity drops so its hiring stays where it was. Each one has
  a row in the ADR with its before and after.
- **A finding worth telling:** tuning surfaced a real bug. A fill scheduled same-day closures into
  a list that had already been read, so 1 early applicant in 6 stayed active on a filled req.
  T1.7a had the same class of bug in the scheduler. This time I audited every day-keyed queue.

### Measuring performance on a machine you don't control (T1.11, ADR-0017)
- **Decision:**
  - **Measure first:** full met every target with no change. That's 22.9 M events, 18 of 18
    targets, 1.3 GiB, and 824–1,417 s by the process's clock, against 45 min and 4 GB. The ATS
    loads 2.39 M rows into Postgres in 51 s.
  - **Rank work by counts:** deterministic counts, not timings, because the VM's speed varied
    2–3× between identical runs.
  - **Prove output by hashes:** three full runs wrote identical hashes for all 26,859 files.
  - **Check contracts on bronze:** every scheduling line, and 1 job-board line in 50.
- **Rejected:**
  - **Optimizing anyway** (GC tuning, gzip level): no need, and no way to measure a 10% gain
    here.
  - **Reporting wall time:** it counted a night's sleep.
- **Q: "Three identical runs took 14, 24 and 42 minutes. How do you trust any number?"** A: I name
  the clock. Wall time included VM stalls and the laptop sleeping, so I report the process's
  monotonic clock and CPU time. Even CPU time was inflated: the quiet run needed 752 CPU-seconds
  for work a busy run billed as 1,341. I compare work with counts that don't depend on the machine. When
  run 1 slowed right after the reorg, I didn't optimize the reorg. I reran it: the slow days
  moved, and the profiled call counts matched seasonality. Correctness comes from byte-identical
  outputs, not from timings.
- **Q: "Why didn't you optimize the generator?"** A: The profile shows the time is spread over
  event construction, serialization, gzip and GC, with no single hot spot. The targets were met
  with about 2× headroom, and every speed-up risks changing the bytes the calibration rests on. I
  wrote down the levers and the rule for using them: any change must leave dev's manifest hashes
  identical.
- **Q: "How do you validate 23 million events?"** A: I read back what was written. Every
  scheduling line is classified, and the counts per quarantine reason must equal the ground truth
  exactly. For the job board I sample every 50th line: each must be valid or carry exactly the
  fault that was injected, at the injected rate, and every contract has to show up. That checks
  the bytes consumers will read, in 11 minutes, without a second 25-minute simulation.

### Privacy by design in synthetic data (T1.6)
- Candidate phone numbers come only from ranges reserved for fiction (US 555-01xx, UK Ofcom's
  07700 900xxx; elsewhere an unassignable leading 0), and emails use `.example` domains. Even
  synthetic PII can't reach a real person.

### Generating a clickstream in vectors (T1.5, ADR-0007)
- **Decision:** each day, expected views per req = base × popularity × season × weekday ×
  posting-age decay. Sessions ~ Poisson(Σλ / mean session size), and views are assigned to reqs in
  proportion to λ. Each req then averages exactly its expected views while views still group into
  realistic sessions. Everything random for the day is drawn in vectors; the per-event loop only
  assembles envelopes.
- **Numbers:** dev = 1.93M events in 24 s at 87 MB peak memory (events stream through a sink, never
  held). Bot share 12.8%, inside the 5–15% target.
- **Q: "How do you make synthetic web traffic realistic enough to test bot rules?"** A: Bots come
  from a small pool; 25% send known bot user agents and 75% spoof browsers. They crawl 30–300 jobs
  1–8 s apart. Anything over 60 views breaks gold's "60 in 10 minutes" rule, while a spoofed bot
  with 30–60 views should get through. So the pipeline's detection rate can be measured against the
  generator's truth instead of assumed.

### Profiling before optimising (T1.5)
- A tiny run spent most of its time on envelope details, not simulation: `datetime.isoformat`,
  `uuid.UUID`, and numpy scalar indexing inside Python loops. Swapping those for a cached-date
  formatter, bit-masked UUID strings, and `.tolist()` gave about 2× with byte-identical output. I
  proved it with a sha256 over all 251,460 event bodies, before and after.
- **Q: "What's a common numpy performance trap?"** A: Indexing numpy arrays element by element in
  Python. Each access boxes a numpy scalar. Vectorise, or convert to lists once before the loop.

### Capping a heavy-tailed distribution (T1.4, ADR-0006)
- **Finding:** the spec asked for Pareto(1.2) popularity normalized to mean 1. With α ≤ 2 the
  variance is infinite. Over 1,000 reqs the sample mean ranged 0.62–1.46 across 200 seeds (worst
  12.3), and one req reached 11,550× the mean. Views and applications scale with popularity, so
  event volumes would have been a lottery.
- **Decision:** truncate the raw draw at 200 and normalize by the truncated distribution's exact
  mean. The median req sits at 0.45 and the maximum at about 51× the mean. The sample mean then
  stays within 0.88–1.10, and the skew E8 needs is still there.
- **Q: "How did you find it?"** A: I measured before building. A 200-seed sweep of the sample mean
  showed the problem in seconds. It's the same reason join-skew benchmarks cap mega-keys: you want
  a reproducible skew, not a random extreme.

### Growth as a feedback controller (T1.4, ADR-0006)
- **Decision:** growth reqs come from a monthly headcount plan: open max(0, target −
  (headcount + open seats + scheduled backfills)). A fixed rate ("5% of headcount a year") would
  leave the company flat, because 30% of departures aren't backfilled and some reqs never fill. The
  controller also absorbs cancellations, no-starts and evergreen hires.
- **Q: "Why not a fixed rate?"** A: A fixed rate hits the target only if every other flow matches
  its expected value. A controller measures the gap and closes it. It's also what real companies
  do: headcount plans are set monthly.

### Proving subsystem isolation (T1.4)
- Adding a whole subsystem (requisitions) left every HRIS file byte-identical: tiny's 89 sha256
  hashes match `main`. That's the practical payoff of name-keyed random streams. A new feature
  can't silently reshuffle data it doesn't own.

### Validating simulation parameters at load time (T1.1)
- **Decision:** strict, frozen pydantic models over `base.yaml`: unknown keys rejected, shares must
  sum to 1, `p_advance + p_withdraw ≤ 1`, presets limited to `window` and `scale`.
- **Q: "Why so strict for a config file?"** A: A typo such as `attrition_anual` would otherwise be
  ignored, and the default would show up weeks later as a calibration miss. Failing at load time
  costs one line of error output.

## Phase 2: Batch pipeline MVP

### A Spark foundation that checks parity instead of assuming it (T2.1, ADR-0018)
- **Decision:**
  - Jobs never build their own session. One factory applies the settings results depend on (UTC,
    ANSI, dynamic overwrite, snappy, microsecond Parquet timestamps) in both modes and verifies
    them at startup. Only sizing differs between local and EMR.
  - All IO goes through one lake layer that uses Hadoop's FileSystem, the same client Spark uses
    on `file:` and S3A. Lineage and state record lake-relative keys.
- **Q: "Why set ANSI explicitly when it's already Spark 4's default?"** A: The default is what you
  get when nobody overrides it. A setting in `spark-defaults`, a notebook habit or a platform
  default can turn it off, and then a bad cast becomes a silent null instead of an error. Making it
  explicit and verifying it at startup means a session without ANSI can't run a job.
- **Q: "Why go through Hadoop's FileSystem instead of boto3?"** A: Spark already reads and writes
  through it on both filesystems. Using it for listings and state files keeps one IO path and
  ships no extra dependency to EMR. With boto3 in the cloud and pathlib locally, CI would test
  code the cloud never runs.
- **Q: "How can a run be idempotent if every row has an `_ingested_at`?"** A: Split lineage in two.
  `_source_file` and `_arrival_ts` describe the input, so they're a function of it. `_run_id` and
  `_ingested_at` name the run, passed in once by the caller, never read from the clock mid-job.
  "Identical output" means identical apart from the run-scoped columns, and a fingerprint (schema
  plus rows as a multiset) checks exactly that.
- **Q: "What surprised you?"** A: A UTC session still collected New York times on my laptop,
  because PySpark converts timestamps in the Python process's zone. CI and EMR run in UTC, so it
  would only ever bite locally. The fix pins every process (driver, workers, JVM) and a test
  checks all three. Also, Spark URL-encodes the file paths it reports while Hadoop listings don't,
  so a manifest key and a row's `_source_file` could disagree. They're decoded and must match, or
  the read fails.

### One reason per bad line, with the rules read from the contracts (T2.2a, ADR-0019)
- **Decision:**
  - Silver parses each line once as VARIANT and checks every rule on every line.
  - An explicit precedence chooses one quarantine code. Types and enums come from the JSON Schema
    contracts, not from silver's code.
  - Naive start times are read in their zone with java.time's DST policy, and flagged.
- **Q: "Why check every rule instead of stopping at the first failure?"** A: Stop-at-first makes
  the order an accident of how the code is written, and a refactor can silently change which code a
  line gets. With every rule evaluated and a `PRECEDENCE` constant choosing, the order is one
  reviewable line. There's a test for each step of it: lines that break two rules, where the
  higher-ranked one must win.
- **Q: "How do you know silver quarantines the right lines?"** A: Three independent judges on a
  real tiny backfill:
  - the jsonschema classifier the generator's ground truth was checked with must agree on every
    one of 4,624 lines;
  - the counts per reason must equal the injected faults;
  - every column of every event must equal plain Python's reading of the raw line.

  None of them shares code with the Spark transform.
- **Q: "What happens on a DST gap or overlap?"** A: The spec's policy is "ambiguous → earlier
  offset, nonexistent → shift forward". That is exactly java.time's `atZone`, which Spark's
  `to_utc_timestamp` uses. I verified it on New York and London gaps and overlaps, and they are
  tests now. The trap was elsewhere: an unknown zone makes `to_utc_timestamp` throw, so zones are
  validated first, and a bad one quarantines a line instead of failing the run.

### A manifest as the commit point, so retries are safe (T2.2b, ADR-0019)
- **Decision:**
  - Each silver run commits one write-once record listing the objects it processed, after its
    table writes. An object is new until a record lists it.
  - Incremental runs list a trailing 48 h of hour prefixes, so late Firehose objects are still
    found.
  - Bulk mode rebuilds the source.
- **Q: "What happens if the job dies halfway?"** A: There's no record, so the retry processes the
  same objects again, and both merges make that harmless.
  - Silver anti-joins on `event_id`, so a row already written isn't added again.
  - Quarantine anti-joins on (file, line).
  - Touched partitions are a function of the batch, so gold still hears about them.

  A test deletes the record after a run, re-runs it, and requires identical content fingerprints.
- **Q: "Why not trust the hour folder to be complete?"** A: Firehose can deliver an object into an
  hour prefix after that hour has ended. If you process hour H once and move on, you miss it. The
  trailing window plus the manifest means each run looks back two days and processes only what it
  hasn't seen. A test drops a late object into a past hour, and the next run picks it up.
- **Q: "How do you know incremental equals a full rebuild?"** A: The test history runs three
  hourly batches, a late object and a crash, then rebuilds the same bronze in bulk in another lake.
  The two silver tables and the two quarantines must have equal content fingerprints, lineage
  included. That holds because objects are processed in the order they appear, so the first copy
  processed is the earliest one.

### A second source that cost only its differences (T2.3, ADR-0020)
- **Decision:** before adding the job board, the contract checks moved out of the scheduling
  transform into shared code, in a refactor commit whose proof was that scheduling's tests didn't
  change. The job board then added only its columns and its timestamp parsing.
- **Epoch milliseconds are guarded, not trusted.** The contracts' `minimum` (10^12) is the floor,
  so epoch seconds quarantine as `UNPARSEABLE_TIMESTAMP` instead of becoming 1970. Huge values are
  nulled before `timestamp_millis`, which has no `try_` form and would fail the whole job.
- **Q: "Why not just multiply seconds by 1000 when you see them?"** A: Because a producer sending
  the wrong unit has broken its contract, and the fix belongs with the producer. Repairing it
  silently hides the break and guesses at intent; quarantine makes it a count someone sees, with
  the raw line kept for a backfill once the producer is fixed.
- **Q: "How do you know job board silver is right?"** A: The generator records what silver must
  produce. On tiny, 178,017 lines become exactly the 175,202 events and 180 quarantined lines the
  ground truth expects. Each quarantined line also gets the same verdict from an independent
  jsonschema classifier, and every column equals what plain Python reads from the raw line.

### An incremental extract whose watermark can't lie (T2.4a, ADR-0021)
- **Concept:** a watermark extract pulls `updated_at > watermark`. Three things make that safe
  here:
  - **The watermark comes from the data:** the largest `updated_at` the extract pulled, never the
    clock.
  - **A 1 h overlap:** it catches rows a transaction still in flight committed with an older
    `updated_at`.
  - **One commit record per extract,** written last: the watermark only moves once the Parquet has
    landed and been counted.
- **Rejected alternative:** watermark = the time the extract ran. A transaction that started at
  09:59 and committed at 10:01 has `updated_at = 09:59`. An extract at 10:00 doesn't see it, and
  the next one asks for `> 10:00`, so the row is lost. The data's maximum plus an overlap is the
  standard fix, and the duplicates it causes are silver's job.
- **Also rejected:** one mutable watermarks file. It needs an overwrite (on S3, a torn write loses
  the watermark), and silver would still need to know which extract directories are complete.
  Write-once records answer both questions and keep the history S-ATS-04 checks.
- **Interview question:** "Your watermark extract runs every hour. What can it miss?"
  - **Strong answer:** three things.
    - **Late commits.** A row whose transaction commits after the extract with an older
      `updated_at`. The overlap window covers it, at the cost of re-reading some rows each run.
    - **Ids that commit out of order.** A `bigserial` id is taken at insert, not at commit, so a
      strict `change_id > max` can skip a slow transaction's row. I documented it rather than
      fixing it: the source has one writer. The fix is a small id overlap, since silver dedupes
      anyway.
    - **Hard deletes,** which no watermark can see. That needs CDC from the WAL.
  - **One more case:** I also detect a reloaded source by its table oids. After the tables are
    recreated, the old watermarks would make an incremental extract silently skip rows.

### Hashing emails so they still join, and can't be reversed (T2.4b, ADR-0022)
- **Concept:** silver replaces each email with `email_hash`, so gold can link one person across
  the ATS and HRIS without storing the address. Three decisions make that safe:
  - **A keyed hash:** emails are guessable, so a plain `sha256(email)` is reversed by hashing a
    list of likely addresses. HMAC-SHA256 with a secret means nobody without the key can test a
    guess. Spark has no HMAC, so it's built from `sha2`, `concat` and `unhex` (RFC 2104), checked
    against RFC 4231's vectors.
  - **One normalization in one place:** Spark's `trim` strips only spaces, Python's `strip()`
    also strips tabs and newlines. Two implementations would give one person two hashes, silently.
  - **One salt per lake, forever:** a changed salt doesn't fail, it breaks joins. The lake records
    the salt's fingerprint on the first run and refuses any other.
- **Rejected alternative:** the spec's `sha2(concat(salt, email))`. It's a secret-prefix hash,
  vulnerable to length extension, which can't forge a real email, so it would have worked. HMAC is
  the standard and costs nothing, and the decision is one-way: switching later means rehashing
  every email in every lake.
- **Interview question:** "Is a hashed email anonymous?"
  - **Strong answer:** no, it's pseudonymous, and under GDPR still personal data. Whoever holds
    the key can hash a known email and find that person. That's why the key is a secret: never in
    config, never an argument, never in a log; records hold only a fingerprint. It's also
    technically a pepper, one secret for all rows, not a password-style salt, which is random per
    row and would break the joins the hash exists for.

### Rebuild silver from the baseline instead of merging (T2.4b, ADR-0022)
- **Concept:** every ATS silver run rebuilds the five tables from the current baseline: the
  latest full extract and the incrementals after it. Mutable tables keep the latest `updated_at`
  per key, a tie going to the later extract; stage changes keep their first copy.
- **Rejected alternative:** merging each new extract into the existing tables. Plain Parquet has
  no row-level MERGE, so an unpartitioned table is rewritten anyway; the merge only saves
  re-reading older extracts, and it reads the table it overwrites. The rebuild reads only bronze,
  so incremental equals bulk by construction, and a new baseline drops rows a reloaded source no
  longer has.
- **Interview question:** "Doesn't rebuilding every run scale badly?"
  - **Strong answer:** it's O(baseline) per run: about 3 minutes for 2.4 M rows on a laptop VM, most
    of it writing date partitions. It grows only by overlap rows
    between full extracts, and a periodic full extract resets it. Past that, the fix is a table
    format with MERGE, like Iceberg or Delta, plus partitioning by update date. Until the data
    needs it, the rebuild buys simpler code and a correctness proof for free.

### A corrected HRIS file supersedes; it never conflicts (T2.5, ADR-0023)
- **Concept:** each `snapshot_date` partition of `silver.hris_snapshots` is rebuilt from exactly
  one file: that date's latest revision (`employees_YYYYMMDD_rN.csv.gz`, highest N wins, by name,
  not arrival). The superseded file stays in bronze and the run record lists it. Duplicates are
  judged within one file: identical copies collapse, differing copies are all quarantined.
- **Rejected alternative:** merging a correction's rows into the earlier file's, or treating two
  files for a date as conflicting duplicates. An HRIS export states the whole day; a merge can't
  say "this person shouldn't be here", and a conflict would quarantine the very correction.
- **Interview question:** "A vendor resends yesterday's HR file with fixes. What does your
  pipeline do?"
  - **Strong answer:** it lands as a new revision beside the original, never over it, because
    bronze is append-only and the original is evidence. Silver rebuilds just that date from the
    new revision and reports the date as touched, so the SCD2 build re-processes from there. A
    file rewritten in place is refused, since that would silently change history. Ordering by a
    revision in the name rather than by arrival time keeps the result the same after the lake is
    copied.

### Checking CSV rows explicitly instead of trusting the parser (T2.5, ADR-0023)
- **Concept:** silver splits fields with one regular expression and checks structure itself:
  the field count must equal the header's, and the fields rejoined with commas must be the line.
  A row that fails is quarantined as MALFORMED_ROW before any other check.
- **Rejected alternative:** Spark's permissive CSV parsing. It fills a short row with nulls and
  drops a long row's extra fields without a word, so a broken row looks like a row with empty
  fields.
- **Interview question:** "Why not use Spark's CSV reader with a header?"
  - **Strong answer:** it takes one header for all files, and one day's header renames a column;
    and in permissive mode it can't tell "missing" from "empty". Reading text keeps a line number
    per row for lineage and makes each check a column I can test. Quarantined rows keep no raw
    line, because an HR row holds names and an email; the file and line number point back into
    bronze.

### Making a Spark job fit 1 GB at 14 M rows by fixing the plan (T2.5, ADR-0023)
- **Concept:** every out-of-memory error had a plan-level cause, found from its stack trace. The
  optimizer had pruned `from_csv` to one parse per column. It had pushed filters below
  projections, so an expensive split ran 41 times per row. Sorts sat in tasks holding 1.8 M rows
  each. The fixes were a regex split, filters above a window (a filter can't be pushed past
  one), line numbers from row ids instead of a shuffle, and one task per date. Full went from
  out of memory, to 483 s, to 163 s, on the default 1 GB heap.
- **Rejected alternative:** raising the driver heap. It hides the problem until the next size
  up, and the same plan runs on EMR with bounded executors.
- **Interview question:** "Your Spark job runs out of memory. What do you do?"
  - **Strong answer:** read the stack before touching a setting: it names the operator. Then
    look at the physical plan for what really runs. I counted one expression 41 times in a plan
    whose code wrote it once, because the optimizer substituted it into each pushed-down filter.
    Usual causes: caching wide rows, too few partitions for a sort, and expressions duplicated
    by optimization. Memory settings come last, once the plan is right.

### A cache is also a plan boundary (T2.3 fix, ADR-0019 amendment)
- **Concept:** stream silver cached each batch so ten actions could share it, and the cache ran
  a 1 GB heap out of memory at dev. Without it, every action plans the whole lineage. That cost
  the bulk path two jobs instead of ten actions, so bulk now writes directly. It also exposed an
  optimizer blowup in the incremental merge, where constraint propagation across a union ran the
  planner out of memory on four rows. The other fix is an explicit shuffle sized to the batch's
  bronze before the dedup window: 54 tasks at dev, 676 at full.
- **Rejected alternative:** caching on disk instead of in memory. It keeps the heap free but
  still copies every line, and bulk would still run the merge's ten actions.
- **Interview question:** "You removed a cache to fix an OOM, and then a test on four rows ran
  out of memory. Why?"
  - **Strong answer:** a cache cuts the plan as well as the work. Without it, each action's plan
    holds the whole lineage, and the optimizer runs on that. The stack was nothing but tree
    rewrites, which points at the optimizer, not the data. Constraint propagation infers
    filters from every alias and predicate, and across a union of dozens of aliased checks it
    grew without bound. Turning it off for that job only drops filters the optimizer would
    have added, so results can't change.

### Reconciling with an identity that counts every line once (T1.10 fix, ADR-0015 §8)
- **Concept:** each ground-truth field was right by its own definition, yet events + duplicates +
  quarantined came to more lines than bronze held. A duplicated copy that chaos also malformed
  was in `duplicates` and in quarantine. The fix adds what silver should drop
  (`expected_duplicates`) and checks the identity lines = kept + dropped + quarantined.
- **Rejected alternative:** redefining `duplicates`. It is correct as the count of delivered
  copies, and the generation report and the storm incident read it that way.
- **Interview question:** "How do you know your test data's expected values are right?"
  - **Strong answer:** check them against an identity, not only one by one. Every input line
    must land in exactly one bucket (kept, dropped as a duplicate, or quarantined), so the
    buckets must sum to the input. That sum found a double count that field-by-field checks had
    passed since T1.10, and a test that forces the rare case keeps it from returning.

### One parse, copied 133 times by filter pushdown (T2.3 perf, ADR-0019 amendment)
- **Concept:** pushing a filter below a projection substitutes the aliases it reads with their
  definitions, with no cost check. The job board's keep and reject filters read a reason code
  built from dozens of fields extracted from the parsed line, so each filter held the JSON parse
  133 times, and Spark ran every copy: 90 minutes at full. Observing the classified lines puts a
  floor under the filters, because Spark never pushes a filter below observed metrics. The
  parse now runs once, and full takes 221 s.
- **Rejected alternative:** excluding the two pushdown rules for these jobs. It is a session
  setting rather than a property of the plan, so any other caller, or a Spark release that moves
  the substitution, would bring the copies back.
- **Interview question:** "A Spark job is CPU-bound and the code computes each value once. How
  do you find the waste?"
  - **Strong answer:** count the expensive expression in the optimized plan, not in the code.
    Then exclude optimizer rules to find the one that copies it, in combination as well as one
    at a time, since Spark composes rules and runs some twice. Fix the plan's structure rather
    than turning rules off, and keep a test that counts the expression.

### Publishing a table version with a pointer, not a rename (ADR-0024)
- **Concept:** a rebuild fills a new version folder beside the live one, then publishes it by
  replacing one small pointer file: an atomic rename locally, a single PUT on S3, which has no
  atomic rename. A run that fails before publishing leaves the old version live and whole. The
  replaced version is kept for a rollback. A source's tables, quarantine and run records are
  versioned together, because only together are they consistent.
- **Rejected alternative:** Iceberg. It would give atomic commits everywhere, but the spec's lake
  and warehouse load are plain Parquet (a COPY of an Iceberg folder would read files that are no
  longer current), it needs a catalog on S3 (Glue), and it is the spec's stretch goal.
- **Interview question:** "How do you replace a table on S3 so readers never see half of it?"
  - **Strong answer:** never rewrite in place and never rename on S3. Write the complete new
    version under its own prefix, then switch a pointer that readers resolve first. One PUT is
    atomic, and S3 reads are strongly consistent. Keep the previous version for rollback, make
    every reader go through the pointer, and name the version folders so a scan of the table's
    root finds nothing rather than every version.

### Hash surrogate keys need a guard and an unknown member (T2.6, ADR-0025)
- **Concept:** a surrogate key that is `xxhash64(natural key)` is the same on every rebuild, and
  a fact computes it from its own copy of the natural key, with no lookup join.
  - The cost: two keys can collide, or a real one can equal the unknown member's -1. That is rare
    (about 6 in a billion at full), but silent: a fact would join to the wrong row.
  - So every dimension is checked before it is published: no null or shared keys, and -1 only
    on the unknown member, the one row with no natural key.
  - The unknown member's text says "unknown", so reports group unresolved facts under a label.
    Its ids stay null, so nothing joins through it.
- **Rejected alternative:** sequence keys (`row_number`). They can't collide, but they change on
  every rebuild, so every fact must be re-keyed, and facts need a lookup to find them.
- **Interview question:** "Why hash keys instead of an identity column, and what can go wrong?"
  - **Strong answer:** hash keys are deterministic.
    - Rebuild a dimension and every key stays, so yesterday's facts still join.
    - A fact can derive a key without reading the dimension, so facts and dimensions can build
      in parallel.
    - What can go wrong is a collision. With 64 bits and half a million keys the odds are about
      one in 170 million, but don't rely on odds: check uniqueness on every build and fail
      loudly.
    - Check that no real row hits the reserved key (-1 for unknown).
    - Know that Spark's xxhash64 of a null is its seed, 42, so null natural keys must be caught
      too.

### Durations as of the data's clock, not the pipeline's (T2.6, ADR-0025)
- **Concept:** an open requisition's `days_open` counts to the newest change in the data, the
  extract's watermark. It does not count to now, or to when the extract ran.
  - Watermarks come from the data. So extracting the same data again gives the same table, and
    so does rebuilding from the same silver on another day.
  - The first version counted to the extract's run time, and failed both ways: a re-extract
    changed the table, and in a lake replayed from a past simulation open requisitions read 335
    days older.
- **Rejected alternative:** `current_timestamp()`, or the extract's run time. Both are the
  pipeline's clock, not the data's. The table would change with no new data, so reruns couldn't
  be compared, and a backfill's answer would depend on when it ran.
- **Interview question:** "A dashboard shows how long open requisitions have been open. Where do
  you compute that?"
  - **Strong answer:**
    - Store the age as of the data's own clock, the newest change you have. There it is
      deterministic and testable: re-extracting or rebuilding the same data must change nothing.
    - Compute the age as of today in the view or the BI layer, if the business wants a clock
      that moves (`current_date - opened_date`).
    - Keep "as of" explicit in the column's definition. The two differ whenever the data is
      stale, and that difference is itself a freshness signal.

### SCD2 from daily snapshots, as a fold (T2.7, ADR-0026)
- **Concept:** HRIS sends a full snapshot every day, late changes included, with their true
  `job_effective_date`. A change is a row whose `record_hash` differs from the employee's
  previous row, so a missing day or an absent employee changes nothing.
  - A version starts on its effective date if that is on or before the snapshot and after the
    current version's start, else on the snapshot date. Each start depends on the one before,
    so the starts are a fold over each employee's sorted changes (`F.aggregate`), not a window.
  - The hash is over the Type 2 attributes as JSON. Spark's `xxhash64` over columns skips
    nulls, so (manager null, city X) hashed like (manager X, city null).
  - An employee first seen already terminated gets an inferred active version first
    (`is_inferred`); otherwise they look terminated since the day they were hired.
  - Incremental builds keep the versions first seen before `since`, seed the fold with the
    newest, and fold from there. Tests hold them equal to full builds, a corrected file
    included.
- **Rejected alternative:** a pandas UDF per employee. It would read naturally, but it needs
  pandas and pyarrow on the executors, and `requirements-spark.txt` keeps Spark code to pure
  Python. Also rejected: closing a version when an employee disappears from a file. A missing
  row is a source fault (S-HR-04 reports it), not a termination.
- **Interview question:** "How do you build an SCD2 dimension from full daily snapshots when
  some changes arrive days late?"
  - **Strong answer:** compare each employee's rows by a hash of the tracked attributes, in
    snapshot order, and date each change by its business effective date, not the day you saw
    it. Clamp an impossible date to the snapshot and count the clamps. Never let absence close
    a version. Prove the incremental path by building both ways and comparing fingerprints.

### Grading an SCD2 against a truth that knows more (T2.7, ADR-0026)
- **Concept:** the generator knows every change. HRIS exports 10% of them late, and a change
  still held back on the last day is never exported. So gold can't equal the raw truth.
  Ground truth version 3 lists the changes still held back, and the check is exact against the
  truth less those. At dev: 201 promotions against the truth's 202, the missing one held back
  past `sim_end`.
- **Rejected alternative:** a tolerance ("within 1%"). It would have hidden real bugs of the
  same size, and it can't say which change is missing.
- **Interview question:** "Your dimension is off from the source by one record. Bug or not?"
  - **Strong answer:** find the record. If the source never sent it, the check should know that
    and subtract it, so the comparison stays exact. Tolerances hide bugs of exactly the size
    you most need to catch.

### An accumulating snapshot that merges only what changed (T2.8, ADR-0027)
- **Concept:** one row per application with a date key per milestone, each the first entry
  into its stage. An incremental run recomputes the applications that silver touched from their
  full history, then merges them into a new version. A recomputed row keeps its old
  `_updated_run_id` unless its `row_hash` changed.
  - The late correction: a hire turned into a no-start. The next run recomputed 158
    applications, updated exactly 1, and gave the same fingerprint as a full build, run stamps
    included.
- **Rejected alternative:** updating milestone columns in place from each day's stage changes.
  It breaks when events arrive out of order or a later correction undoes a milestone (the
  no-start drops the start date).
- **Interview question:** "How do you keep an accumulating snapshot correct when events arrive
  late or get corrected?"
  - **Strong answer:** recompute a touched row from its whole history, never patch it from
    today's events, so order doesn't matter. Find touched rows from what changed upstream, plus
    a trailing safety window. Merge on the grain key, and change a row only when its hash
    changed, so downstream loads see real changes only.

### Choosing the interview fact's grain for a schema change (T2.9, ADR-0028)
- **Concept:** the scheduling service moved from one interviewer to a panel array (v2). One row
  per interview and interviewer means a panel explodes into rows, each with its own feedback,
  latency and weekly load, and v1 rows fit the same shape.
  - Weekly load depends on every interview in the interviewer's week, so the fact rebuilds in
    full. A partial recompute would have to widen to whole weeks anyway.
  - Feedback counts as missing 7 days after the end by the newest event in the data, not by
    the wall clock.
- **Rejected alternative:** one row per interview with an interviewer array. Every metric
  (load, feedback SLA) would have to explode it again, in the warehouse.
- **Interview question:** "A source changes a scalar field to an array. What do you do with
  your fact table?"
  - **Strong answer:** pick the grain the measures belong to. Feedback and load are per
    interviewer, so the grain is interview x interviewer, and the old scalar becomes a
    one-element case. Write that down as the grain, and enforce it with a uniqueness check.

### Bot rules checked against a truth that names the bots (T2.10, ADR-0029)
- **Concept:** three rules per visitor-day, first match wins: more than 60 job views in 10
  minutes, a known bot agent, a view-only session over 100 views. Ground truth version 4 names
  the bot visitors, so a test counts people flagged and bots missed, event by event.
  - The first version missed python-requests and Scrapy. The truth found them.
  - At dev, recall is 97.6%, no person is flagged, and every bot missed is a spoofed one at
    most 60 views in 10 minutes, the rule's own boundary.
- **Rejected alternative:** judging the rules by the share of traffic they flag. A rule can
  flag the right share and the wrong visitors.
- **Interview question:** "How would you validate bot-filtering rules?"
  - **Strong answer:** against labels, not totals: count false positives (people flagged) and
    false negatives (bots missed) separately, and explain every miss. With real data, label a
    sample by hand. Then watch the flagged share as a DQ warning, so a change in traffic shows
    up.

### DQ gates as a circuit breaker (T2.11a, ADR-0030)
- **Concept:** checks are declared in YAML and validated when they load, run in Spark SQL per
  layer, and a gate exits 1 when a blocking check fails, so nothing after it runs. Consumers
  keep the last good data. Results are append-only per attempt.
  - The volume check compares a day with the same weekday in the trailing 28 days, by a robust
    z-score. With four points the MAD can be near zero by chance, so it is floored at 10% of
    the median, a floor chosen from dev's numbers.
- **Rejected alternative:** Great Expectations, Soda or dbt tests. Each is a new dependency,
  and none runs inside EMR Serverless unless its packages ship with every job, while
  `requirements-spark.txt` is empty on purpose. Eleven check types over Spark SQL fit in a few
  hundred lines. DESIGN.md compares the options in T6.2.
- **Interview question:** "A data quality check fails at 3 a.m. What should happen?"
  - **Strong answer:** depends on whether it blocks. A blocking failure stops the pipeline at
    that layer, so dashboards keep yesterday's correct numbers instead of today's wrong ones,
    and the alert links to a runbook entry: what it means, usual causes, what to do. A
    non-blocking one alerts and lets data through. Decide which is which per check, in
    advance, and record every attempt so a retry doesn't erase the failure.

### A reconciliation that can fail (T2.11b, ADR-0031)
- **Concept:** X-01 checks that silver accounted for every line it read. The first version
  summed silver's own counts (written + quarantined + duplicates = read), which can't fail:
  duplicates are defined as what is left. Now it compares the run's record with the rows
  actually found in the tables by `_run_id`.
- **Rejected alternative:** trusting the job's own counters. They come from the same code
  that would have the bug.
- **Interview question:** "How do you know a reconciliation check is meaningful?"
  - **Strong answer:** make it fail on purpose. If you can't construct data that breaks it,
    it's an identity, not a check. Compare two independent sources: what the job says it wrote,
    and what is actually in the table.

### Verifying a warehouse load before it commits (T2.12, ADR-0032, ADR-0033)
- **Concept:** each table loads in one transaction: copy into staging, merge or replace, then
  compare row counts and per-column checksums with the Parquet, still inside the transaction. A
  mismatch rolls back, is recorded in `ops.load_audit`, and the warehouse keeps its last good
  data. Unchanged files are skipped by fingerprint.
  - A load skips a table whose files didn't change, so it can't see a row deleted there by
    hand. The warehouse gate (X-04) counts every table on every run, and caught exactly that
    in the drill.
- **Rejected alternative:** verifying after commit. A mismatch would already be visible to
  dashboards, and fixing it needs another load.
- **Interview question:** "How do you make sure the warehouse matches the lake?"
  - **Strong answer:** verify inside the load's transaction, so a bad load never becomes
    visible, and check something stronger than row counts (checksums per column). Then check
    again independently of the load, every run, since data can change outside it.

### Metrics as views: rows for percentiles, counts for ratios (T2.13a, ADR-0034)
- **Concept:** one plain view per metric, in portable SQL (a test bans Postgres-only
  spellings, for Redshift). A percentile can't be summed across cuts, so its view keeps a row
  per unit and the dashboard takes p50 over whatever cut it shows. A ratio keeps numerator and
  denominator per fine cut, so any grouping sums them and divides last.
- **Rejected alternative:** pre-aggregated metric tables. They are faster, but each cut is a
  new table, and a pre-computed median per org can't give the company median.
- **Interview question:** "Why not just store the median time to hire per org per week?"
  - **Strong answer:** medians don't add up. The company median isn't the average of org
    medians. Store the rows (or a sketch at scale) and compute percentiles at the grain asked
    for. Ratios are fine pre-aggregated, as long as you store numerator and denominator, not
    the ratio.

### Checking the warehouse against the generator's truth (T2.13b, ADR-0035)
- **Concept:** `metrics check-ground-truth` compares the warehouse with what the simulation
  actually did: hires and offers by month, channel and internal exactly; the job board fact
  exactly; interviews within the injected loss; and each hidden effect (HT1 to HT4) graded
  against its band. If the truth's own effect missed its band (a preset too small to show it),
  the check warns instead of failing.
- **Rejected alternative:** checking only internal consistency (facts against silver). That
  proves the pipeline agrees with itself, not that it measures the business correctly.
- **Interview question:** "How do you test a pipeline end to end when you don't know the right
  answer?"
  - **Strong answer:** build data where you do know it. Here the generator records what it
    simulated, and the injected faults, so every count is either exact or explained by a named
    fault. In production, the equivalents are a source-of-record total, a known test cohort,
    or a hand-audited sample.

### Dashboards as code (T2.14, ADR-0036)
- **Concept:** a bootstrap builds both Metabase dashboards over its REST API, matching objects
  by name and updating them in place. It owns its collection, so a question it no longer
  defines is archived. Periods end at the data's newest event, never the wall clock.
- **Rejected alternative:** building dashboards by hand and exporting screenshots. They drift
  from the SQL, and nobody can rebuild them.
- **Interview question:** "How do you keep dashboards in sync with metric definitions?"
  - **Strong answer:** the dashboard reads the metric views, never its own SQL copies, and
    it's built by an idempotent script in the repo, so a review covers both. Windows anchor to
    the data's as-of, so a stale pipeline shows a stale date instead of an empty week.

### A process per step, and a smoke run that measures memory (T2.15, ADR-0037)
- **Concept:** `run pipeline` runs each step as its own `hirestream` process under one run id,
  stopping at the first failure: what Airflow will run, with each step's memory its own. The
  smoke runs the whole chain on one preset in a throwaway lake and databases, every Spark job
  on the default 1 GB heap, and reports time, RSS and the G1 heap per step.
  - `wait4` reported 94 MiB for every Spark step: PySpark's JVM is a child the Python process
    never waits for. The smoke samples the whole process tree and reads the JVM's GC log.
  - Heap levels come from young, mixed and full collections only. A remark pause copies
    nothing, and one read 919 MiB where survivors were 586.
- **Rejected alternative:** one process sharing a Spark session. It is faster, but one job's
  memory would include the jobs before it, and it isn't what production runs.
- **Interview question:** "Your tests pass but the job runs out of memory in production. How do
  you catch that earlier?"
  - **Strong answer:** test memory on real sizes, not just correctness on small inputs. Run
    the real chain at scale on a fixed heap, and report what survives garbage collection per
    job, plus any full collection. Treat a job near its limit as a plan problem, not a memory
    setting.

### When each role began, inside the SCD2 (T2.16, ADR-0038)
- **Concept:** HT3 says employees long in their role apply internally more. That needs tenure
  in role, which no HRIS field holds. A role is a team, a role family and a level; a version
  that changes any of them starts a role, and a new manager, city or reorg doesn't. The SCD2
  fold carries the role start, so incremental builds still equal full ones.
  - The check reads it through the job board fact's point-in-time keys: each internal
    application meets the version in effect that day. At dev HT3 is 2.868 against the truth's
    2.883, and every day of difference traces to a named cause (first-day manager changes,
    transfers dated a day apart).
- **Rejected alternative:** the role start in SQL, a reset wherever the role key changes over
  the versions. Easy to write, but a first sighting needs `job_effective_date`, which gold
  doesn't keep, and every query would repeat the rule. Also rejected: any new version starting
  a role, which would count someone with a new manager as new in their role.
- **Interview question:** "How do you add a derived attribute to an SCD2 dimension that
  depends on history?"
  - **Strong answer:** carry it through the same fold that builds the versions, so it is
    consistent with them by construction and the incremental path keeps working. Define it
    once (what counts as a new role), and rebuild in full once when old versions lack it.

### Fitting a job to the heap by changing its plan (T2.17, ADR-0039)
- **Concept:** at full the silver gate ran out of memory in a uniqueness check, a plain
  `groupBy(keys).count()`. A hash aggregate's partial step runs in the scan's tasks, before any
  shuffle: 28 scan tasks each held about 790,000 nearly unique event ids, and merging their
  spills opened read buffers Spark doesn't count. Shuffling by the keys first, into one task
  per file of the table, moves the partial step after the shuffle. `dim_employee` had the same
  shape in its `lag` window (14.3 M rows in 8 tasks) and got the same fix: 974 MiB after old
  collections became 641 MiB, with the same rows.
- **Rejected alternative:** more driver memory. It would pass at this size and fail at the next,
  with the cause still there. Also rejected: more shuffle partitions, which don't touch an
  aggregate that runs before the shuffle.
- **Interview question:** "A job passed once at 974 MiB on a 1 GB heap. Ship it?"
  - **Strong answer:** no. A level that close to the limit is a failure that hasn't happened
    yet; the next run failed. Read the plan, find the operator holding too many rows per task,
    size its tasks from something the writer already chose (here a file per task), and pin
    that plan in a test.

### What a snapshot can't show, and a generator bug it hid (T2.18, ADR-0040, ADR-0041)
- **Concept:** gold builds movements by comparing an employee's rows in consecutive daily files.
  Changes that first show in the same file make one transition with one type, and a change in
  the first file makes none. At full, 6 of 3,576 transfers and promotions had no movement:
  first-day changes, two changes on one day, a held-back promotion exported with a
  termination, and one candidate who accepted two offers. Ground truth v5 now lists each change
  a snapshot may not show, with the reason and the day gold would date it; the check bounds
  each month by them and names every listed change gold missed. The double acceptance was a
  generator defect, so it was fixed (accepting an offer ends the candidate's other
  applications), not listed. On the fixed generator the full run passes 10 of 10, with 9 of
  3,595 changes listed and 4 named. One of the four is also the single row DQ check X-03 warns
  on, so two checks built separately point at the same transfer.
- **Rejected alternative:** making the truth mirror gold's classification order so the check
  stays exact. The generator would copy gold's rules, and a bug in them would pass. Also
  rejected: a tolerance, which names nothing.
- **Interview question:** "Your exact reconciliation passes at dev and fails by six records at
  full. What do you do?"
  - **Strong answer:** match the six one by one before touching the check. Sort them into what
    the data can't show (make the truth say so, by name and reason) and what is a real bug
    (fix it, with a test that forces the case, since the small preset never produced it). Keep
    the check strict everywhere else: two transfers of one person in one day still fail.

## Phase 3: Orchestration and incremental processing

### A grace period sized by the source's slowest correction (T3.0, T3.0b; ADR-0042, ADR-0043)
- **Concept:** X-02 expected an external hire in HRIS 7 days after the start, but the ATS records
  a no-start 1 to 10 days after it, so a real no-start could still read `hired` and warn (one did
  at full). X-02 and X-03 now wait 14 days: the longest correction, a missing snapshot day and a
  margin, and two whole weeks keep the cutoff on the logical date's weekday. A test fails unless
  the grace outlasts the generator's longest correction at every preset.
- **Rejected alternative:** keeping 7 days and accepting the warnings: a check that warns on
  correct data teaches people to skip its warnings, and a real miss goes with them. Exactly the
  generator's 10 days would leave no margin for a missing snapshot day.
- **Interview question:** "A cross-source check warns on records that turn out fine. Loosen it?"
  - **Strong answer:** find why the sources disagree in time, size the wait from the slowest
    legitimate correction, and tie it to that number with a test, so a change in the source
    breaks the test instead of bringing back false alarms.

### A rate needs a floor on a quiet day (T3.2a, ADR-0045)
- **Concept:** S-SCH-02 fails when more than 1% of a run's lines go to quarantine. Dev's
  scheduling service sends 17 to 205 lines a day, so one stray line can be 0.5% to 5.9% of a
  run: 16 of 367 days failed, 9 of them for one to three ordinary malformed lines. A
  reconciliation now takes `min_left_to_fail`: past 1%, S-SCH-02 fails only from 3 quarantined
  lines up and warns below. 3 dev days a year fail instead of 16.
- **Rejected alternative:** a floor of 5 lines, which no dev day reaches, the injected timezone
  bug's days included, so the gate would miss the incident it exists for; or 1% of the trailing
  week, which still fails 13 days and reports a problem days after it starts.
- **Interview question:** "Your quality gate blocks the pipeline every Sunday."
  - **Strong answer:** a ratio over a small denominator is noise. Keep the rate for the days it
    means something, require an absolute count before blocking, and still warn below it, so the
    quiet day stays visible.

### Airflow as a thin shell over the CLI (T3.1, ADR-0044)
- **Concept:** the official Airflow 3.4.0 image, a Temurin 17 JRE pinned by tag and digest, and
  hirestream in a virtualenv of its own, installed from its wheel. Airflow's Python can't import
  hirestream and the virtualenv can't import Airflow, and a test checks both. Every task is a
  BashOperator running a `hirestream` command, so anything a DAG does runs the same way on a
  laptop or in CI.
- **Rejected alternative:** hirestream in Airflow's own environment, where Airflow's constraints
  and the project's lock want different pyarrow versions, so upgrading either could break the
  other; or ExternalPythonOperator, which runs Python callables and so puts code in the DAG.
- **Interview question:** "Why not put the transformation logic in the DAG?"
  - **Strong answer:** a DAG decides when and in what order. Logic in the package is tested
    without Airflow and runs the same everywhere, and an Airflow upgrade can't move the
    pipeline's dependencies.

### A run id that makes reruns safe, and where that stops (T3.2b, T3.6; ADR-0046)
- **Concept:** `hirestream_daily` has no schedule: a run processes the simulated day of its
  logical date. Every task of a DAG run gets one id, `daily-<day>-<8 hex of Airflow's run id>`,
  kept by retries and clears. Silver and gold find their records under it and skip, a gate checks
  again under a new attempt, and the load skips files it loaded. T3.6's drill found the edges: a
  clear reads no bronze that landed after its silver ran, and once a later day's run had rebuilt
  ATS silver, a whole-run clear of an earlier day failed there, after publishing. Both are closed
  below: the chain refuses that clear before it writes (T3.7), and a day runs again under a new
  run id (T3.8).
- **Rejected alternative:** a new id per try. A retried gate would judge the silver runs of
  another id, which hold nothing.
- **Interview question:** "How do you make a task safe to retry?"
  - **Strong answer:** give the attempt an identity that survives the retry, make each job's
    commit point a write-once record under it, and check for that record first. Then say the
    limit out loud: the same id can't pick up new input, and that takes a new run.

### A landing step that checks instead of copying (T3.2c, ADR-0047)
- **Concept:** SPEC's landing copies the HRIS file into bronze, but the export already arrives
  there. `ingest hris --date D` checks the file silver will read, the latest revision: not empty,
  gzip to the end, UTF-8, and a header naming the required columns. A missing file passes for
  S-HR-01's warning, and a short file passes for S-HR-02.
- **Rejected alternative:** counting rows against the day before here, which duplicates S-HR-02;
  or failing on a missing file, which would stop a day a year over a non-blocking check.
- **Interview question:** "What goes in a landing check, and what in a DQ gate?"
  - **Strong answer:** landing asks whether the next step can read the file at all. The gate
    asks whether what it read is plausible. A short file reads fine, so the gate compares it
    with yesterday's.

### A summary that runs after a failure without hiding it (T3.2d, ADR-0048)
- **Concept:** every run publishes each step's state, silver's counts, quarantine by reason and
  its gates' results into `ops.pipeline_runs` and three tables beside it, then alerts once if
  it failed. In Airflow it is a teardown task: it runs after a failure and doesn't decide the
  run's state. It copies the DQ attempts a failed run never loaded, so the warehouse holds the
  evidence.
- **Rejected alternative:** a last task with `trigger_rule="all_done"`, which runs after a failure
  but, as the run's leaf, would turn a failed run green when it succeeds; Airflow callbacks,
  which put the logic in the DAG, so a local `run pipeline` would publish nothing.
- **Interview question:** "How do you report on the runs that failed?"
  - **Strong answer:** a teardown records every step and the failing gate's results into the
    warehouse the dashboards read, replacing the run's rows so a rerun republishes, and sends
    one alert per run rather than one per task.

### Bulk must equal day by day (T3.3, T3.3b; ADR-0049, ADR-0050)
- **Concept:** `hirestream_backfill` runs the daily chain in bulk, and the promise is the same
  silver, quarantine and gold tables as daily runs from the lake's first day, once every object
  has been read. `make equality` builds tiny both ways (about 26 minutes). It runs after the
  merge, nightly and on demand, stops itself at 90 minutes as a failure, and a failed run on
  main is the next task.
- **Rejected alternative:** keeping it on pull requests, where every transform change would wait
  43 minutes.
- **Interview question:** "How do you know your incremental logic is right?"
  - **Strong answer:** build the same data both ways and compare every table, run it where it
    doesn't block review, and make a red run impossible to ignore.

### A bug that only shows in motion (T3.4a, ADR-0051)
- **Concept:** designing the live tail found ATS decisions stamped before the change they
  follow: a submission late at night in Seattle, rejected the next morning in Bengaluru, which
  is earlier in UTC. A backfill's final state hides it; a feed in time order doesn't. A decision
  now waits for the application's last change, with the same random draw, so nothing else
  moves: 2 stage changes at tiny, 93 at dev.
- **Rejected alternative:** drawing a new moment after the last change, which shifts every later
  draw of the ATS stream and changes most of the output, with a recalibration to show nothing
  that matters moved.
- **Interview question:** "Your data was right at rest and wrong in motion. How?"
  - **Strong answer:** final-state checks can't see order. Replay in time order, assert that
    each entity's changes run forward, and fix the source without moving the random stream, so
    the fix stays local.

### Holding days back so a backfill becomes a live feed (T3.4b, ADR-0052)
- **Concept:** `generate backfill --hold-back-days N` stops early, and `generate live-tail`
  replays from the start without writing, checking every file against the manifest, then lands
  a simulated day at a time with true timestamps. Hold-back plus tail writes what a full
  backfill writes, byte for byte. One day's ATS rows span about 37 hours of UTC, so the
  extract's overlap went from 1 h to 24 h; the worst lateness, 12.2 h at tiny to 13.5 h at full,
  is pinned by tests that fail within a few hours of it.
- **Rejected alternative:** writing each ATS row once its time has passed, which lands some
  applications before their requisition (32 of 4,151 at tiny) and splits a day's transaction;
  moving each day's ATS times into its UTC day, which falsifies the times everything downstream
  measures; or saving the simulation's state, a pickle tied to its classes' layout, instead of
  replaying it.
- **Interview question:** "How do you size a watermark overlap?"
  - **Strong answer:** measure the worst lateness over the whole range at every scale, keep a
    margin, and pin it with a test that fails before the margin runs out.

### Triggering each day exactly once (T3.4c, ADR-0053)
- **Concept:** the tail triggers each landed day's daily run through Airflow's REST API before
  the manifest records the day, under a run id naming the day and the generator run. A tail
  killed in between lands the day again and triggers again; Airflow answers 409, and the tail
  finds its own run. A 409 without its run stops the tail. Phase 3's exit: 14 days at dev
  through Airflow, 21 daily runs, the ground truth 10 of 10, no manual step.
- **Rejected alternative:** recording the day first, which a killed tail turns into a landed day
  with no run; a task per day in the DAG, which would have to know the days but can't read the
  lake.
- **Interview question:** "How do you get exactly once across a crash?"
  - **Strong answer:** do the side effect before recording progress, key it deterministically,
    and treat "already exists" as success only when the existing one is yours.

### Proving a correction flows with a counterfactual (T3.5)
- **Concept:** `late_burst` holds six hours of one day's scheduling events back three days. Two
  lakes from one seed, one with the incident: chaos moves only arrival times, so corrected means
  equal to the lake where nothing was late. Until the arrival day only the scheduling tables
  differ; from it every table matches, lake and warehouse. Silver lists bronze by arrival,
  stores by event date and records the dates it touched, and gold recomputes what was touched.
  No gate noticed the burst, which led to S-SCH-06 (T3.9, below).
- **Rejected alternative:** asserting specific rows, which breaks with any change to the
  generator and checks only the cases someone thought of.
- **Interview question:** "Monday's data arrives on Thursday. What happens?"
  - **Strong answer:** Thursday's run reads it, since ingestion is keyed on arrival, writes it
    into Monday's partition, and recomputes only the records with events that day. Monday's
    numbers are wrong until Thursday, and Thursday's silver gate warns that a window of sends
    arrived together, a day late (S-SCH-06), so readers know the numbers moved. Lateness is
    closed by detection per source, not by a bigger window.

### A circuit breaker, and how to reset it (T3.6)
- **Concept:** an HRIS file with 60% of its rows fails S-HR-02 (rows against yesterday) and
  S-HR-04 (active employees missing) at the silver gate, so the run stops before gold, and gold
  and the warehouse keep the day before. The next day fails S-HR-02 too, compared with the
  partial day. A corrected revision is read by the next run, which has a run id of its own; a
  clear can't read it. If nobody acts, the third day passes and gold differs only in
  `_first_seen_date` on the versions the file left out (one at tiny, five at dev), because
  absence never closes an SCD2 version.
- **Rejected alternative:** publishing the other sources while HRIS waits. Gold's facts resolve
  keys against the dimensions, so tables would publish out of step; SPEC's breaker is per run.
- **Interview question:** "A partial HR file lands. Walk me through it."
  - **Strong answer:** the gate catches it by comparing with yesterday, nothing downstream
    publishes, and the alerts name the checks and the runbook. Ask for a corrected revision and
    never overwrite bronze; the next run reads it and publishes everything held back. The
    trade-off is that one source's bad file holds every source's day.

### Refusing a rerun before it writes (T3.7, ADR-0054)
- **Concept:** T3.6's drill found that a clear of an earlier day, once a later day's run had
  rebuilt ATS silver, published a rebuild under the earlier run's name and only then failed. The
  chain now keeps a run register in the lake, per generator run: a registered run may run again
  only while no run has registered after it, a new run only for the latest day or a later one,
  and a run id names one day. Every step checks it before its process starts, so a refused run
  writes nothing, and its summary publishes nothing and alerts once.
- **Rejected alternative:** teaching ATS silver to recognise a finished run by its touched file.
  That mends the one step that failed and leaves every other step free to publish an earlier day
  after a later one.
- **Interview question:** "Someone reruns Tuesday after Wednesday's run. What stops it from
  overwriting Wednesday?"
  - **Strong answer:** order is a property of the whole pipeline, so check it once, when the run
    is admitted, before any step writes: only the latest run may run again, and a new run can't
    go back in time. Keep that state beside the data it protects, write it atomically, and make
    the refusal loud once: one alert, nothing published.

### Running a day again without losing the first run (T3.8, ADR-0055)
- **Concept:** Airflow keeps one run per DAG and logical date, and a clear keeps the run's id, so
  it reads nothing that landed since. A rerun is a run of the same DAG later on the same day:
  another logical date to Airflow, the same simulated day to the DAG, which takes the logical
  date's UTC date, and a run id of its own. It reads what has landed, publishes with a summary
  of its own, and still waits behind the daily runs.
- **Rejected alternative:** a separate rerun DAG with a day parameter. Concurrency limits are per
  DAG, so it could run beside a daily run, and the register could only refuse one of them after
  it had started.
- **Interview question:** "Airflow allows one run per logical date. How do you reprocess a day
  and keep the original run?"
  - **Strong answer:** separate the business date from the run's identity. Take the day from the
    logical date's date, trigger the same DAG later that day, and derive the pipeline's run id
    from the DAG run id. The first run's history stays, and the new run queues with the others.

### Telling a burst from ordinary lateness by its shape (T3.9, ADR-0056)
- **Concept:** about 2% of scheduling lines arrive over a day late in normal operation, each with
  its own lag, so late lines scatter. A burst is every line sent in a few hours arriving
  together. S-SCH-06 takes each 6-hour window of sends and the share of it that arrived a day
  late on the logical date: ordinary days reach 0.058 at dev, a burst is 1.0. It warns and never
  blocks, since late lines are correct and the run already rebuilds their days.
- **Rejected alternative:** a threshold or robust z-score on the day's count of late lines. The
  count grows with volume (dev's ordinary days have more late lines than tiny's burst), and with
  a median of 1 to 3 a day the z-score makes an ordinary day a 5-sigma event.
- **Interview question:** "How would you detect a delayed batch in a stream that's always a
  little late?"
  - **Strong answer:** measure what makes the incident different, not how big it is. Ordinary
    lateness is independent per event; a delayed batch is correlated in send time. Compare each
    window of sends with itself, set the threshold from clean data at more than one volume, and
    show it fires on an injected incident and nowhere else.

### Slow tests after the merge, and someone to answer them (T3.10, ADR-0057)
- **Concept:** the drills take about 9 minutes at tiny on a laptop, too long for `e2e-tiny`'s 10
  minutes on a runner, so like the equality test they run after the merge, nightly and on
  demand, never on a pull request, and aren't required checks. A failed run on main that PROGRESS doesn't name is the next task, so a
  red run can't sit unnoticed.
- **Rejected alternative:** a second job in the equality workflow. A workflow has one paths
  filter, and the two depend on different code: the drills judge the gates and compare the
  warehouses, which the equality test never reads.
- **Interview question:** "Your test suite is too slow for pull requests. What do you do?"
  - **Strong answer:** keep the fast, high-signal tests on the PR and move the slow ones after
    the merge, but only with a rule that makes their failures someone's next task, a paths filter
    so each run means something, and a nightly for what the filter misses. Without the rule,
    post-merge tests turn into a dashboard nobody reads.

## Phase 4: AWS

## Phase 5: Tuning and COE

## Leadership Principles story map (T6.3)
| Leadership Principle | Story | Evidence |
|---|---|---|
| Customer Obsession | | |
| Ownership | | |
| Dive Deep | | |
| Insist on the Highest Standards | | |
| Frugality | | |
| Bias for Action | | |
| Deliver Results | | |
