# NOTES: HireStream engineering log

Honest log of real problems, newest last. Not polished: what broke, why, and what changed.

Entry template:
```markdown
## YYYY-MM-DD: <one-line problem> (T<id>)
- **Symptom:**
- **Root cause:**
- **Fix:**
- **Lesson:**
```

## 2026-09-23: the spec's Spark default was already stale (T0.4)
- **Symptom:** the spec named `emr-spark-8.0.0` (Spark 4.0.x) as the default. The EMR Serverless
  release list showed `emr-spark-8.1.0` (Spark 4.1.1, LTS), published 2026-09-08.
- **Root cause:** the spec was written before 8.1.0 shipped. Version tables in design docs go stale
  within months.
- **Fix:** ADR-0002 pins 8.1.0 after checking Spark, Java, Python, region, and ARM64 support in the
  AWS release guide. The pins moved into code (`hirestream.versions`) with a drift test.
- **Also found:** new accounts get a default EMR Serverless quota of 16 concurrent vCPUs, below the
  spec's planned 32-vCPU application cap (ADR-0003 G9, for T4.2). EMR 8.1.0 also changed Spark
  config from "job replaces application" to "merged" (for T4.3).
- **Lesson:** treat every version in the spec as a hypothesis. Check it at the task that uses it,
  and keep the checked value in code so a test can enforce it.

## 2026-09-24: numpy 2.5 dropped Python 3.11 (T1.1)
- **Symptom:** PyPI's latest numpy (2.5.3) declares `requires-python >=3.12`. We are pinned to 3.11
  by ADR-0002 (EMR's default PySpark Python).
- **Root cause:** numpy follows the scientific-Python support schedule (SPEC 0) and drops old Python
  versions on a fixed calendar. EMR moves more slowly.
- **Fix:** `numpy>=2.4.6,<2.5`, with the reason commented in `pyproject.toml`. uv would have picked
  2.4.6 anyway; the explicit cap makes the constraint visible instead of accidental.
- **Lesson:** a runtime pin (Python 3.11) quietly caps every library. When ADR-0002 is superseded
  (for example, EMR defaulting to 3.12), revisit this cap.

## 2026-09-24: two conftest.py files broke mypy (T1.1)
- **Symptom:** the mypy pre-commit hook failed with `Duplicate module named "conftest"` once
  `tests/unit/generator/conftest.py` joined `tests/conftest.py`. The commit was blocked.
- **Root cause:** without `__init__.py`, mypy maps both files to the top-level module `conftest`.
- **Fix:** made `tests/` a package (`__init__.py` in `tests/`, `tests/unit/`, and
  `tests/unit/generator/`), so they become `tests.conftest` and `tests.unit.generator.conftest`.
- **Lesson:** decide the test-package layout before the second conftest appears. The hook caught it
  before it reached CI.

## 2026-09-24: CLI test passed locally, failed in CI (T1.1)
- **Symptom:** `test_bad_arguments_exit_2[--seed]` failed only on GitHub Actions. The output did
  contain `--seed`, but it was wrapped in `\x1b[...m` sequences.
- **Root cause:** rich (used by Typer for error boxes) turns colour on when it detects CI
  (`GITHUB_ACTIONS`/`FORCE_COLOR`). Colour codes split the substring the test searched for. A local
  terminal run under pytest has no TTY, so there was no colour and the test passed.
- **Fix:** the CLI tests strip ANSI codes and collapse rich's line wrapping before matching.
  Reproduced locally with `GITHUB_ACTIONS=true FORCE_COLOR=1 uv run pytest tests/unit/test_cli.py`.
- **Lesson:** assertions on human-facing output must normalise it. The branch ruleset blocked the
  merge until CI passed, which is exactly what T0.6 was for.

## 2026-09-24: Faker's en_IN names include a curly apostrophe (T1.2)
- **Symptom:** while checking which characters Faker emits, one en_IN surname came back as
  `D’Alia`, with U+2019 RIGHT SINGLE QUOTATION MARK rather than an ASCII apostrophe. Ruff's
  ambiguous-character rules (RUF001/RUF002) also flagged it when it went into a test and a
  docstring.
- **Root cause:** real name data contains typographic punctuation. A naive `first.last` email
  builder would have put a non-ASCII character into a work email address.
- **Fix:** email local parts are NFKD-folded to ASCII and stripped to `[a-z0-9]`, so this surname
  becomes `dalia`. Names keep their original form, since HRIS CSVs are UTF-8 by contract (§7.5).
  The test writes the character as `\u2019` so the source stays unambiguous.
- **Lesson:** look at what the data actually contains before writing normalisation. Silver email
  hashing (`lower(trim(email))`) is safe because addresses are already ASCII, but names must stay
  UTF-8 all the way through.

## 2026-09-24: dev showed fewer leave starts than the config implies (T1.3)
- **Symptom:** one dev run produced 44 leave starts. `leave_annual` 0.02 × 3,000 employees suggests
  about 60.
- **Root cause:** not a bug. Across 20 seeds the mean is 54 (sd 4). Leave only starts for *active*
  employees, and with no hires until T1.4/T1.6, active headcount falls by about 12% over the year
  (average ≈ 2,800). One run at 44 is just a low draw.
- **Fix:** none to the engine. The rate test uses bounds taken from the 20-seed means, not the
  naive rate × headcount.
- **Lesson:** check a suspicious rate against a seed sweep before touching code. Until hires exist,
  every workforce count at full is about 17% below "rate × starting headcount". T1.10's
  calibration has to use exposure (employee-days), not starting headcount.

## 2026-09-24: Pareto(1.2) popularity was unstable (T1.4)
- **Symptom:** while sizing the plan, 1M popularity draws normalized to mean 1 had a sample mean
  of 1.84 and a maximum of 969,000×.
- **Root cause:** Pareto with α ≤ 2 has infinite variance, and at α = 1.2 the mean converges very
  slowly. Across 200 seeds, 1,000 reqs averaged anywhere from 0.62 to 1.46 (worst 12.3).
- **Fix:** truncate the raw draw at 200 and normalize by the exact truncated mean (ADR-0006). The
  sample mean now stays within 0.88–1.10 and the maximum is about 51×. `pareto_alpha > 1` is
  validated.
- **Lesson:** measure a distribution's sample behaviour at realistic sizes before wiring it into a
  simulation. Interviewer popularity (T1.7, α = 1.5) has the same problem.

## 2026-09-24: the growth plan crashed once no team was left (T1.4)
- **Symptom:** the one-team edge test (the team dissolves under heavy attrition) raised inside
  `rng.integers(0)`.
- **Root cause:** the plan kept opening growth seats (headcount below target) and tried to copy an
  employee from an empty list of team members.
- **Fix:** no members means no growth seats. The plan is still recorded with `seats = 0`.
- **Lesson:** the degenerate-org fixture from T1.3 paid for itself again. Every new subsystem should
  run on it.

## 2026-09-24: the test suite slowed from ~70 s to 212 s (T1.5)
- **Symptom:** after the job board joined the day loop, `make test` took 212 s under coverage. HRIS
  and CLI tests took 14–36 s each.
- **Root cause:** every test that called `simulate()` now generated about 250k job-board events it
  never inspected, and coverage tracing slows the per-event Python loop about 3×.
- **Fix:** HRIS and CLI tests use a near-silent job-board config. HRIS output doesn't depend on the
  job board, and tiny's hashes match `main`. One CLI run stays on the default config to pin the
  summary numbers. The suite is now 147 s.
- **Lesson:** when a subsystem joins a shared loop, check the test-time cost for everyone else, not
  just for its own tests.

## 2026-09-24: a calibration check was flaky at reduced volume (T1.5)
- **Symptom:** a bot-share test failed at 17.2% (target 5–15%) on a run with base views cut to a
  third to keep collected events small.
- **Root cause:** the run had only about 31 bot sessions, each with a uniform 30–300 views, so the bot
  share of events had a standard deviation of about 2.5 points. That run was +1.8 sd high. The
  generator was right; the sample was too small.
- **Fix:** structural bot checks stay on the small run. The calibration band is checked on a
  default-volume tiny run through the counting sink (9.8%).
- **Lesson:** calibration bands need samples large enough for the band to mean something. Work out
  the variance before choosing the fixture.

## 2026-09-25: evergreen reqs take most hires, so regular reqs rarely fill (T1.6a)
- **Symptom:** at dev, 109 reqs filled against 173 expired, a `req_fill_rate` of about 39% (target
  80–92%). Headcount shrinks about 3% a year even though the growth plan targets +5%.
- **Root cause:** evergreen reqs (popularity × 25, 20–50 seats refilled every month) take about 71%
  of hires and 62% of applications. Regular reqs expire with a median of 9 applications, while a
  hire takes about 69. This is the dominance ADR-0006 and ADR-0007 predicted.
- **Fix:** none in T1.6a, because tuning parameters needs an ADR. It's T1.10's first target: base
  views, `evergreen_multiplier`, evergreen seats. Everything else is already in range: applications
  per hire, acceptance, internal fill rate, time to fill, HT2.
- **Lesson:** close the loop early. Calibration problems only show once every subsystem runs
  together.

## 2026-09-25: two test assumptions the engine was right to break (T1.6a)
- **Symptom:** with `no_start_probability = 0` there were still no-starts, and 48 internal hires
  came from only 41 distinct employees.
- **Root cause:** an internal hire can't start if the employee leaves or the team empties before the
  start date (`could_not_start`, by design). With internal browsing turned up to 0.3 a day, some
  employees are hired internally twice.
- **Fix:** the tests assert those facts instead: every no-start in that run is `could_not_start`,
  and transfer events equal internal hires.
- **Lesson:** when a test fails, check the assumption before the code. Here the engine was right.

## 2026-10-06: HT1 came out at 4.46 because almost nobody was overloaded (T1.7a)
- **Symptom:** at dev the overloaded / normal median feedback-latency ratio was 4.46, against a
  band of [1.6, 2.4] for a ×2.0 multiplier.
- **Root cause:** the multiplier worked; the comparison group was tiny.
  - **Load:** about 11k interviews a year spread over about 3,000 eligible employees is 0.07 per
    person-week.
  - **Overload:** only about 1% of feedback came from a week over the cap, from 5 interviewers.
  - **The ratio:** 86% of that feedback came from chronically slow interviewers (×3), so the
    ratio measured slowness, not overload.
  - **The spec:** its selection rule never did the arithmetic.
- **Fix (ADR-0010):**
  - Only a trained 10% of employees interview.
  - The over-cap penalty compounds with each interview past the cap; a flat ×0.3 let a few
    interviewers reach 79 a week.
  - Slowness is spread evenly over popularity.
  - HT1 is labelled by final weekly load, as the warehouse will compute it.
- **Lesson:** with a heavy-tailed population, check how many distinct units carry an effect before
  trusting a ratio of medians. Ten people make a sample of ten, not of 300 rows.

## 2026-10-06: actions scheduled for "today" were silently dropped (T1.7a)
- **Symptom:** the median latency of submitted feedback was 22 h, but the draws had a median of
  18 h.
- **Root cause:** `step` popped today's agenda list and then iterated over it. Anything scheduled
  for today while today ran went into a new list that nobody read. That included feedback arriving
  the same UTC day as its interview, a large share with an 18 h median. The lost short latencies
  biased the median upwards, and those stages waited for the 7-day cap.
- **Fix:** drain the agenda in a loop until today's entry is empty.
- **Lesson:** event-queue simulations need "schedule into the current tick" handled explicitly.
  The bug only showed when I measured what was emitted rather than what was drawn.

## 2026-10-06: a reopened req crashed on a recruiter who had left (T1.7a)
- **Symptom:** `KeyError` in `Requisitions._index` while I was instrumenting a run.
- **Root cause:** a filled req keeps its `recruiter_id`. If that recruiter leaves before a no-start
  reopens the seat, `reopen_seat` re-indexes a recruiter who is no longer in the load table. Seed
  1602 never took this path until the scheduler shifted hire timing.
- **Fix:** a reopened req with a stale recruiter gets the least-loaded available one (or waits
  unassigned). The fix has its own regression test and commit, and no previously completed run
  changes.
- **Lesson:** "closed" objects keep references to the world as it was. Re-validate them when they
  come back to life.

## 2026-10-06: two test assumptions the new data broke (T1.7b)
- **Symptom:** after panels changed the random draws, two T1.7a tests failed on tiny. One said a
  decision came before the feedback cap. The other said a reschedule's `previous_start` didn't
  match the interview's start.
- **Root cause:**
  - **The cap:** the test measured it from the stage's last interview of any kind, here a candidate
    no-show three days after the last completed interview. The engine measures it from the last
    completed interview, because a no-show has no feedback to wait for, and that is the rule
    ADR-0010 means.
  - **The starts:** the test compared them as strings. An interview booked before the bug window
    and moved during it has an aware `scheduled_start` and a naive `previous_start` for the same
    instant.
- **Fix:** the tests now measure the cap from completed interviews and compare starts as instants,
  reading naive ones in the interview's zone, as silver will.
- **Lesson:** tests on generated data pass on the draws they happen to see. A change of seed, or a
  new feature that shifts the draws, is a free fuzz run, so treat its failures as questions about
  the test as much as about the code.

## 2026-10-07: orjson's bytes kept a 4 KiB buffer each (T1.8a)
- **Symptom:** with bronze writing on, dev's peak memory went from 142 MB to 247 MB, though the
  delivery queue never held more than about 13k lines.
- **Root cause:** tracemalloc pointed at one line, `orjson.dumps(body)`: 5.7k live allocations of
  about 4 KiB each. orjson's result keeps its whole output buffer, 4,098 bytes for a 441-byte line.
  Lines wait about a day in the queue, so every waiting line cost 9× its size.
- **Fix:** copy each line to its own size (`memoryview(...).tobytes()`, about 1 µs). Peak memory
  fell to 181 MB.
- **Lesson:** `sys.getsizeof` reports the object's length, not the allocation behind it, so measure
  retained memory with tracemalloc. And speed-focused libraries make memory trade-offs you only see
  when results are kept.

## 2026-10-07: flushing at the next midnight wrote 146 straggler parts (T1.8a)
- **Symptom:** tiny's bronze had 146 hours with a second part, though every hour held far fewer
  lines than the roll limit.
- **Root cause:** I flushed day D's queue at D+1's UTC midnight, assuming the next day's events
  start then. Job-board sessions follow each visitor's local day, so Bengaluru (UTC+5:30) browses
  from 18:30 UTC the evening before, into hours already written.
- **Fix:** flush one day behind (after day D, write what arrived before D's midnight). No straggler
  parts remain, and memory still holds only about a day of lines.
- **Lesson:** in a day-stepped simulation with local time zones, "the day" is not a UTC day.
  Ask what the earliest timestamp of tomorrow's work can be.

## 2026-10-07: timings swung 3× from run to run on WSL2 (T1.8a)
- **Symptom:** the same dev backfill took 1:04, then 1:41, then 2:17. Main took 26–47 s through
  the day.
- **Root cause:** bronze adds 16.5k hour folders and files per dev run. On this WSL2 virtual disk,
  `mkdir` ranged from 0.46 ms to 1.07 ms per call, and a plain loop creating 16.5k folders and
  files took 21 s, then 6 s, on back-to-back runs. The first chaos benchmark was also skewed by
  first-run garbage collection (48 µs per event, against 1.4 µs with GC off).
- **Fix:** measure main and the branch back to back, look at profiles rather than one wall time,
  and tune the CPU-side costs: `mkstemp`, per-line concatenation, and heap pushes. The filesystem
  part comes with SPEC's hourly layout. T1.11 measures `full`.
- **Lesson:** on a shared or virtualized disk, one wall-clock number is an anecdote. Profile, and
  compare against a baseline taken at the same moment.

## 2026-10-07: a batch-limit test that tested the other limit (T1.8b)
- **Symptom:** none. The test passed, which was the problem. I wrote 600 records of 10 KB "so the
  5 MiB cap splits them" and asserted two calls.
- **Root cause:** 500 records × 10 KB is 5.0 MB, under 5 MiB, so the 500-record count limit made
  the split. Deleting the byte check from the sink would have left the test green.
- **Fix:** 600 records of 20 KB (12 MB). The calls must be [261, 261, 78], fewer than 500 each, so
  only the byte limit can produce them.
- **Lesson:** a limit test should be impossible to pass through any other limit. Work out which
  constraint binds before writing the assertion.

## 2026-10-07: JSON Schema details that would have weakened the contracts (T1.9)
- **Symptom:** none in the end. A design review tried candidate contracts and test helpers against
  jsonschema before anything shipped, and found three traps.
- **Root cause:**
  - **`1.0` is an integer** in Draft 2020-12, so a producer emitting floats would pass, while
    Spark's `LongType` rejects them.
  - **`if/then/else` on `interview_type`** turned one upper-cased value into three errors (`enum`,
    plus `type` on two fields from the `else` branch). Silver needs one reason per bad line.
  - **Validating Python dicts isn't validating the wire.** A tuple fails as an array though orjson
    writes a JSON array; NaN passes as a number though orjson writes `null`.
- **Fix:**
  - tests use a strict-integer type checker
  - the conditional is two `if/then` rules with `required` inside each `if`
  - every event is validated after an orjson round trip
- **Also:** jsonschema runs about 3× slower under coverage tracing. The default suite validates
  every scheduling event and a sample of job-board events (marked `no_cover`). The literal
  every-event check is a slow test: 56 s for about 259k events.
- **Lesson:** a schema is code. Test it with mutations that must fail in exactly one way, and
  validate the bytes consumers will actually read.

## 2026-10-07: sorted JSON keys scrambled the HT4 buckets (T1.10a)
- **Symptom:** the first `ground_truth.json` listed the HT4 buckets as `31-45`, `46-60`, `<=30`,
  `>60`.
- **Root cause:** byte-stable output needs `json.dumps(sort_keys=True)`, which sorts keys by code
  point. Digits (0x33, 0x34) come before `<` (0x3C) and `>` (0x3E). A reader walking the object in
  order, or a "declines monotonically" check, would compare the wrong neighbours.
- **Fix:** the buckets are an ordered list of `{bucket, decided, acceptance}`. `monotonic` is
  computed from the raw rates in bucket order, and a test pins the order.
- **Lesson:** canonical JSON is for bytes. When order means something, use a list.

## 2026-10-07: I blamed the measurement for a sampling fluke (HT2) (T1.10a)
- **Symptom:** at tiny (seed 1602), the realized HT2 ratio was 2.11 against a configured 1.8, at
  the top of its [1.5, 2.1] band.
- **First theory (wrong):** censoring in the stage history. Rejections are decided a little faster
  than advances, and req closures cut pending decisions short.
- **Root cause:** sampling noise. Recording the ratio as drawn at entry gave 2.14, so the gap was
  already in the draws. On this seed, referral applications advanced at 0.504 (expected 0.45,
  +2.4σ on 494) and career-site ones at 0.236 (expected 0.25, −1.7σ on 2,711). Seeds 1–4 at tiny
  draw 1.73–1.85.
- **Fix:** nothing in the simulation. `ground_truth.json` keeps `drawn_ratio` beside the realized
  ratio, so a reader can tell the draws from the measurement.
- **Lesson:** before explaining a gap with a mechanism, measure the quantity at its source and
  across seeds.

## 2026-10-08: regular reqs weren't starved of traffic, they were starved of hires (T1.10b)
- **Symptom:** the req fill rate was 0.40 against 0.80–0.92 (dev, seed 1602).
- **First theory (wrong):** posting-age decay, with a 21-day half-life, cut traffic before reqs
  could fill. Without any decay, the fill rate reached only 0.65, and time to fill went to 84 days.
- **Second theory (half right):** not enough traffic. Less skew and a higher apply rate tripled
  the applications per regular req, and the fill rate still stopped at 0.64–0.74.
- **What gave it away:** I listed the expired reqs. Many had 50–90 applications and never hired.
- **Root causes:**
  - **The funnel's hit rate:** about 1 hire per 60 applications, so 60 applications still leave a
    ~37% chance of no hire.
  - **Evergreen soaks up gains:** at ×25 popularity, the evergreen reqs took most of any gain in
    conversion. Their hires went from 259 to 624 in one trial.
- **Fix:** ADR-0016.
  - a funnel that needs fewer applications
  - applications early in a posting's life
  - evergreen ×7
  - a faster pipeline with a tail
- **Also learned:** one seed can't rank configs. Changing one parameter reshuffles the whole
  random path, and on the same seed the fill rate moved ±0.04 between near-identical configs. I
  compared the final candidates over five seeds.
- **Lesson:** look at what the failing units actually received before tuning the inputs. The
  expired reqs' application counts pointed at the funnel, not the traffic.

## 2026-10-08: a fill's same-day closures were dropped (T1.10b)
- **Symptom:** after tuning, `test_closed_reqs_reject_early_applications` found an application
  still in `applied` on a req filled 10 days before the window closed.
- **Root cause:**
  - **The order:** `ATS.step` pops today's closures and then decides today's offers.
  - **The delay:** a fill schedules a closure for each early applicant with a delay of
    U{0..5} days.
  - **Together:** 1 closure in 6 went into today's list after it had been read. This is the same
    class of bug as T1.7a's scheduler agenda.
- **Effect** (old config, dev, seed 1602):
  - 18 applications kept advancing after their req filled, through 13 interview stages.
  - The rest were rejected later, as `not_selected` instead of `position_filled`: wrong status
    reasons for silver and gold to count.
- **Fix:** closures run after the offers. A regression test forces the delay to 0.
- **Lesson:** after fixing a "schedule into the current tick" bug, audit every queue keyed by day.
  I should have done that in T1.7a. Done now: the ATS's other queues use delays of at least a day,
  or are read after everything that writes to them.

## 2026-10-08: HT4 failed on half the seeds whatever I tuned (T1.10b)
- **Symptom:** HT4's strict "acceptance never rises" check failed on 2 of 4 seeds for every
  candidate config, the final one included.
- **Root cause:** statistical power, not the simulation.
  - **The gap is small:** decay starts at day 30, so the ≤ 30 and 31–45 buckets differ by only
    about 2–3 points.
  - **The sample is small:** at dev those buckets hold about 250 and 340 offers, a standard error
    of about 3 points.
  - **Speed-ups made it worse:** they emptied the > 60 bucket to 1–3 offers.
- **Fix:** no tuning. ADR-0016 §4 explains the dev miss. The pipeline gets a
  realistic tail so full has enough slow offers, and T1.11 checks it there.
- **Lesson:** before tuning toward a check, work out whether the sample can pass it. A check that
  fails half the time on correct data is measuring noise.

## 2026-10-09: I blamed the reorg for a slowdown the host caused (T1.11)
- **Symptom:** full run 1 went from about 1.7 s per simulated day to 6–31 s for days 410–482.
  The slowdown began right after day 409, the day of the reorg.
- **First theory (wrong):** the reorg made some per-day work grow, such as interviewer pools by
  org, or reqs moving org.
- **The test:**
  - an identical second run, logging three clocks every day
  - cProfile on days 405–480 (after the reorg), against days 300–375 as a control
- **What it showed:**
  - **The slow days moved:** run 2 was slow on days 201–240 instead, which run 1 had done at
    normal speed.
  - **The work tracked seasonality:** the reorg window made 1.35× the control's calls per day.
    That's seasonality, February to April against November to early January, at a ratio of
    1.34.
  - **Same work, different times.**
- **Root cause:** the WSL2 VM doesn't always get the host's CPU. Its kernel has no steal
  accounting, so the lost time shows up as the process's own CPU time. One function cost 118 µs
  a call in one window and 20 µs in the other.
- **Fix:** nothing in the code (ADR-0017 §2).
- **Lesson:** on a VM, rank performance by work that doesn't depend on the machine (call counts,
  events), not by time. Run the same thing twice before believing a slowdown.

## 2026-10-09: three clocks, three runtimes (T1.11)
- **Symptom:** one full run measured 34 min wall, 1,417 s by the report, and 1,341 s of CPU. The
  next, identical, took 12 h 20 min wall and 2,535 s by the report.
- **Root cause:**
  - **Wall time** counts VM stalls and the laptop's overnight sleep: the VM's clock is resynced
    afterwards.
  - **`perf_counter`** is monotonic and excludes suspend.
  - **CPU time** includes whatever the host took.
- **Fix:** record the report's monotonic runtime beside the CPU time, name the machine, and judge
  output by byte-identical hashes instead (ADR-0017).
- **Later:** a third run on a quiet machine did the same work in 824 s by the report and 752 s of
  CPU, the ATS load included. Run 1's 1,341 "CPU seconds" were about 45% time the host took.
- **Lesson:** a timing without its clock and its machine is an anecdote.

## 2026-10-09: Docker Desktop was running, but WSL couldn't reach it (T1.11)
- **Symptom:** after Docker Desktop started, `docker` in WSL said it "could not be found in this
  WSL 2 distro". Then `/usr/bin/docker` appeared, but `Cannot connect to the Docker daemon at
  unix:///var/run/docker.sock`. Polling for five minutes didn't help.
- **What I ruled out:**
  - **Group membership:** I'm in the `docker` group.
  - **The engine:** Docker Desktop's backend log said `engine running` at 16:47 UTC.
- **Root cause:** a minute later the WSL integration agent for Ubuntu-24.04 died: `running echo
  $HOME in Ubuntu-24.04: … The pipe is being closed`. That agent is what serves the socket inside
  WSL, so the socket file existed with nothing behind it. Docker Desktop showed a dialog offering
  to restart it.
- **Fix:**
  - I clicked "Restart the WSL integration", and `_ping` answered `OK`.
  - The shell had also cached the Windows `docker` shim, so `hash -r` was needed.
- **Lesson:** "can't connect" with the engine up means the bridge, not the daemon. The reason was
  one grep away in the backend log (now in the RUNBOOK).

## 2026-11-02: a UTC session still collected New York times (T2.1)
- **Symptom:** with `spark.sql.session.timeZone=UTC`, `SELECT timestamp'2026-01-01 00:00:00'`
  collected as `datetime(2025, 12, 31, 19, 0)` on my laptop. The same query gives `00:00` on CI.
- **Root cause:** PySpark converts a TIMESTAMP into a naive `datetime` with
  `datetime.fromtimestamp`, which uses the Python process's local zone (`America/New_York` here),
  whatever the session zone is. Python UDF workers do the same in their own process. CI and EMR
  run in UTC, so the bug only shows on machines outside UTC: any Spark test comparing a collected
  timestamp would pass in CI and fail locally, or the reverse.
- **Fix:**
  - The session factory pins the process to UTC (`TZ=UTC` + `time.tzset()`), sets
    `spark.executorEnv.TZ=UTC` for workers, and starts the JVM with `-Duser.timezone=UTC`.
  - The root `conftest.py` pins the whole test run.
  - A test checks the driver, a Python UDF and the JVM.
- **Lesson:** "the session is UTC" covers Spark SQL only. Every process that turns an instant into
  wall-clock time has its own zone, and each one needs pinning.

## 2026-11-02: Spark workers started the wrong Python (T2.1)
- **Symptom:** a probe script run as `.venv/bin/python probe.py` (not `uv run`) failed on the first
  Python-side job: `[PYTHON_VERSION_MISMATCH] Python in worker has different version: 3.12 than
  that in driver: 3.11`.
- **Root cause:** PySpark starts workers with `PYSPARK_PYTHON`, defaulting to `python3` from PATH.
  `uv run` puts `.venv/bin` first on PATH, so it worked there by luck. Without it, `python3` was
  Ubuntu's 3.12. Only the environment variable counts; PySpark doesn't read a Spark conf for this.
- **Fix:** in local mode the factory sets `PYSPARK_PYTHON` to `sys.executable` unless it is already
  set. Airflow (T3.1) and IDE runs get the driver's interpreter too.
- **Lesson:** an environment that works only because of PATH order will break in whichever
  launcher is set up differently. I also ran that first probe from the repo root and it wrote a
  `lake/` directory there; I deleted it, and later probes ran in the scratch directory.

## 2026-11-02: `_metadata.file_path` and Hadoop spell paths differently (T2.1)
- **Symptom:** a probe on a root containing a space reported `.../my%20lake/...` from
  `_metadata.file_path` but `.../my lake/...` from `FileSystem.listFiles`.
- **Root cause:** Spark keeps file paths as URL-encoded URIs internally (`SparkPath`). Hadoop's
  `Path.toString()` is decoded. `=` isn't encoded, so the usual partition paths hide the difference.
- **Fix:** `read_lines` decodes the path with `url_decode`, after replacing `+` with `%2B` because
  `+` is a literal character in a URI path but means a space to `url_decode`. A key that still
  isn't under the lake root raises instead of becoming a wrong `_source_file`. A test uses a root
  named `my lake+1`, and removing the `+` handling makes that test fail.
- **Lesson:** when two components report "the same" identifier, check that they spell it the same
  way before joining on it. The manifest (T2.2) joins on exactly this key.

## 2026-11-02: one Spark run per test made the module take 261 s (T2.2a)
- **Symptom:** the first version of `test_silver_scheduling.py` passed 42 of 44 tests in 261 s,
  about 6 s each. The rest of the suite takes 3.5 min in total.
- **Root cause:** each test built its own DataFrame and collected twice. Every collect plans and
  code-generates a large expression (seven checks, ~30 extracted fields, a 604-value `isin`) and
  then runs a shuffle for the dedupe window. That is a fixed cost of seconds per job on this VM,
  however few rows there are.
- **Fix:**
  - The cases register themselves in a module-level table, each under its own file prefix.
  - A module-scoped fixture runs all of them through one `build`.
  - Each test reads back its own prefix.

  The module now runs in 26 s, and the parametrized ids still name each case.
- **Lesson:** with Spark, the unit of cost is the job, not the row. Batch the cases and keep the
  assertions per case.

## 2026-11-02: the new range check rejected my own test data (T2.2a)
- **Symptom:** the dedupe test found no rows at all. All four copies of the event had been
  quarantined.
- **Root cause:** the test's arrival times (2025-02-15) were earlier than the example event's
  `event_ts` (2025-02-25). `OUT_OF_RANGE_TIMESTAMP` correctly rejected events that "arrived" before
  they happened.
- **Fix:** the test uses arrivals after the example. The case-per-reason table also includes an
  explicit out-of-range line, so the rule is tested on purpose rather than by accident.
- **Lesson:** a plausibility rule is a rule about fixtures too. Synthetic data has to obey the
  invariants the pipeline now enforces.

## 2026-11-02: an unknown time zone would have failed the whole job (T2.2a)
- **Symptom (probe, before writing the transform):** `to_utc_timestamp(ts, 'Mars/Base')` threw
  `DateTimeException: [INVALID_TIMEZONE]`.
- **Root cause:** Spark resolves the zone per row and throws on an unknown one. ANSI mode or not,
  there is no `try_` variant. One bad `payload.timezone` would fail the whole run instead of
  quarantining one line.
- **Fix:**
  - Zones are checked against the JVM's region ids, fetched with one py4j call
    (`String.join` over the set, because iterating a Java set from Python costs a round trip per
    element).
  - An unknown zone counts as `UNRESOLVABLE_TIMEZONE`.
  - `to_utc_timestamp` only ever receives a valid zone.
  - A test sends `Mars/Base`.
- **Lesson:** "parse untrusted input with `try_*`" isn't enough when the function you need has no
  `try_` form. Validate its arguments first.

## 2026-11-03: listing 1,378 files took 11 to 78 s through py4j (T2.2b)
- **Symptom:** planning T2.2b, I timed `Lake.list_files` on tiny's scheduling bronze.
  - Hadoop `listFiles` took 11.5 s, then 78.5 s on a second run.
  - A recursive `listStatus` took 14.6 s.
  - `os.walk` over the same tree took 0.14 s.
- **Root cause:** not Hadoop, but the bridge. Each file cost about six py4j round trips
  (`hasNext`, `next`, `getPath`, `toString`, `getLen`, `getModificationTime`), a few milliseconds
  each on this VM, with wide swings from host stalls. Discovery would pay that on every run.
- **Fix:** list through Spark's `binaryFile` source, selecting only path, length and
  `modificationTime`. The listing happens in the JVM (Spark's file index, which also hides the
  same names), no content is read, and one `collect` returns everything: about 1 s warm. Paths
  come back URL-encoded, like `_metadata.file_path`, so the same decoding is shared.
- **Lesson:** with py4j, count the round trips, not the work. Ask the JVM for the whole answer
  in one call. The zone-list fix in T2.2a (`String.join`) was the same lesson in miniature.

## 2026-11-03: `.option("wholetext", "true")` was silently ignored (T2.2b)
- **Symptom:** the first incremental run after a bulk run failed in `manifest.records` with
  `JSONDecodeError: Expecting property name ... line 1 column 2`.
- **Root cause:** `DataFrameReader.text()` takes `wholetext=False` as a keyword argument and sets
  it as an option itself, overwriting the `.option("wholetext", "true")` set before the call. So
  each manifest record was read line by line, and the first row was just `{`.
- **Fix:** `spark.read.text(paths, wholetext=True)`, with a comment saying why it must be the
  argument.
- **Lesson:** PySpark's convenience readers (`text`, `csv`, `json`) apply their own keyword
  defaults over earlier `.option()` calls. Set options through the method's arguments, or use
  `format(...).load(...)`.

## 2026-11-03: Spark never lists an empty file (T2.2b)
- **Symptom:** the test for an unexpected bronze key passed nothing to the layout check. The stray
  file was invisible.
- **Root cause:** the test wrote a zero-byte file. Spark makes no input split for an empty file,
  so neither `binaryFile` nor `text` ever reports it.
- **Fix:** the test writes one line. The `list_files` docstring now says empty files aren't
  listed. That is harmless for bronze: an empty object holds no lines, and Firehose never writes
  one.
- **Lesson:** "list the files" through a data source means "list the files it would read". The
  edge cases are its edge cases.

## 2026-11-03: a test that passed only because another module started Spark first (T2.3)
- **Symptom:** while moving the contract checks into `stream.py`, a scheduling unit test failed
  when run on its own but passed in the full suite.
- **Root cause:** it built a Column with `F.lit` without asking for the `spark` fixture. In the
  full run an earlier module had already started the session, so the order of tests hid it.
- **Fix:** the test takes the `spark` fixture.
- **Lesson:** a PySpark Column needs a live session even when nothing runs. Run a moved test
  module alone (`pytest path::test`) before trusting a green suite.

## 2026-11-03: `timestamp_millis` throws instead of returning null (T2.3)
- **Symptom:** a probe with `event_ts = 2**63 - 1` failed the whole query with
  `ArithmeticException: long overflow`, even with every other input parsed through `try_*`.
- **Root cause:** there is no `try_timestamp_millis`; ANSI mode makes the multiply overflow fatal.
  Epoch *seconds* go the other way: they are read silently as January 1970.
- **Fix:** range-check first (the contracts' `minimum` of 10^12 up to 9999-12-31T23:59:59.999Z) and
  null the value outside the range before converting; outside the range is `UNPARSEABLE_TIMESTAMP`.
- **Lesson:** "ANSI on, use `try_*`" only covers functions that have a `try_` twin. For the rest,
  guard the input.

## 2026-11-04: an empty string came back from the extract as NULL (T2.4a)
- **Symptom:** the integration test for values round-tripping through the extract failed:
  a candidate's `phone = ''` landed in Parquet as null.
- **Root cause:** the extract uses COPY with `NULL '\N'`, so that NULL and `''` look different in
  the CSV. But COPY only quotes a value that could be mistaken for NULL, and with that marker `''`
  can't be, so it went out as an unquoted empty field. Spark's CSV reader reads an unquoted empty
  field as null, whatever `nullValue` says.
- **Fix:** `FORCE_QUOTE *`. Every non-null value is quoted, so `""` reads as an empty string and
  the unquoted `\N` as null. The test keeps both cases (`phone`, `status_reason`).
- **Lesson:** a text format between two systems means two sets of null rules. Test `''` and NULL
  side by side, in every column type that can hold them.

## 2026-11-04: Spark's `trim` and Python's `strip()` disagree (T2.4b)
- **Symptom:** while planning email hashing, a check of the SPEC's `lower(trim(email))` showed
  `trim('\ta@b.com\n')` comes back unchanged from Spark, while Python's `strip()` returns
  `a@b.com`.
- **Root cause:** Spark's `trim` removes only the space character. Tabs, newlines and Unicode
  spaces (a pasted non-breaking space) stay.
- **Fix:** one normalization in `pii.py`: a regular expression strips `[\s\p{Z}]` at both ends,
  then lowercase. Tests pin hex values for tabs, newlines, NBSP and U+3000, and the plain-Python
  reference used to check rows mirrors the same character class.
- **Lesson:** "trim" means different things in different engines. When a value is a join key,
  write its normalization once and pin it with fixed test values.

## 2026-11-04: `write_new_parquet` failed without sort columns (T2.4b)
- **Symptom:** a new test calling `Lake.write_new_parquet(df, key)` failed with
  `[CANNOT_BE_EMPTY] At least one cols must be specified`.
- **Root cause:** its default `sort_by=()` became `sortWithinPartitions()`, which PySpark 4
  refuses. T2.4a's extract always passes a key, so the default never ran until now.
- **Fix:** skip the sort when there are no columns (`_sorted_within`), shared with the new
  `write_table`, and a test for the default (`0c0a3e7`).
- **Lesson:** a default argument is code. If no test calls it, it hasn't run.

## 2026-11-04: the mypy hook sees files that aren't staged (T2.4a/b)
- **Symptom:** a commit holding only a test refactor was rejected by mypy over a file that wasn't
  part of it: the new extract, untracked, called a `Lake` method still unstaged.
- **Root cause:** pre-commit stashes unstaged changes to tracked files, but untracked files stay on
  disk, and the mypy hook checks the whole tree. A commit is checked against a tree that mixes
  committed code with work in progress.
- **Fix:** commit in dependency order, so new callers land after what they call; when a fix must
  land on its own, `git stash push --include-untracked`, commit it on a clean tree, and pop.
  Each commit's full suite also runs in a separate worktree checked out at that commit.
- **Lesson:** "every commit passes" is only true if each commit is checked as its own tree.

## 2026-11-04: reading ATS bronze cost seven times the scan (T2.4b)
- **Symptom:** at full, an ATS silver rebuild took 201 s, four times the extract that lands the
  same 2.39 M rows. Timing each phase: reading and summarizing took 25-78 s per large table,
  78 s for 1.37 M stage changes.
- **Root cause:** isolating each step on stage changes:
  - the Parquet scan: 2.6 s;
  - decoding each row's file path into a lake key: +2.6 s;
  - a regular expression for each row's directory, and a join on it to find its extract: +11.4 s;
  - `persist` of those wide rows (every row carries a ~150-character path) in a 1 GB driver
    heap: +7.4 s.
  Which extract a row came from is a fact about its file, and the code computed it per row.
- **Fix:** read the baseline's directories with `extract_ts` as a partition column, which Spark
  fills per file (`Lake.read_parquet_partitions`, 1.3 s); mark new rows with an `isin` on the
  id; break ties on the id itself, whose text order is its time order; build `_source_file` and
  `_arrival_ts` only on the rows that win; read bronze twice instead of caching it; and count the
  rows written inside the write job (an observed metric) instead of reading 548 partition footers
  back, which took 25-34 s. Reading stage changes went from 78 s to 4.5 s. End to end, old
  and new back to back on copies of the same lake: 248.5 s against 208.1 s, then 185.3 s
  against 167.1 s.
- **What's left is the VM:** a synthetic write of 1.37 M rows to one Parquet file takes 30 s here,
  and spread over 548 date partitions 51 s, with the VM swapping. The partitioned write of stage
  changes is now most of a rebuild.
- **Lesson:** time each step in isolation before changing anything. Per-row work on a per-file
  fact was the smell, and the first measurement of a fix on a swapping VM can mislead: compare old
  and new back to back, alternating.

## 2026-11-28: a CLI test failed on a Mac and passed on the VM
- **Symptom:** `test_refuses_to_mix_runs_without_overwrite` failed on macOS and passed with
  `COLUMNS=250`. The expected text was in the output, split across two lines.
- **Root cause:** Typer prints errors in a rich panel as wide as the terminal (`COLUMNS`, else
  80). The message holds the lake path, and macOS tmp paths (`/private/var/folders/...`) are long
  enough to wrap it. The wrap puts the panel's `│` borders in the middle of the message, so the
  helper that collapsed whitespace could not join it back up. The test passed on the VM only
  because its tmp path was shorter.
- **Fix:** `tests/cli.py` gives every CLI test a `CliRunner` with `COLUMNS=1000`, so a message
  never wraps whatever the shell's width, and `plain()` then drops colour codes and collapses
  whitespace. The ATS sink test that checks the same error uses it too.
- **Lesson:** CLI tests that assert on rendered output depend on the terminal unless the runner
  pins it. Collapsing whitespace hides wrapping only when the renderer adds nothing but
  whitespace.

## 2026-11-28: Spark's CSV parsing hides bad rows (T2.5)
- **Symptom:** while planning HRIS silver, a probe of `from_csv` on hand-made rows returned
  `{a, b, NULL}` for a two-field row against a three-field schema and `{a, b, c}` for a
  four-field row. A doubled quote inside a quoted field came back with both quotes.
- **Root cause:** PERMISSIVE parsing (the default) pads missing fields with nulls and drops extra
  ones. Spark's CSV `escape` defaults to backslash, while Python's `csv` (the HRIS export)
  doubles quotes.
- **Fix:** silver checks structure itself and quarantines a mismatch as MALFORMED_ROW. (Later the
  same day `from_csv` went entirely, for memory: see the next entry but one. Fields now come from
  a regular expression, and a line is well formed when its fields rejoined are the line.) Tests
  cover a short row, a long row, an unclosed quote, and `O"Brien` round-tripping.
- **Lesson:** a lenient parser turns structural errors into plausible nulls. Check structure
  before trusting the parse.

## 2026-11-28: adding reason codes broke two "every code has a case" tests (T2.5)
- **Symptom:** after adding the three HRIS codes to `ReasonCode`, the scheduling and job board
  suites failed `test_every_reason_code_has_a_case`.
- **Root cause:** those tests compared their cases to the whole enum, which stood in for "the
  codes a stream source checks" only while the two were the same set. `first_reason` had the same
  hidden assumption: it required a check for every code in one global `PRECEDENCE`.
- **Fix:** `first_reason` takes a precedence and refuses checks outside it; the stream tests
  compare against `PRECEDENCE` (the stream sources' seven), and HRIS has `HRIS_PRECEDENCE`. The
  sync test between `ReasonCode` and the generator's `REASONS` stays as strict as before.
- **Lesson:** when a test compares to "everything", ask which set it means.

## 2026-11-28: HRIS silver ran out of memory at dev, twice (T2.5)
- **Symptom:** every hand-made and tiny test passed, then `run silver --source hris --mode bulk`
  at dev (364 files, 1.13 M rows) died with `java.lang.OutOfMemoryError: Java heap space` on
  Spark's default 1 GB driver heap.
- **First cause:** the runner cached the raw lines (`persist(MEMORY_AND_DISK)`), as stream
  silver does. A probe on the dev lake: the header aggregate took 1.5 s uncached and failed
  cached. Removing that cache only moved the failure later, to caching the built rows.
- **Fix 1:** cache nothing. The lines are read twice (headers, then rows), and the writes count
  their rows and rejects as observed metrics. That exposed a Spark 4.1.1 edge: for some plans
  with no input rows (an empty quarantine), the metrics row comes back empty, with no schema,
  and `Observation.get` fails an assertion. That case is read as zeros.
- **Second cause, from the stack trace:** with no cache, the write still failed, now with
  `ReadAheadInputStream.<init>` under `UnsafeSorterSpillReader`. Bisecting showed the dedup
  window (partitioned by file and employee) plus the email hash failing, though each alone
  passed. The window reused `read_lines`' partitioning by file, so no exchange separated them,
  and its sort ran in the same task as the line-numbering sort. Starved of memory, it spilled
  into many small files. Merging them back allocates a read-ahead buffer per file, and that
  exhausted the heap. Disabling codegen, dropping the raw line and disabling AQE coalescing
  each changed nothing.
- **Fix 2:** `repartition(_source_file, employee_id)` before the dedup window ends the stage.
  Even at 8 partitions it passes; dev builds in 34 s.
- **Then full (14.3 M rows) failed three more times**, each stack pointing somewhere new:
  - **Univocity's `DefaultCharInputReader.<init>`, under a `HashJoin` condition:** the row
    checks had been pushed into the broadcast join's condition and ran interpreted. The
    optimizer prunes `from_csv` to one field per use, so a row was parsed once per column, and
    every parse allocated a 1 M-character buffer. Fix: fields from one `regexp_extract_all`,
    the date from the file key, no join.
  - **`UnsafeSorterSpillReader` under the line-numbering window, then under the write:** 8
    partitions of 1.8 M rows each, spilled into many files. Fixes: `read_lines` numbers lines
    from row ids and a per-split aggregate (no shuffle), and the dedup exchange and the write
    use one task per date.
  - **It ran, in 483 s.** The plan held `regexp_extract_all` 41 times: the filter keeping
    passing rows had been pushed below the projections, substituting the split into every
    reference. With the window over all rows and every filter above it, the plan holds 4, and
    full takes 163 s.
  - Moving the filters exposed an ANSI error the old evaluation order had hidden: `_f[15]` on a
    short row raises. Fields are read with `get`.
- **Lesson:** tiny proves logic, not memory, and dev doesn't prove full. Run the largest preset
  before calling a Spark job done, and read the OOM's stack before changing settings: of the
  first guesses (codegen, dropping the raw line, AQE coalescing), none mattered. Count an
  expensive expression in the physical plan (`executedPlan().toString()`) instead of trusting
  the code to say how often it runs. Stream silver still caches its lines; T2.15's `make
  pipeline PRESET=dev` will show whether it needs the same treatment.

## 2026-11-30: stream silver ran out of memory above tiny (T2.3 fix)
- **Symptom:** the first runs of stream silver above tiny, in bulk on Spark's default 1 GB heap.
  At dev the job board died after 92 s with `OutOfMemoryError: Java heap space`; at full, on
  main, the job board died after 30 s and scheduling after 67 s. Only scheduling at dev
  finished, and its heap came close to full between collections. Stream silver had only ever
  been run at tiny (ADR-0019, ADR-0020); T2.5's note above flagged the risk.
- **Where:** the job board's dev stack ended in `UnsafeSorterSpillReader.<init>` under
  `WindowGroupLimitExec`: the dedup window's sort opening its spill files, in the first action,
  which builds the caches. In the GC log, young collections at 984 to 997 MB freed almost
  nothing; the thread gave up after its GCLocker retries, and a full collection 50 ms later got
  the heap down to 682 MB. On the code before #28 the same run failed sooner (18 s), while
  building the cache, so #28's line numbering had only moved the failure.
- **Root cause:** the HRIS pattern again. The runner cached the raw lines, the rows and the
  rejects, and the cached blocks took the heap the dedup sorts needed. The window's shuffle had
  the session's 8 partitions, so 8 sorts held a whole batch, spilled into many files, and the
  merge's read buffers (1 MB a file, uncounted by Spark's memory manager) did the rest.
- **Fix:** no cache; bulk writes each table in one job straight from bronze; counts from
  observed metrics; `repartition(n, event_id)` before the window with n = one task per 2 MiB of
  the batch's bronze (54 for the job board at dev, 676 at full); the bulk write over n tasks.
- **The fix broke the planner:** with nothing cached, the incremental merge's union planned
  through the whole classification, and a four-line unit test ran the heap out of memory, even
  at 4 GB. The stack was all `transformUp`: an optimizer rule rewriting ever-larger expressions.
  With `spark.sql.constraintPropagation.enabled=false` the same run took 10 s, and
  `RuleExecutor.dumpTimeSpent()` put the optimizer at 1.5 s.
  Constraint propagation infers filters from every alias and predicate, and across a union of
  the classification's dozens of aliased checks it grew without bound. The merge now sets it for
  its own jobs; bulk, with no union, plans in 0.7 s with it on.
- **Results:** both sources finish at dev and full on the 1 GB heap, written and quarantined
  equal to the ground truth: scheduling in 30 s and 151 s, the job board in 221 s and 5,389 s.
  No full collection ran except one in the job board's full run, which left 173 MB in use. An
  incremental replay of dev's last 48 h, as after a crash, wrote nothing and left both tables'
  fingerprints unchanged.
- **Also found, not fixed:** the job board's 90 minutes at full.
  - The event log puts it in the classification stages, at 480 to 700 µs of CPU a line.
  - The optimized filter that keeps or rejects lines carries the reason code's whole
    expression, with 133 copies of the JSON parse.
  - My first guess was filter pushdown, as with HRIS's split. Excluding pushdown, constraint
    propagation, or both changed neither the copies nor the time (184 to 226 s at dev), so
    neither is the cause. Spark's plan change log truncates plans this size, so it can't name
    the rule either. A follow-up.
  - **Correction, same day:** pushdown was the cause. "Excluding pushdown" excluded only
    `PushDownPredicates`; Spark also runs `PushPredicateThroughNonJoin` on its own, which did
    the same substitution. See the next entry but one.
- **Lesson:** a cache is also a plan boundary. Removing one makes every action plan the whole
  lineage, and the optimizer has its own memory limits: test the uncached plan on the smallest
  input too, not only the largest.

## 2026-11-30: the ground truth counted some stream lines twice (T1.10 fix)
- **Symptom:** in #30's runs, silver's lines equalled written + duplicates + quarantined exactly,
  but the ground truth's numbers (`expected_silver_events` + `duplicates` + `expected_quarantine`)
  came to more lines than bronze holds: 1 more for scheduling at dev, 60 for the job board at
  dev, 30 and 687 at full.
- **The line, at dev:** event `1aeebea8-3aa3-450d-b50d-83c815c5f703` arrived twice. Silver keeps
  line 2 of `bronze/scheduling/yyyy=2025/mm=09/dd=20/hh=10/part-00000-80dbdbb9-….jsonl.gz`. Four
  hours later, line 4 of `…/hh=14/part-00000-4463fcd1-….jsonl.gz` is the same event truncated by
  chaos, and silver quarantines it as `MALFORMED_JSON`. The truth counted that copy in
  `duplicates` and again in `malformed`.
- **Root cause:** `duplicates` counts delivered copies (ADR-0015 §8), and chaos malforms each
  copy on its own (ADR-0012). The truth had no count of what silver drops as a duplicate, so the
  natural identity used `duplicates`, and every duplicated copy that silver quarantines was in it
  twice. Of the job board's 60 at dev, 54 are a malformed copy of an event silver keeps; the
  other 6 can't be joined on `event_id`, because the malformation removed or cut it.
- **Fix:** chaos counts `silver_duplicates`, an event's usable copies beyond the first (none for a
  start without its timezone), and the truth gains `expected_duplicates` (version 2). At seed
  1602 it equals silver's duplicates in all four runs (833, 26,649, 11,513, 332,045). Bronze is
  byte-identical: only the counting changed.
- **Why no test caught it:** the tiny reconciliations compared events and quarantine, not
  duplicates, and tiny's scheduling has no such line. A chaos test now duplicates every event and
  breaks a third of the copies; it fails against the old count, and so do the truth's new
  identity check and the job board's tiny reconciliation.
- **Lesson:** reconcile totals with an identity in which every line appears exactly once.
  Checking each field against its own definition passed since T1.10, because each field was
  right; only their sum was wrong.

## 2026-11-30: the job board's 90 minutes were one parse, copied 133 times (T2.3 perf)
- **Symptom:** after the heap fix, the job board's bulk took 221 s at dev and 5,389 s at full.
  The event log put it in the classification stages, at 480 to 700 µs of CPU a line, and the
  optimized filters that keep and reject lines each held `parseJson(value)` 133 times.
- **How I found the rule:** I excluded optimizer rules one set at a time and counted the parse in
  the optimized plans. `CollapseProject`, `PushDownPredicates`, `PushPredicateThroughNonJoin`,
  `InferFiltersFromConstraints` and `ColumnPruning` each alone left all 134 copies; the two
  pushdown rules together left 1. With `spark.sql.debug.maxToStringFields` raised, the plan
  change log names `PushDownPredicates` first, then, with it excluded,
  `PushPredicateThroughNonJoin`.
- **Root cause:** pushing a filter through a projection replaces each alias the filter reads
  with its definition. `reason_code` reads dozens of extracted fields, so the parse was copied
  into the filter once per reference, and the generated filter code ran every copy.
  `PushDownPredicates` contains `PushPredicateThroughNonJoin`, which Spark also runs on its own,
  so excluding either alone changes nothing. That is why my experiment in the heap fix, which
  excluded only `PushDownPredicates`, wrongly cleared pushdown.
- **Fix:** each source's `build` observes the classified lines (the run's line count) between the
  classification and those filters. Spark never pushes a filter below observed metrics, since
  that would change them, so the filters test the computed `reason_code` and the parse runs once
  a line. A test counts it in both sources' optimized plans; with the old plan it finds 214
  (scheduling) and 134 (job board).
- **Results:** the job board's full bulk went from 5,389 s to 221 s and its dev bulk from 221 s
  to 42 s; scheduling from 151 s to 42 s at full. All four runs equal the ground truth, with no
  full collection on the 1 GB heap, and dev's tables have the same fingerprints as before.
- **Also, from the heap fix's review:** `_confs` now applies settings inside its `try` and puts
  back only the ones it applied, so a setting Spark refuses can't leave the others changed.
- **Lesson:** when excluding a rule changes nothing, exclude it together with its siblings
  before ruling it out: Spark composes rules and runs some of them twice. And count an
  expensive expression in the optimized plan, not in the code.

## 2026-11-30: versioning silver tables (ADR-0024)
- **The folder name nearly read every version at once.** The plan named version folders
  `_v=<run_id>`. `Lake.list_files`'s own docstring records Spark's hidden-file rule: a name
  starting with `_` is hidden *unless it contains `=`*, because `_col=value` can be a partition.
  So Spark would have read `silver/<table>/` as a table partitioned by `_v`, with every version's
  rows in it, while pyarrow, which skips every `_` name, would have read it as empty. Renamed to
  `_v_<run_id>`, which both skip; `test_versions.py` pins down both engines, with `_v=` as the
  contrast.
- **A crash test tested a crash that can't happen.** ATS's history simulated "a crash after the
  writes" by deleting a rebuild's record and retrying. A rebuild now writes its record before
  publishing, so a published version always holds it, and the retry found its own run's version
  live without its record. `versions.target` refused to rewrite the live version, which is what
  surfaced it. The test now fails the publish itself, the crash that can happen.
- **A leftover in a scratch lake:** pruning left one `.parse-scheduling.json.crc`. Hadoop hides
  checksum files from listings and deletes them with their file. My own earlier `rm *.json` in
  that lake had removed the file and left its checksum. Harmless, and only from out-of-band
  deletes.
- **Lesson:** moving a commit point moves where crashes can happen. Crash tests have to fail at
  the new points (before the publish, between the record and the publish), not delete state to
  imitate the old ones.

## 2026-12-01: gold dimensions (T2.6)
- **The key guard caught a collision for the wrong reason.**
  - **Symptom:** the first guard required exactly one row keyed -1. A test that made a real
    requisition hash to -1 failed with "1 row(s) share a requisition_sk", not with the -1
    message.
  - **Cause:** the unknown member is always in the table, so a real -1 is first of all a
    duplicate of it. The result was right but the message was wrong, and it hid a gap: a build
    that left out its unknown row would have passed a real row keyed -1 as the unknown member.
  - **Fix:** the guard also checks that the -1 row is the one row without a natural key, and
    names a real row keyed -1 directly.
  - **Found on the way:** xxhash64 of a null is the seed, 42, not null. A null natural key would
    get a real-looking key; the same check catches it, as a second row without a natural key.
- **Open requisitions looked 335 days old.**
  - **Symptom:** in the sized check at dev, open requisitions' `days_open` ran from 335 to 851
    days, against 14 to 180 (median 57) for closed ones.
  - **Cause:** `days_open` counted to the time the latest extract ran, which is the ats-db's
    clock: today, 335 days after dev's `sim_end`. That clock also moves when the same data is
    extracted again, so the same data gave a different table.
  - **Fix:** count to the extract's watermark instead, the data's newest change. Watermarks come
    from the data, so a re-extract leaves them alone.
    - A test extracts the same rows a week later and compares the dimensions. With the old
      as-of time, the open requisition's row differs.
    - At dev, three extracts gave the same `dim_requisition` (fingerprint `8ae9eb54f0327bfe`):
      full, full again, and incremental with its 1 h overlap.
    - Open requisitions now read 0.49 to 516.5 days (median 55.07).
- **Every read of a version logs "All paths were ignored".** Spark's `DataSource` warns when
  every path it is given has a hidden name (`_v_…` starts with `_`), then reads them anyway. It
  has been in the logs since ADR-0024; gold's CLI output is where it showed. The session drops
  it now (next entry).
- **A finished run claimed it had published.**
  - **Symptom:** rerunning a finished gold run printed "(published)" for each table.
  - **Cause:** the tables were read back from the record.
  - **Fix:** silver marks only what the call itself published, and gold now does too. It also
    lists the tables in `TABLES` order, not the record's sorted keys.
- **Lessons:**
  - Test a guard with the failure it exists for, and check the message, not only that it raised.
    The first version raised for the collision, but only as a side effect of how the table was
    built.
  - Take a derived value's as-of time from the data, not from when the data was read. Then a
    re-extract changes nothing, and a test can say so.

## 2026-12-01: dropping one Spark warning without the rest of its logger (T2.6 follow-up)
- **Symptom:** every read of a table version logged `WARN DataSource: All paths were ignored`,
  then read the folder anyway.
- **Root cause:** Spark warns when every path it is given has a hidden name, and `_v_<run_id>`
  starts with `_` on purpose (ADR-0024).
- **What else that logger says:**
  - Setting the whole `DataSource` logger to ERROR would have been one line.
  - The class has other messages too, such as "Multiple sources found for …" and "Falling back
    to inferred dataType", which can matter.
  - Finding those took a detour. macOS `strings` refuses `.class` files: their `CAFEBABE` magic
    is also the Mach-O "fat binary" magic, so it reports a truncated fat file. A few lines of
    Python pulled the text out instead.
- **Fix:** the session adds a log4j2 `StringMatchFilter` on that logger that drops only this
  message, once however often a session is built.
  - A test reads a `_v_` folder and checks what the logger wrote: nothing about ignored paths,
    while another warning sent through the same logger still arrives.
  - Without the filter, the test sees the warning.
- **One worry that didn't happen:** Spark's console filter for PySpark sessions hides INFO. I
  thought it might let a logger's INFO through once that logger has its own configuration, which
  the filter needs. A real `run gold` printed no `DataSource` INFO lines.
- **Lesson:** to silence noise, filter the message, not the logger. A logger's other messages are
  why it exists.

## 2026-12-01: a stacked PR merged into its base branch, not main (T2.6 follow-up)
- **Symptom:** #34 and #35 both showed as merged, 18 seconds apart, but main had only #34. Main's
  CI passed. The only sign was that main still had 153 lines with an em dash.
- **Root cause:** #35 was stacked: its base was #34's branch, so its diff showed only its own two
  commits. GitHub moves a stacked PR to main when its base branch is deleted after that branch's
  PR merges. #34 merged without deleting its branch, so #35 kept that branch as its base, and
  merging it put its commits there. #35's description said GitHub would move it, without saying
  it should not be merged until it had.
- **Fix:** #36, the same branch opened against main: the same two commits, plus a third for
  this entry and PROGRESS's link.
- **Lesson:** a PR is done when its commits are on main, not when it says merged. Before merging a
  stacked PR, check that its base is main. Either run `gh pr edit <n> --base main` once the PR
  under it merges, or turn on GitHub's "Automatically delete head branches" setting: it deletes
  the lower branch when its PR merges, which moves the PR above it to main.

## 2026-12-03: the silver gate ran out of memory at full (T2.17)
- **Symptom:** the end-of-phase smoke at full stopped at `dq-silver` after 27 s with
  `OutOfMemoryError: Java heap space`. Every job before it had passed on the 1 GB heap. The gate
  had only ever run at tiny and dev, where it took 17 to 26 s.
- **Where:** the stack ended in `ReadAheadInputStream.<init>`, under
  `UnsafeSorterSpillReader`, `UnsafeKVExternalSorter.sortedIterator` and
  `HashAggregateExec.finishAggregate`, in a shuffle map task. The Python side was
  `checks.measure`'s `unique` branch: `df.groupBy(*keys).count()`. Run alone on the kept lake,
  S-JB-01 (`event_id` unique over 22.2 M job board events) passed, but at 1,008 MiB after a
  collection and with a full GC: inside the gate, the checks before it tipped it over.
- **Root cause:** a group-by aggregates partially in the scan's tasks before it shuffles. The
  table's 548 files (2.4 MB each) pack into 28 scan tasks of up to 128 MiB, and with an almost
  unique key each task's hash map held about 790,000 event ids. Ten such tasks share the
  heap, so each spilled many times, and merging the spills opens a read buffer per file that
  Spark's memory manager doesn't count. The same mechanism as stream silver's dedup sort on
  2026-11-30, in code that was never measured at full.
- **Fix:** a `unique` check shuffles by its keys first, over one task per file of the table and
  at least the session's shuffle partitions (`checks.spread`). The writers already sized a file
  for one task, so each group-by task now holds about one file's keys, and the partial
  aggregate runs after the shuffle. A test pins that plan: one exchange, by the keys, with no
  aggregate below it. The gate then passed 29 of 29 on the same lake in 39 s, with no full GC.
- **Lesson:** a check is a Spark job too. Anything that reads a whole table belongs in the
  smoke at every size, gates included; the gate's runtime at dev said nothing about its memory.

## 2026-12-03: dim_employee passed at full once, then ran out of memory (T2.17)
- **Symptom:** with the silver gate fixed, the rest of the chain ran on the kept full lake.
  `dim_employee` passed in 20 s but held 974 MiB after old collections on the 1 GB heap. Built
  again on the same lake for a baseline, it died after 16 s with `OutOfMemoryError`.
- **Where:** the same spill reader (`UnsafeSorterSpillReader.<init>`), under
  `UnsafeExternalRowSorter.sort` feeding `WindowExec`: the `lag(record_hash)` window that finds
  each employee's changes.
- **Root cause:** that window sorted all 14.3 M HRIS rows in the session's 8 shuffle partitions,
  about 1.8 M rows a task: the layout ADR-0023 removed from HRIS silver in T2.5. ADR-0026 had
  noted the window as a memory path and left it to this run.
- **Fix:** the rows shuffle by employee into one task per snapshot file first; the window and the
  grouping after it reuse that shuffle. Same lake: 641 MiB after old collections, the same
  52,379 rows (an `exceptAll` both ways found nothing), 21.5 s.
- **Lesson:** one pass at 974 MiB was luck, not a margin. A level near the heap's size is a
  failure that hasn't happened yet; rebuild once more before believing it.

## 2026-12-03: at full, gold's movements miss six of the truth's transfers and promotions (T2.17)
- **Symptom:** `check-ground-truth` at full failed `workforce`: M09 short by 2 promotions in
  2025-01 and by 1 transfer or promotion in 2025-03, 2025-05, 2026-01 and 2026-03. At dev it
  is exact.
- **How I found each one:** the truth has only monthly counts, so I replayed the full
  simulation in process (seed 1602, the same events) and matched every transfer and promotion
  with gold's movements by employee and day.
- **What they are:**
  - **The first day:** two promotions on 2025-01-01, the window's first day. The first snapshot
    already shows the new level, so no transition exists to classify.
  - **One transition, two changes:** a promotion and a return from leave on the same day
    (`leave_end` wins, SPEC's order); a promotion and an internal transfer on the same day
    (`internal_transfer` wins, and the truth counts both).
  - **A late export that merged two changes:** a promotion on 2026-01-28, held back by HRIS,
    went out with the employee's termination on 2026-02-03 as one new state, classified
    `termination`.
  - **A generator defect:** one internal candidate accepted two offers (2025-02-20 and
    2025-02-21), both starting 2025-03-10. The truth counts two transfers; the employee moved
    once. It happens once at full and never at dev.
  - Two more changes are dated a few days late in gold, merged with the next change by a late
    export, but in the same month, so M09 doesn't see them.
- **Not fixed here:** each case is structural (what snapshots can show, SPEC's first-match
  order) or the generator's, so reconciling them changes the ground truth or the generator.
  We chose both for T2.18: ground truth v5 lists each transfer or promotion a snapshot may
  not show, with its reason, and the check allows gold to be short by those and no more; and
  accepting an offer withdraws the candidate's other applications. The double acceptance stays
  off that list: the generator should never make one.
- **Lesson:** an exact check at dev is a claim about dev. Rare structural cases (two changes on
  one day, a late export meeting the next change) need the full size to show up at all.

## 2026-12-04: a failed daily run ended in success (T3.2d)
- **Symptom:** testing `publish_run_summary` through the scheduler, a day whose HRIS export was
  empty failed at `ingest_hris` after its retries. Every task after it was `upstream_failed`.
  The teardown published `status=failed failed_step=ingest-hris` and sent its alert. Yet
  `make airflow-daily` printed `hirestream_daily: success in 211 s`.
- **Root cause:** the teardown had `on_failure_fail_dagrun=True`, so that a summary that
  couldn't publish would fail the run. Airflow 3.4 judges a run by its "effective leaves":
  - a teardown counts only when that flag is set;
  - a task whose downstream holds a teardown that counts is no longer a leaf.

  The summary is downstream of every task, so the flag made it the run's only leaf, and its
  success was the run's. The in-image tests had checked the flag was set; nothing had run a
  failing day.
- **Fix:** no `on_failure_fail_dagrun`. `metrics`, the chain's last step, is again the leaf
  that decides the run, and an in-image test pins it as the only one. CI's `airflow` job now
  runs a failing day and requires both a failed run and a summary row that says so. A summary
  that can't publish now shows as a failed task, not a failed run. CI checks the summary's row
  after each run, so a broken summary still fails CI. ADR-0048 records it.
- **Lesson:** a run's state is part of the DAG's contract. Test the failure path through the
  real scheduler, not only the wiring: the flag read as "fail the run if the summary fails",
  and did something else.

## 2026-12-06: the dev drills ran out of heap when they shared a JVM (T3.10b)
- **Symptom:** `make drills PRESET=dev`, run whole for the first time while timing T3.10's
  workflow, failed after 20 minutes. `late_burst` passed; then `hris_partial_file`'s bulk build
  for the day before the partial file stopped at `run gold --mode full` with
  `java.lang.OutOfMemoryError: Java heap space`. Run alone, `hris_partial_file` passed at dev
  (762 s), as it had in T3.6.
- **Root cause:** the drills run every step in the pytest process, so a drill's runs share one
  Spark session: one JVM with the default 1 GB heap. `make drills` ran both drills in one pytest
  process, so the second drill's bulk gold, which builds every gold table at dev in one job,
  started in a JVM that had run the first drill's two lakes (stage 9,561, task 208,596 by then).
  The likely holder is Spark's status store, which keeps up to 1,000 stages and 100,000 tasks in
  the driver's heap for the UI; I took no heap dump. Nothing had run both drills at dev in one
  go: T3.5 and T3.6 each ran their own, and CI runs tiny. T3.9 added ten silver gates to
  `late_burst` at dev, which may be what tipped it; I didn't run the commit before it to see.
- **Fix:** `make drills` collects the drills and runs each in a pytest process of its own, then
  fails if any failed; inside a drill the steps still share one session, as in `make equality`.
  No heap raised. Both passed at dev in 1,748 s (874 s and 872 s), and at tiny in 562 s.
- **Lesson:** a test that shares a JVM across cases inherits the cases before it. Isolate by the
  unit that has to fit, here a drill, and run a target whole at the largest preset it claims
  before quoting its time.

## 2026-12-17: four failures in the first EMR session (T4.3b)
- **Symptom:** four, in order:
  - `make cloud-salt` ended in a botocore traceback: `MissingDependencyException ... pip install
    "botocore[crt]"`.
  - The first job went from PENDING to FAILED with no worker started: "Maximum value of
    spark.executor.instances, spark.dynamicAllocation.minExecutor and
    spark.dynamicAllocation.initialExecutors: 3 must be between ... maxExecutors 2."
  - The first job that ran printed `billed 0.000 vCPU-hours, 0.000 GB-hours`.
  - The reset between the tiny and dev chains failed: HirestreamCompute went to DELETE_FAILED,
    "Application ... must be in of the following statuses [STOPPED, CREATED]. Current status:
    STARTED". After a destroy that worked, `aws-status` reported nine resources left behind.
- **Root cause:**
  - botocore reads an `aws login` profile only with awscrt. T4.3 had checked that botocore had
    the login provider, without importing it; the client is created when first used, outside the
    code that turns AWS errors into one line.
  - EMR Serverless starts three executors unless told otherwise. Our sizing allows two, and
    nothing in the job set a starting count, so EMR refused it.
  - EMR fills a run's billed usage in some seconds after the run ends. Submit printed the poll
    that first saw SUCCESS; `get-job-run` a few minutes later read 0.283 vCPU-hours.
  - CloudFormation can't delete a started application, and the application auto-stops only
    after 15 idle minutes. The tagging index then keeps a TERMINATED application and its job runs
    listed for a while.
- **Fix:** `boto3[crt]` as a main dependency, and a session that resolves its
  credentials as it is made. Jobs start with one executor. A client token per submit, since the
  old one, the entry script's hash, would have handed back the refused run on a resubmit. Submit
  reads an ended run again until EMR reports its usage. `make cloud-destroy` stops the application
  and waits before CDK deletes it; `aws-status` skips a TERMINATED application. Each has a test,
  and the stop ran against the account for the reset and the final teardown. Then both chains
  ran; the tiny one's counts matched a local run of the same lake line for line. The session cost
  about $0.45 of its $1.00 estimate.
- **Lesson:** a fake proves what you modelled. The fake EMR had no default executor count, no
  billing lag and no application state, and the sign-in check read an attribute instead of
  signing in. Each of these took one real call to find, so a first session should be a cheap
  one, on a tiny lake, with the teardown inside it.

## 2026-12-18: the laptop slept through a cloud session (T4.3d)
- **Symptom:** the dev chain on Flex took 3 hours instead of about 35 minutes. Silver HRIS took 60
  minutes from submit to its last line, and the silver gate, gold and the gold gate about 30 each.
  Yet each job's billed usage matched T4.3b's. A read-only timing query of seven `get-job-run`
  calls took 17 minutes. By the teardown, hours later, the `aws login` session had expired and
  every AWS call failed.
- **Root cause:** the lid closed at 08:09 UTC with the laptop on battery at 27%, and macOS went
  into clamshell sleep (`pmset -g log`). `caffeinate -is` prevents idle sleep, and system sleep
  only on AC power. It can't keep a closed laptop on battery awake. After that the submit
  process ran only during the few seconds of each maintenance wake. EMR's own timestamps show
  every job ran normally, 2 to 8 minutes from submit to end, but `cloud submit` noticed each one
  ending only at the next wake, so the next job went in late. The application then stopped after
  its 15 idle minutes, and the last three jobs started cold.
- **Fix:** nothing in the code. Nothing billed while the laptop slept: a stopped application costs
  nothing, and the jobs had ended. The RUNBOOK now asks for power and an open lid for a whole
  session, and says to sign in again if the session expires. Once the laptop was plugged in and
  signed in again, the rest of the session ran (one rebuild, the teardown) and `aws-status` was
  clean.
- **Lesson:** a session's limits include the laptop's. Read EMR's timestamps rather than the
  waiting client's to measure a job: they showed at once that the jobs were fine and the waiting
  was not.

## 2026-12-19: the first Redshift publish failed, and botocore hid why (T4.4b)
- **Symptom:** the first `cloud load --tables dim_source_channel` applied the DDL, staged the
  table by COPY and matched staging against the Parquet, then ended in a raw traceback during the
  publish batch: `AttributeError: 'str' object has no attribute 'get'`, inside botocore's
  `invalidate_on_auth_error`. `aws redshift-data describe-statement` on the batch failed the same
  way, and no `ops.load_audit` row was written.
- **Root cause:** two, one hiding the other.
  - botocore 1.45.0 added a hook on every client that reads a successful answer's top-level
    `Error` member as a structure. DescribeStatement returns a failed statement's error there as a
    string, so describing any failed statement raised. The CLI's `--debug` output showed the real
    answer: HTTP 200 with the error in the body. The Stubber the tests use answers before
    botocore's response hooks run, so no test reached the hook.
  - The error was "invalid input syntax for type boolean: \"null\"" in `ops.require_checks`.
    Inside PL/pgSQL, `found` names the FOUND variable even where a column of that name is meant;
    Redshift put the boolean variable in place of `ops.load_checks.found`, and
    `coalesce(found, 'null')` failed before anything was compared.
- **Fix:** boto3 1.45.5 (botocore 1.45.5's changelog: "Fix an AttributeError, introduced in
  1.45.0, when a successful service response contains a non-structured Error member"), with a
  test that answers over botocore's HTTP path and fails on 1.45.3. A view,
  `ops.load_check_failures`, compares the columns outside PL/pgSQL; the procedure reads it and
  never names the column, which a DDL test holds. The batch had rolled back, so gold was untouched.
  The workgroup sat idle, at no compute cost, while the fix went through CI.
- **Lesson:** a column named after a PL/pgSQL special variable is fine in SQL (the batch's
  INSERT before the CALL named `found` and ran) and breaks only inside a procedure. And when a
  client library fails on an answer, its debug log shows the answer itself: look there first.

## 2026-12-25: the session's running cost left out most of Redshift's charges (T4.6d)
- **Symptom:** the tally kept during the cloud demo said $1.08 at the end, with Redshift at 2,453
  RPU-seconds, $0.26. The last screenshot, a query of `sys_serverless_usage`, showed 34 charged
  minutes at 240 RPU-seconds each: about 8,160, $0.85. The session had cost about $1.67.
- **Root cause:** the tally summed CloudWatch's `ComputeSeconds`, which is the compute used. What
  Redshift charges is `charged_seconds`, which includes the 60-second minimum. Our load is many
  short statements with waits between them, so most of what it pays for is the minimum. The
  RUNBOOK already named the right view. The tally read CloudWatch instead, which is free and
  doesn't wake the workgroup.
- **Effect:** none on the session, which stayed under its $2.20 estimate. But the check before the
  last day compared $0.86 with its $2.50 limit when the true figure was some $0.40 higher. Near the
  limit, it would have let a day start that should have been stopped.
- **Fix:** the RUNBOOK says to price a session from `charged_seconds`, before the teardown takes the
  view away, and not from `ComputeSeconds`.
- **Lesson:** a number that guards a spending limit has to be the billed one, or err high. A usage
  metric that leaves out minimum charges errs low, and most of all on short, bursty work like this.

## 2026-12-28: the budgets can't see Redshift during its free trial (T4.6d)
- **Symptom:** AWS settled the cloud demo's day at $0.888, against $1.67 by the session's own figures.
  EMR and Kinesis alone had measured at least $0.42, which left too little for Redshift's $0.85.
- **Root cause:** an account's first Redshift Serverless workgroup starts a free trial of $300 or 90
  days, and AWS shows no trial usage in billing. The budgets leave credits out so that they count
  real spend, but this usage never reaches billing as a cost with a credit against it. The figures
  outside Redshift, $0.82, match the bill.
- **It was visible earlier:** on 2026-12-19 the total budget read $1.111 while T4.4b was still
  running, and it ended at $1.13. COST.md explained the missing $0.25 as booked to the day before.
- **Effect:** none on what was spent. But both budgets were blind to the largest cost of a session,
  and will be until about 2027-03-18. The usage limit on the workgroup, which counts RPU-hours and
  not dollars, was the only guardrail on Redshift; neither session reached it.
- **Fix:** COST.md gives each Redshift session two numbers, billed and at list price, and says what
  the budgets leave out.
- **Lesson:** a budget only sees what billing shows. When a bill comes in under the measurement,
  find the missing part before calling the measurement wrong.
