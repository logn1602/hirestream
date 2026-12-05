# ADR-0050: equality-tiny runs after the merge, not on pull requests

- **Status:** Accepted
- **Date:** 2026-12-04
- **Task:** T3.3b
- **Amends:** ADR-0049 (decision 6: `equality-tiny` in CI)

## Context
- **ADR-0049 put `equality-tiny` in `ci.yml`,** on every pull request and every push to main.
  Its first step diffed against the PR's base or the push's previous commit and passed when
  nothing in its list of paths had changed, so the job always reported and could become a
  required check.
- **It set the pace of every PR that touched the transforms.** On PR #63 it took 43 min 1 s and
  41 min 49 s; the next slowest job, `airflow`, took 16 min 6 s, `test` 10 min 51 s and `e2e-tiny`
  8 min 23 s. Each replayed day costs more than the one before (ADR-0049), so the job only grows.
- **What still runs on every PR:** the per-source and per-table equality tests ADR-0049 lists
  (each silver source, `dim_employee`, the pipeline and job board facts; none is marked `slow`),
  and `e2e-tiny`, which runs a day again under a new run id and finds every table unchanged. The
  replay of the whole chain day after day is the only part that leaves the PR.
- **Its first run on main ran out of time** (run 47478173621, #63's merge, 2026-12-05). The
  runner was slower: 24.0 s for the first day against 17.7 s on PR #63, and the 95 daily runs
  took 57 minutes against 41. The job's 60 minutes ran out 3.5 s after the last day, before
  the comparison, so main has no verdict on #63 yet. GitHub reported the job, and the run, as
  `cancelled` ("The job has exceeded the maximum execution time of 1h0m0s"): the same
  conclusion as a run cancelled by hand or replaced while waiting.
- **Shubh's call (2026-12-04):** off pull requests; on a push to main, nightly and on
  `workflow_dispatch`; not a required check; when a run on main or the nightly fails, fixing it
  becomes the next task.
- **GitHub's rules this rests on** (docs read 2026-12-04):
  - a push's `paths` filter compares the pushed commit with the branch's previous head; it reads
    the first 3,000 changed files and doesn't run when the matching ones come after them, and it
    always runs when it can't compute the diff or more than 1,000 commits were pushed;
  - in `paths`, a pattern starting with `!` excludes what the patterns before it matched, and a
    later plain pattern adds a path back;
  - `paths` applies only to `push` and `pull_request`, not to `schedule` or `workflow_dispatch`;
  - a scheduled run takes the default branch's latest commit and can start late under load, the
    start of every hour being the busiest; a public repository's schedules are disabled after
    60 days without activity;
  - `workflow_dispatch` works only once the workflow file is on the default branch, then on any
    branch;
  - in a concurrency group with `cancel-in-progress: false`, a new run waits for the one in
    progress and replaces any run already waiting (`queue: single`, the default); `queue: max`
    lets up to 100 wait;
  - a job that runs past its `timeout-minutes` ends `cancelled`, not `failure` (seen on run
    47478173621).

## Decision
1. **`equality-tiny` moves to its own workflow, `.github/workflows/equality.yml`.** `ci.yml`
   no longer runs it, so pull requests never see it.
2. **It runs:**
   - **on a push to main that changes what builds the lake,** by a workflow-level `paths` filter:
     the whole package but the parts that write no table (the gates in `dq/`, the warehouse, the
     dashboards, `alerts`, `doctor`, `smoke`), with the two DQ modules the test reads every table
     through added back (`dq/tables.py`, `dq/records.py`); the contracts; the generator's and the
     pipeline's config; the test and its helpers (`tests/cli.py`, `tests/pg.py`, `tests/pii.py`);
     `pyproject.toml`, `uv.lock`, `.python-version`, the Makefile and the workflow itself;
   - **every night at 07:23 UTC,** on main's latest commit, whatever changed;
   - **on `workflow_dispatch`,** on any branch: `gh workflow run equality.yml --ref <branch>`
     checks a branch before its merge, when that's worth 43 minutes.
3. **One run at a time per branch, none cancelled once it starts** (group `equality-<ref>`,
   `cancel-in-progress: false`): a newer run waits and replaces any older one still waiting.
   Each commit on main holds the ones before it, so the newest covers them.
4. **A run that takes too long fails.** The step runs `make equality` under `timeout` for 90
   minutes (about 45% above the slow runner's 62), which signals make's whole process group and
   kills what's left two minutes later, so the step fails with exit 124 and an error line. The
   job's `timeout-minutes` (100) is only a backstop, since GitHub would report it as cancelled.
5. **Not a required check.** It never reports on a pull request, so a required `equality-tiny`
   would leave every PR waiting. `.github/rulesets/main.json` doesn't change.
6. **A failed run on main is the next task.** Before a task is taken from PROGRESS
   (`/next-task`, the session protocol in `CLAUDE.md`), the `equality` runs on main are checked:
   a run that failed (`failure`, `timed_out` or `startup_failure`) and that PROGRESS doesn't name
   by its run id makes fixing it the next task, ahead of the next unchecked one. The fix's PROGRESS
   row names every run it answers, so each failure is answered once. A run that was cancelled
   (by hand, or replaced while waiting) or is still going decides nothing; a run out of time
   fails (decision 4), so the check sees it.

## Alternatives considered
- **Keep it on pull requests:** every PR that touches the transforms waits 43 minutes, and more
  as the replay grows. This is what Shubh asked to change.
- **Keep the job in `ci.yml`, skipped on pull requests by an `if:`:** a nightly trigger in
  `ci.yml` would run every job each night unless each were skipped too, every PR would list
  `equality-tiny` as skipped, and `ci.yml`'s concurrency group cancels the run on main when the
  next merge lands, so on a day of merges a 43-minute job would rarely finish.
- **Keep the in-job diff on a push** (pass after the first step when nothing changed): it was
  there so the job always reported, for a required check, which no longer applies. And it would
  hide failures: a docs-only push after a failed run would record a pass on a later commit,
  which decision 6's check would read as fixed. With the filter on the trigger, a push that
  changes nothing relevant starts no run, so every run on main is a real result.
- **The old list of what writes the lake:** it missed two files the test depends on,
  `src/hirestream/contracts.py`, which silver's event rules load the contracts through, and
  `src/hirestream/dq/tables.py`, which the test reads every table with. Off pull requests, a
  needless run costs 43 minutes nobody waits for, while a missed one leaves main unchecked until
  the night. So the filter now names what can't matter and takes the rest, and a new module is
  covered without anyone adding it.
- **Every push to main, unfiltered:** 43 minutes after a docs-only merge, for tables that can't
  have changed.
- **A nightly only when main changed since the last pass:** the nightly is the one run that
  doesn't depend on the filter, and it also catches what changes outside the repository (the
  runner image, an action's major tag) and a flaky test, which for a seeded, deterministic test
  is a bug in itself. The minutes are free on a public repository.
- **Only a longer `timeout-minutes`:** a run that still ran out would end `cancelled`, which
  decision 6's check can't tell from a run replaced while waiting without reading each run's
  annotations. A step that stops itself fails, plainly.
- **`queue: max`, a run for every commit on main:** up to 100 runs of 43 minutes waiting after a
  day of quick merges, to pin a failure to one commit when the failing run's range is already a
  few.
- **An issue opened by a failed run, closed by the fix:** an `issues: write` token and a step that
  doesn't open a second issue for the same failure, where a run id in PROGRESS does the job.

## Consequences
- **PRs wait for the slowest remaining job:** `airflow` when what it covers changed (16 minutes
  on PR #63), otherwise `test`. PR #63 would have taken 16 minutes instead of 42.
- **A change that breaks the equality can merge.** The run after the merge finds it within
  about an hour (42 to 62 minutes so far), the nightly within a day, and decision 6 makes the fix the next task. To know before a
  merge, dispatch the workflow on the branch or run `make equality` (26 minutes on the laptop).
- **When a run on main fails,** the suspects are the commits since the last run that passed;
  decision 3 can fold several merges into one run.
- **Run 47478173621 is answered here:** its job ran out of time, not the equality. The first
  push run of `equality.yml`, which this merge starts, checks main with #63 in it.
- **This change is checked after its own merge:** the workflow can't run on its pull request
  (no `pull_request` trigger, and `workflow_dispatch` needs the file on main). The merge changes
  `equality.yml`, which its own filter lists, so the merge starts the first run.
- **If the nightly stops** after 60 days without activity, re-enable it in the Actions tab
  (RUNBOOK "Backfill").

## References
- GitHub Docs, read 2026-12-04: "Workflow syntax for GitHub Actions" (`on.push.paths`, pattern
  order and `!`), "Events that trigger workflows" (`schedule`, `workflow_dispatch`), "Control the
  concurrency of workflows and jobs" (`cancel-in-progress`, `queue`).
- SPEC §15, §17, §20; ADR-0037, ADR-0049.
