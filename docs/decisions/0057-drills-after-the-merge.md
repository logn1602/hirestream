# ADR-0057: The drills run after the merge and every night

- **Status:** Accepted
- **Date:** 2026-12-06
- **Task:** T3.10
- **Amends:** SPEC §17 (a workflow); ADR-0050 (decision 6 covers the drills too)

## Context
- **The drills** (`tests/e2e/test_drills.py`, `make drills`; T3.5, T3.6, T3.9) inject an
  incident, run it through the daily chain beside a lake without it, and hold the pipeline to
  what SPEC §19 promises:
  - `late_burst`: the late events reach gold and the warehouse on the day they arrive, and
    S-SCH-06 warns that day;
  - `hris_partial_file`: the silver gate stops the run with gold and the warehouse unchanged,
    and a run under a new run id publishes the corrected file.
- **CI never ran them.** Both take 9 minutes at tiny on the laptop (557 s on 2026-12-06), and
  `e2e-tiny`'s budget is 10 minutes (SPEC §17). A change could break a drill and merge, and
  nobody would hear until someone ran `make drills`.
- **Shubh's call (2026-12-06):** nightly and after the merge, never on a pull request, beside
  `equality.yml` and not a required check.
- **What the drills depend on isn't what the equality test depends on.** `equality.yml`'s filter
  leaves out the gates and the warehouse, since they write no table it compares. The drills
  judge the silver gate's verdicts (S-HR-02, S-HR-04, S-SCH-06), compare the two warehouses,
  read the run summaries in `ops.pipeline_runs`, and refresh the metrics views with the rest of
  the chain.

## Decision
1. **`.github/workflows/drills.yml`,** one job, `drills-tiny`: `make drills PRESET=tiny` against
   a Postgres service, as `equality-tiny` runs `make equality`.
2. **It runs:**
   - **on a push to main that changes what the drills run or read,** by a workflow-level `paths`
     filter that names what can't matter and takes the rest: the whole package but the
     dashboards, `doctor` and `smoke`; the contracts; every config, the DQ catalog with it; all
     of `sql/` (the ATS source's schema, the warehouse DDL, the metrics views); the test and its
     helpers; `pyproject.toml`, `uv.lock`, `.python-version`, the Makefile and the workflow;
   - **every night at 06:41 UTC,** on main's latest commit, whatever changed, for ADR-0050's
     reasons (what the filter misses, what changes outside the repository, a flaky test);
   - **on `workflow_dispatch`,** on any branch.
3. **One run at a time per branch, none cancelled once it starts** (group `drills-<ref>`), as in
   ADR-0050.
4. **A run that takes too long fails.** CI has run the slower tests 1.6 to 2.4 times as long as
   the laptop (equality: 26 minutes against 42 to 62), so about 15 to 22 minutes here. The step
   runs `make drills` under `timeout` for 45 minutes and fails with an error line; the job's
   `timeout-minutes` (55) is a backstop, since GitHub reports a job past it as cancelled.
5. **Not a required check:** it never reports on a pull request.
6. **A failed run on main is the next task,** as ADR-0050 decided for `equality`: `/next-task`
   and the session protocol in `CLAUDE.md` check both workflows, and the fix's PROGRESS row
   names every run it answers.
7. **`equality.yml`'s filter takes `sql/ats_source/**` too.** The generator creates the ATS
   source with `sql/ats_source/001_schema.sql`, and the equality test extracts from it, but
   ADR-0050's list missed it (found while writing this filter).

## Alternatives considered
- **A second job in `equality.yml`:** a workflow has one `paths` filter, so either a change to a
  gate would start the 43-minute equality run, or a change to the warehouse would skip the
  drills.
- **In `ci.yml`, on every pull request:** not Shubh's call, and every PR that touches the
  pipeline would wait for the slowest job.
- **At dev as well:** the drills take several times as long at dev, likely over an hour on a
  runner. S-SCH-06 was measured at both presets (ADR-0056), and `make drills PRESET=dev` stays
  for a change to a drill, an incident or a check the drills judge.
- **A job per drill:** less wall time, twice the setup, for a run nobody waits for.
- **Every push to main, unfiltered:** a run after a docs-only merge, for a result that can't have
  changed; ADR-0050 rejected the same for `equality`.

## Consequences
- **A change that breaks a drill can merge.** The run after the merge finds it in about 20
  minutes, the nightly within a day, and decision 6 makes the fix the next task. To know before
  a merge, run `make drills`, or dispatch the workflow on the branch once this file is on main.
- **This change is checked after its own merge:** the workflow can't run on its pull request,
  and the merge changes `drills.yml`, which its filter lists, so the merge starts its first run,
  which measures the time decision 4 estimates. The merge changes `equality.yml` too, so it
  starts an equality run.
- **If the nightly stops** after 60 days without activity, re-enable it in the Actions tab
  (RUNBOOK "Drills").

## References
- SPEC §17, §19; ADR-0049, ADR-0050, ADR-0056; RUNBOOK "Drills", "Backfill".
