# ADR-0035: M09 to M11, and the warehouse checked against the ground truth

- **Status:** Accepted; decision 5 replaced by ADR-0038, which checks HT3; decision 4's exact
  movements replaced by ADR-0041's bounds
- **Date:** 2026-12-02
- **Task:** T2.13 (T2.13b)

## Context
- **SPEC §13:**
  - M09 internal transfers per month / average active headcount x 12, promotions the same, cut
    by org and level;
  - M10 the job board funnel with bots left out, the top requisitions by views, the bot share;
  - M11 pipeline health: freshness, quarantine rate by reason, duplicate rate, DQ results, load
    durations.
- **SPEC §13.2:**
  - `hirestream metrics check-ground-truth` compares the warehouse with `ground_truth.json`;
  - ATS counts exactly;
  - stream counts within the injected loss;
  - HT1 to HT4 in direction and within `calibration_targets.hidden_truth_bands`.
- **What the warehouse holds:**
  - `dim_employee`'s versions start at the hire date for employees already there at the first
    snapshot (ADR-0026), so they run back to 2003.
  - Nothing in gold marks where the HRIS data ends.
  - `dim_employee` keeps no time in role.
  - DQ results and load audits are in `ops` (ADR-0032, ADR-0033), but no silver run's counts by
    quarantine reason.
- **ADR-0015** says a calibration miss at tiny warns, since tiny is too small to calibrate. At
  tiny, the generator's own offer acceptance doesn't fall across its 55 offers.

## Decision
1. **M09** follows ADR-0034's rule for ratios: counts per month, org and level.
   - Transfers and promotions are counted out of an org and level (their `from_` side, the
     population at risk). The average active headcount is the month's active employee-days
     over its days.
   - Both are additive, so a rate is sum / sum x 12.
   - Months run from the first HRIS snapshot to the last complete month as of the data's
     newest event (ADR-0034's as-of). The first incomplete month is the one holding the day
     after it, found in `dim_date`, which keeps the SQL portable: no interval arithmetic.
   - At dev every month equals the ground truth, less the one promotion HRIS still held back.
2. **M10** is two views:
   - the funnel per week, internal or not, and device, from the fact (bots counted apart);
   - views per week and requisition from the daily view, whose top 50 a dashboard sorts.
3. **M11** is two views: each run's latest DQ attempt per gate, naming each check's source and
   what its value measures; and every load attempt with its duration.
   - Quarantine by reason waits for `ops.pipeline_runs` (T3.2), which will hold each run's
     counts.
4. **`check-ground-truth`** reads the run's `ground_truth.json` (the lake's only run by
   default) and its preset's bands, and grades each check pass, warn, fail or not checked. It
   exits 1 on a failure.
   - **Exact:**
     - hires by start month, and offers accepted and declined by decision month, each by
       channel and internal;
     - the job board fact against the truth's `expected_silver_events`;
     - HT2's first-gate counts per channel, which the warehouse reproduces exactly;
     - M09's transfers and promotions by month, less what HRIS held back. That one goes beyond
       SPEC, because the truth allows it. (At full it can't be exact: ADR-0041 bounds it by the
       changes a snapshot may not show.)
   - **Within the injected loss:** the scheduling interviews fall short of the scheduled events
     by no more than the lines chaos made unusable.
   - **Hidden truths are graded against what the data held.** In band (or falling, for HT4)
     passes. Out of band fails, unless the generator's own realized value is out of band too.
     Then there was nothing to recover, so it warns. That keeps tiny's HT4, which no warehouse
     could show, from failing CI's e2e run (T2.15), while a real loss at dev still fails.
5. **HT3 is reported as not checked.** Internal applications per employee-day by tenure in role
   need each employee's role start on every day. `dim_employee` keeps versions, not when a role
   began, and a version changes for reasons that don't reset the role (a new manager). Rebuilding
   it in SQL would guess at the generator's definition. A later task adds a role start to
   `dim_employee` and the check with it; PROGRESS records it. (T2.16 did: ADR-0038.)

## Alternatives considered
- **Bands failing even where the truth misses them:** tiny's e2e would fail on HT4 for a sample
  too small to show it, which says nothing about the warehouse.
- **Months for M09 from the HRIS's newest version or first sighting:** a quiet last day would
  shorten the month. The data's newest event, applied as "complete months", is the rule M03
  and M08 already use.
- **M11 quarantine by reason from the DQ samples:** a sample holds a run's totals, not its
  reasons, and is cut at 20 rows.

## Consequences
- T2.15's e2e runs `check-ground-truth` at tiny; exact checks must pass there.
- At dev the check passes except `streams.jobboard`, on the scratch lake whose job board holds
  80 events added by hand in T2.10 to exercise an incremental date rewrite, which the truth
  rightly doesn't know. A clean dev lake passes it.
- PROGRESS carries HT3 and M11's quarantine by reason to the tasks that make them possible.
