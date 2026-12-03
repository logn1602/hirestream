# ADR-0041: Ground truth v5 lists the movements a snapshot may not show

- **Status:** Accepted
- **Date:** 2026-12-03
- **Task:** T2.18
- **Amends:** ADR-0035 §4 (M09's movements exact, less what HRIS held back)

## Context
- **ADR-0035** checks M09's transfers and promotions month by month, exactly, against the truth
  less the changes HRIS still held back at the window's end (ADR-0026). At dev that held.
- **At full** (T2.17, seed 1602) `workforce` failed: gold's movements missed 6 of the
  simulation's 3,576 transfers and promotions. Matched one by one (NOTES, 2026-12-03):
  - two promotions on 2025-01-01, the window's first day, which the first snapshot already shows;
  - a promotion and a return from leave on one day, and a promotion and a transfer on one day,
    each one transition, which SPEC §10.4's first match gives one type;
  - a promotion HRIS held back and exported together with the employee's termination;
  - one candidate who accepted two offers, a generator defect (ADR-0040).
- **What gold can see:** `dim_employee` compares an employee's rows in consecutive files
  (ADR-0026). All the changes that first show in one file make one transition, dated by that
  row's `job_effective_date`, the day of its newest change. A change in the first file to show
  the employee makes none.
- **Shubh's call (2026-12-03):** a bounded check. Ground truth v5 itemizes each transfer or
  promotion a snapshot may not show, with its reason. Gold must be at most the truth and short
  by no more than the listed changes, and the check names each listed change gold missed. The
  double acceptance is fixed instead, not listed.

## Decision
1. **The HRIS export lists them** (`HrisExport`, `hris.may_not_show` in `ground_truth.json`):
   - It keeps, per employee, the changes published since that employee's last file. When a file
     shows the employee, those changes become one transition.
   - Each transfer or promotion without a transition of its own is listed with its `day`,
     `employee_id`, `kind`, a `reason`, and `shown_on`: the `job_effective_date` of the row that
     shows it, where gold dates the transition (null when no transition shows it).
   - **Reasons:** `first_snapshot` (the employee's first file already shows it), `same_day`
     (another change of that day reached the file with it), `late_export` (a change held back
     went out with another one), `missing_snapshot` (a missing file, or the partial-file
     incident, put another change in the same file), `no_snapshot` (no later file shows the
     employee).
   - **Two changes of one kind on one day are never listed.** Nobody transfers or is promoted
     twice in a day, so such a pair is a generator defect, like ADR-0040's, and the check fails
     on it.
   - **The list uses only what HRIS wrote,** not gold's rules: whether gold keeps the promotion
     as the transition's type is gold's business, and the check finds out.
2. **`workforce` is bounded, month by month** (`warehouse.ground_truth.movements`):
   - **At least:** the month's transfers (and promotions) in the truth, less those HRIS held back
     and those listed.
   - **At most:** that, plus the listed changes whose `shown_on` falls in the month. A listed
     change can move to the month of the row that shows it, so the bound follows it there.
   - **Named:** each listed change with no gold movement of its type, for its employee, on its
     `shown_on`. Every `first_snapshot` and `no_snapshot` change is among them.
3. **A truth before v5** lists nothing, so the check stays exact, as ADR-0035 had it.
4. **Tested:** export tests build each reason by hand (and the defect pair), a test reads a
   simulated run's files the way gold does and finds the same list, and unit tests cover the
   bounds, a change moved to the next month, a v4 truth, and the naming.

## Alternatives considered
- **Exact, with the truth mirroring gold:** the generator would apply SPEC's first-match order to
  work out exactly what gold counts. The generator would then carry gold's classification rules,
  so a bug in that order would be copied rather than caught.
- **Warn at full only:** keeps the exact check and lets small differences pass at full. The
  weakest check: it can't tell a structural miss from a lost row.
- **A tolerance** ("within 0.5%"): ADR-0026 rejected that already; it hides bugs of the same size
  and names nothing.
- **Count the listed changes in their own month only:** a late export across a month's end would
  put gold above the truth in the next month and fail a correct warehouse.

## Consequences
- **Ground truth version 5.** A missed change is now explained by name, so a real loss shows up
  as a month outside its bounds or as an unlisted change.
- **At dev** (seed 1602) the export lists 2 of 276 transfers and promotions, and the check names
  one: a transfer HRIS exported late together with a newer change.
- **At full** (seed 1602, T2.18's smoke, `smoke-full-20261203T175618Z-ac79f8`, on ADR-0040's
  generator) it lists 9 of 3,595: 6 `late_export`, 2 `first_snapshot`, 1 `same_day`. All 18
  months are within their bounds and the ground truth passes 10 of 10. Gold shows 5 of the 9 as
  movements of their type, and the check names the other 4:
  - the two `first_snapshot` promotions on 2025-01-01, as decision 2 expects;
  - a transfer held back and exported with a leave start, which gold types `leave_start`;
  - a promotion held back and exported with a termination, which gold types `termination`.
- **What a bound can't see:** within a month, a listed change gold did show can mask an unlisted
  one it lost. The check passes that month, as Shubh's rule has it; matching every unlisted
  change by employee and day would catch it, and stays an option if a run ever needs it.
- **Gold is unchanged.** SPEC §10.4's first-match order stays; the check accounts for what it
  can't show.
