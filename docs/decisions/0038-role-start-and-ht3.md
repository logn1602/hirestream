# ADR-0038: When each role began, in dim_employee, and HT3 checked against the truth

- **Status:** Accepted
- **Date:** 2026-12-02
- **Task:** T2.16
- **Deviates from:** SPEC §10.2's `dim_employee` columns: adds `role_start_date` (Shubh's call,
  in T2.15's review).

## Context
- **HT3 (SPEC §6.3, §6.5):** employees long in their role, at least
  `tenure_in_role_threshold_days` (548), browse twice as often and start applications 1.5 times
  as often. SPEC §13.2 asks the warehouse to recover it in direction and within
  `hidden_truth_bands.ht3`, [2.4, 3.6]: internal applications per employee-month, long against
  short tenure in role.
- **The generator's role clock (ADR-0005 §4):**
  - It restarts at a hire, an internal transfer, a lateral move and a promotion.
  - A transfer moves the employee to the requisition's team, never their own (an internal
    session doesn't pick a requisition in it), with its role family and level. A lateral move
    changes the team, a promotion the level.
  - A new manager, a new city, a leave and its return, a termination, and a reorg don't restart
    it. A reorg moves a whole team, name and all, to another org.
- **The truth's counts** (`ground_truth.json`'s `hidden_truths.ht3`): every simulated day, the job
  board step counts each active employee as long or short in role. It then counts each
  internal application by its employee's group that day. The ATS step, which starts that day's
  hires and transfers, comes after it.
- **What gold had:** `dim_employee`'s versions change with any Type 2 attribute, and nothing
  said when a role began. ADR-0035 reported HT3 as not checked, and left it to this task.
- **HRIS's `job_effective_date`** is the day of the employee's last change to any field (ADR-0005
  §4). The initial world sets it to the start of the current role (ADR-0004).

## Decision
1. **`role_start_date`**, on every `dim_employee` version (null on the unknown member), is the
   day the employee's current role began.
   - **A role** is a team, a role family and a level. A version that changes any of the three
     starts a role on its `effective_from`. Every other version keeps the role start before it.
   - **A first sighting** takes its `job_effective_date` when that is on or after the hire and
     on or before the snapshot, else its `effective_from`. One already terminated (ADR-0026's
     split) takes `hire_date` on both versions.
   - **The fold carries it** (ADR-0026), with the role it belongs to, and an incremental build's
     seed brings in the kept version's. Full and incremental builds still agree (tested).
   - **A live version written before the column** can't seed the fold, so that build runs in
     full, once (`gold._employee_baseline`, tested).
   - **The warehouse** gains the column last, through `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`
     for gold and staging in the DDL every load applies.
2. **HT3 in `check-ground-truth`:**
   - **Applications:** every internal `apply_submit` in `fct_jobboard_event`, by its employee's
     days in role on its date. The role start comes from the version the fact resolved for that
     date (SPEC §10.3's point-in-time key). An event on the unknown member counts as unresolved
     and is left out.
   - **Employee-days:** each active version's days in the window, split on the day its role
     turns long.
   - **Long** starts at `tenure_in_role_threshold_days`, read from the generator config, as the
     bands are.
   - **The ratio** is the long rate over the short one, the same per day as per month. It is
     graded like HT1 (ADR-0035): in band passes; out of band fails, unless the truth's own ratio
     is out of band too, which only warns. The detail shows the counts beside the truth's.
   - **An active version without a role start fails the check:** the warehouse holds a
     `dim_employee` loaded from a gold build older than the column.
3. **Where gold and the truth differ:**
   - Gold counts a day's new hires and transfers in their new state on that day. The truth
     counted that day as it was before the ATS step started them: one day per hire or transfer.
   - Changes HRIS still held back at the window's end never reach gold (ADR-0005 §6).
   - An employee whose last change before their first snapshot wasn't a role change, such as a
     new manager on the window's first day, gets that change's date as a role start.
   - An org leader's successor already at the top level moves to the leadership team without a
     promotion. The generator keeps their role clock running; gold starts a role there.
   - **Measured at tiny:** the warehouse's applications equal the truth's (66 long, 8 short),
     and its employee-days differ by 2 and 13 out of 17,986 and 8,263.
   - **Measured at dev** (seed 1602): HT3 is 2.868 against the truth's 2.883.
     - Applications: 2,125 long and 418 short, against 2,130 and 415.
     - Employee-days: 700,379 and 395,068, against 701,108 and 393,843.
     - Gold counts 496 more days in all: the 494 hires, and 2 days of a termination HRIS never
       exported.
     - 729 long days are counted short. Two employees had a new manager on 2025-01-01 and stayed
       long in their role, for 655 days. 76 transfers came on a day their employee was long in
       the old role, which gold counts in the new one.
     - Building `dim_employee` took 8.4 s with 432 MiB left after a collection, against 10.6 s
       and 430 MiB before the column (ADR-0037's smoke).

## Alternatives considered
- **The role start in SQL, from the versions:** a reset wherever the role key changes is easy to
  write. But the first sighting needs `job_effective_date`, which gold doesn't keep, and every
  query would repeat the rule. ADR-0035 turned this down for the same reason.
- **Any new version starts a role:** a new manager or city would then start one, which ADR-0005
  §4 says it doesn't. Employees long in their role would be counted as short.
- **The org in the role key:** a reorg moves whole teams to another org (39 employees at tiny)
  and starts no role.
- **The role family left out of the key:** a transfer changes the team too, so the counts
  wouldn't change here. But a new role family is a new job, so it stays in the key.
- **Starts from `fct_employee_movement`'s internal hires:** they cover transfers, but not
  lateral moves or promotions.
- **Grading HT3 on the truth's counts exactly:** they differ by design (decision 3), and SPEC
  asks for direction and band. The detail shows both, so a reader can judge the recovery.
- **A full rebuild by hand, in the RUNBOOK, instead of the guard:** an incremental run would
  quietly give every kept version a null role start.

## Consequences
- On an employee's first version, `role_start_date` can be later than `effective_from`. The
  first version goes back to the hire (SPEC §10.3 step 5), while the role began later.
- A lake built before T2.16 rebuilds `dim_employee` in full at its next gold run. The warehouse
  takes the column at its next load.
- HT3 warns at tiny. Its own ratio, 3.790 on 8 short-tenure applications, is out of band, and
  e2e-tiny passes with the warning.
- ADR-0035's decision 5 is replaced by this one.
