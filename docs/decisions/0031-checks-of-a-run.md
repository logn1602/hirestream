# ADR-0031: The checks of a run: record tables, reconciliation and the gate's run id

- **Status:** Accepted; decision 7's week replaced by two weeks, for X-02 (ADR-0042) and X-03
  (ADR-0043); the open question on S-SCH-02 answered by ADR-0045 (at least 3 lines)
- **Date:** 2026-12-02
- **Task:** T2.11 (T2.11b)

## Context
- **What is left of SPEC §12.2** after ADR-0030: checks of what a run did rather than of a
  table:
  - quarantine and duplicate rates per run (S-SCH-02, S-JB-02, S-JB-07);
  - watermarks (S-ATS-04);
  - the HRIS snapshot against the one before it, and the file headers (S-HR-01/02/04/05);
  - reconciliations across sources (X-01 to X-03).

  §12.1 lists `reconciliation` among the types. §5.3 gives the gate `--run-id`.
- **Where the facts are:** in the records the runs commit.
  - Each silver run's record holds its counts: lines read, written, duplicates (HRIS:
    collapsed; ATS: superseded) and quarantined by reason. The HRIS record also holds each
    file's header changes.
  - Each ATS extract's record holds every table's rows and watermarks.
  - The records live in their source's live version (ADR-0024), except the extracts'.
- **A trap in X-01:** silver computes `duplicates` (and `collapsed`) as what remains of the lines
  read once written and quarantined rows are counted. So "read = written + quarantined +
  duplicates" holds in every record by construction, and a check of that sum alone can't fail.

## Decision
1. **Records become tables** a check's SQL reads, built when first read and once per gate run
   (`dq/records.py`):
   - `state.silver_runs`: one row per silver run and table it wrote, from the records in each
     source's live version. It sets the run's recorded counts beside the rows carrying its
     `_run_id` in the live table and quarantine. For ATS it adds the rows the run's extracts
     landed.
   - `state.hris_headers`: one row per file an HRIS run read, with its missing, unknown and
     renamed columns.
   - `state.ats_extracts`: one row per extract and table, with its rows and its watermarks, a
     time or an id each in its own column. It is read without `committed_records`' own check,
     which would raise on what S-ATS-04 reports.

   The stream sources' quarantines are registered as tables too, like HRIS's (ADR-0030).
2. **`reconciliation`** is a query returning rows with `left` and `right`.
   - Its observed value is the widest gap over the rows: `difference` |left - right| (the
     default), `relative` |left - right| / right, or `share` left / right.
   - A right of 0 gives 0 when left is 0 too, otherwise infinity.
   - No rows means nothing to reconcile, which is a pass.
   - Without thresholds, any gap fails. The sample lists the rows, widest gap first.
3. **The checks of a run judge the silver runs that share the gate's run id**, exposed to SQL as
   `:run_id`. One pipeline run's steps (extract, silver, gold, the gates) share an id (§5.3), so
   the gate judges what that run did, and a source that didn't run has nothing to judge.
   - The scoping is in each query, visible in `checks.yaml`.
   - Judging every run in the live version instead would fail a gate forever after one bad run;
     judging "the latest" depends on record order the records don't carry.
4. **X-01 compares independent counts:**
   - each run's recorded `written` and `quarantined` against its rows found, by `_run_id`, in
     the live table and quarantine;
   - for ATS, rows read against the rows its extracts' records landed;
   - `accounted`, as written + quarantined + max(duplicates, 0) against lines. It fails only
     when a run wrote and quarantined more than it read.

   A dedupe bug that drops real events still balances, as extra duplicates. S-JB-07 (the
   duplicate rate) and S-JB-06 (the day's volume) are the guards for that.
5. **The HRIS checks judge the logical date's snapshot** against the latest snapshot before it:
   - A day with no snapshot is S-HR-01's warning, and then S-HR-02 and S-HR-04 have nothing to
     judge.
   - S-HR-04 counts the previous snapshot's active employees missing that day, and doesn't count
     an employee quarantined that day (ADR-0023).
   - S-HR-05 warns about a file of the run with missing or unknown columns; a known alias is fine.
6. **S-ATS-04** holds what `check_monotonic` holds: an incremental extract never moves a table's
   watermark back from the extract before it, and a full extract starts over. It reads all of
   the history, as that function does.
7. **X-02 and X-03 judge hires that started a week or more before the logical date,** so that
   both sources had time to show them; both are warnings (both now wait two weeks, ADR-0042 and ADR-0043):
   - X-02: an external hire (a no-start isn't one) with no HRIS snapshot naming their
     `ats_candidate_id`.
   - X-03: an internal hire with no `internal_transfer` movement for its application.
8. **Measured at dev,** day by day as daily runs would see it (by arrival day for the streams):

   | Check | Clean days over the fail line | The worst day |
   |---|---|---|
   | S-HR-02 | 0 of 363 | 0.17% |
   | S-HR-04 | 0 of 363 | no active employee ever missing |
   | S-JB-02 | 0 of 372 (one over 0.3%) | 0.31% |
   | S-JB-07 | 0 of 372 | 2.2% |
   | S-SCH-02 | 16 of 367 | 5.9% |

   S-SCH-02's 16 days: 7 are the scheduling timezone bug, whose 2% of the affected events can't
   be placed. The other 9 are one to three ordinary malformed lines on a quiet day: 17 to 205
   lines, against a median of 165. At full, about eight times dev's volume, one stray line is
   about 0.08% and the bug still fails.

## The open question: S-SCH-02 on a quiet day
Answered by ADR-0045: Shubh chose the recommended minimum of 3 lines (2026-12-03).

SPEC's lines are kept as written. They first matter when T3.2 runs the gates daily, and Phase 3's
exit wants 14 days with no manual step. The options, on dev's daily data:

| Rule | Days that fail | Of them in the bug's 14 days |
|---|---|---|
| SPEC: over 1% of the run's lines | 16 | 7 |
| over 1%, and at least 3 lines | 3 | 2 |
| over 1%, and at least 5 lines | 0 | 0 |
| over 1% of the trailing 7 days' lines | 13 | 3 |

- At dev's volume the bug (2 to 4 lines a day) looks much like noise (1 to 3), so no rule
  separates them cleanly.
- A pooled week is no better, because January's days are tiny.
- **Recommended:** a minimum of 3 quarantined lines before the 1% line applies. At dev it fails
  3 days a year, 2 of them in the bug; at full, the bug's roughly 26 lines a day still fail every
  day. This is Shubh's call before T3.2, recorded there.

## Alternatives considered
- **Computing the checks of a run in code, without record tables:** each check would be a
  function, not a declared query. The tables keep the catalog the one place that says what is
  checked, and let a reconciliation stay a type rather than a special case.
- **X-01 as the record's own sum:** it can't fail (Context).
- **Scoping by the newest record instead of the run id:** the records carry no commit order, and
  the gate would then judge whatever ran last, whichever pipeline run it belonged to.

## Consequences
- Pipeline runs must give every step one run id (T3.2's DAG passes its own). A gate run without
  one judges no run, and its checks of a run show `-`.
- An HRIS date that a later run rebuilds holds that run's rows, so X-01 judges a run right after
  it ran, as the gate does.
- T2.12 adds X-04 as a `reconciliation` of warehouse against gold counts.
