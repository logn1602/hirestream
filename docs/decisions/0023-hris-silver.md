# ADR-0023: HRIS silver: one file per snapshot date, corrections that supersede, and three CSV reason codes

- **Status:** Accepted
- **Date:** 2026-11-28
- **Task:** T2.5
- **Deviates from:** SPEC §9.1's seven reason codes (three are added, §4) and SPEC §8's HRIS
  layout, which allows one file per date (a corrected revision gets its own name, §2). Everything
  else fills in what §8, §9.1 and §9.2 leave open.

## Context
SPEC §9.2 asks for `silver.hris_snapshots`, one row per (`snapshot_date`, `employee_id`):
- `mgr_id` mapped back to `manager_id`
- identical duplicate rows collapsed
- conflicting duplicates quarantined, with a DQ error
- names dropped and the email hashed

§9.1 adds lineage, the `snapshot_date` partition and the PII rule. §8 says HRIS landing checks
that a file exists, isn't empty and has a header. §10.3 expects "late or corrected files" to
reach the SCD2 build. ADR-0005 fixes the export: one gzip CSV per day, written in the §7.5 column
order, with these chaos faults:
- a missing day
- a renamed `mgr_id` header
- late changes carrying their true `job_effective_date`
- one row repeated right after itself

What was open:
- **Unit of work:** how a run finds new files, and what it rebuilds.
- **Corrections:** what happens when a date gets a second file, or a processed file changes.
- **Reason codes:** §9.1's seven describe JSON events. A CSV row fails in ways they don't name.
- **Headers:** what happens to columns the alias map doesn't know, and to a header silver can't use.
- **PII in quarantine:** a raw HRIS line holds names and an email.

Checked on 2026-11-28 against PySpark 4.1.1:

| Question | Result | Consequence |
|---|---|---|
| `from_csv` with too few fields | missing fields come back null | A short row would look like nulls |
| `from_csv` with too many fields | extra fields are dropped | A long row would look fine |
| `from_csv` on `"q""uote"` | kept as written unless `escape` is `"` | Another default to get right |
| `from_csv(...)` read by 16 columns | the optimizer prunes it to one parse per column, each allocating a 1 M-character buffer | At full, the GC couldn't keep up |
| A filter on a projected column | pushed below the projection, the expression substituted into every reference | An expensive parse runs once per reference |
| `try_to_date(x, 'yyyy-MM-dd')` | null for `2025-02-30`, `2025-3-1`, `x` | Strict enough for the export's ISO dates |

## Decision

### 1. One file per snapshot date, rebuilt whole
- **Discovery:** every run lists all of `bronze/hris/`, a few hundred files at most, so there's
  no hour window. New files are those no record in `state/bronze_manifest/hris/` lists. Their
  dates are the run's touched dates.
- **Rebuild:** for each touched date, the run deletes that date's partitions of the table and the
  quarantine, then writes them again from one file. A partition is a function of one file, so a
  retry after a crash rebuilds the same partition, and incremental runs agree with a bulk one.
  Stream silver's anti-join (ADR-0019) isn't needed.
- **Record:** the stream sources' `RunRecord` shape (`objects` are the new files), plus `read`
  (the file each touched date was built from), `superseded`, and `headers` (per file read: the
  unknown, missing and renamed columns). The record is written after the tables and is the
  commit point. `state/touched_partitions/<run_id>/hris.json` lists the rebuilt `snapshot_date`s
  in the stream sources' shape.
- **Bulk** deletes the table, the quarantine and the records, then rebuilds every date.
- **Memory and plan:** a run fits Spark's default 1 GB local heap at full. The first version
  didn't, even at dev. Each rule below came from a failure that the stack trace explained
  (NOTES, 2026-11-28):
  - **Nothing is cached.** The lines are read twice: once for a per-file aggregate (headers
    and line counts), once to build the rows. The writes count their rows and rejects as
    observed metrics. Spark 4.1.1 returns an empty metrics row for some plans with no input,
    and that counts as zero.
  - **The field split runs once per row.** It is a regular expression, not `from_csv` (§3).
    Every filter sits above the dedup window, which a filter can't be pushed through.
    Otherwise Spark pushes the row checks below the projections and substitutes the split into
    every column a check reads. `regexp_extract_all` appeared 41 times in the physical plan
    for the rows; now it appears 4 times (tiny's two header groups).
  - **Sorts stay small.** The dedup window has its own exchange, and the write uses one task
    per snapshot date, so each task sorts about one day's employees. Eight tasks of 1.8 M rows
    each spilled into so many files that the buffers for merging them exhausted the heap.
  - **`Lake.read_lines` numbers lines without a shuffle** (shared with stream silver). Within a
    split, a line's number is its row id less the split's first id. Earlier splits of the same
    file add their row counts. Both come from a small aggregate per split, joined back by
    broadcast. The window it replaces shuffled and sorted every raw line, and failed at full.
    Line numbers are unchanged: the split-file test and both stream tiny reconciliations hold.
    A second test makes each risk certain: 64-byte splits packed many to a task, splits inside
    one long line that read no line, a line starting on a boundary, an empty line, a character
    cut by a boundary, and no final newline. It fails if the earlier splits' rows are left out,
    or if ids are taken from the file's start instead of each split's.
  - **Which bronze gets split:** none today. Every stream object (26,314 at full) and every
    HRIS file is gzip, which Spark never splits, and SPEC §16's Firehose writes GZIP. Plain
    text would be split far below `maxPartitionBytes`: Spark's split size is
    `min(maxPartitionBytes, max(openCostInBytes, input bytes ÷ cores))`, so a 10 MB plain
    object read alone on 10 cores is three 4 MB splits. Numbering handles that, tested above.

### 2. Corrections supersede; they never conflict
- **A second file for a date replaces the first entirely for that date.** Silver doesn't merge
  rows across files: a correction is the HRIS's new statement of that whole day.
- **Naming:** the original stays `employees_YYYYMMDD.csv.gz` (revision 1). A correction is
  `employees_YYYYMMDD_rN.csv.gz` with N ≥ 2 and no leading zero, in the same
  `snapshot_date=YYYY-MM-DD/` folder. The highest revision wins. The order comes from the name,
  not the arrival time, because mtimes change when a lake is copied and names don't.
  Any other name under `bronze/hris/` stops the run. Real correction files arrive in T3.x. This
  is the naming the layout must allow for them, and silver already reads it.
- **The superseded file stays in bronze**, which is append-only. The record lists it under
  `superseded`.
- **A file changed in place** (same key, new size or mtime) is `BronzeChangedError`: rebuild with
  `--mode bulk`. A correction is a new revision, never a rewrite.
- **Duplicates are judged within one file only.** Two files never conflict, because only the
  latest is read.
- **A broken latest revision** (no header, or a header naming a column twice after the alias
  map) stops the run with an error that names the file. The fix is to land a corrected
  revision, which supersedes the broken one. A broken file that has already been superseded is
  never read.

### 3. Rows: checks, duplicates, columns
- **Reading:** as text (`Lake.read_lines`), so each row keeps `_source_file` and `_source_line`.
  Line 1 of each file is its header. Header names go through the alias map
  (`mgr_id` → `manager_id`). Each distinct header's rows are an `isin` on their files' keys, and
  their fields are read in that header's order. The file's date comes from its key. HRIS adds no
  join of its own, so the optimizer has no join condition to push the row checks into, and the
  checks' filters sit above the dedup window, beyond `read_lines`' per-split join.
- **Fields:** one `regexp_extract_all` takes every field: a quoted one (doubled quotes inside)
  or a bare one, each after the start or a comma. Quoted fields lose their outer quotes and
  have doubled quotes halved. Fields are read with `get`, so a short row's missing fields are
  null instead of an ANSI error. This replaces `from_csv` (Context): one evaluation per row, and
  no parser that hides short and long rows.
- **Unknown columns** are left out of the table and named in the record (S-HR-05, T2.11).
  **Missing columns** are null. If the missing column is required, every row is quarantined as
  MISSING_REQUIRED_FIELD.
- **Required:** `snapshot_date`, `employee_id`, `employment_status`. Other fields that are
  missing arrive as null, and DQ owns them, as stream silver treats non-key fields (ADR-0019 §4).
- **Types:** the four date columns become `DATE` through `try_to_date`. Everything else stays a
  string. An empty field is null.
- **Duplicates:** within a file, rows for one employee that are identical in every export column
  collapse into the first line. If an employee's rows differ, every copy goes to quarantine as
  CONFLICTING_DUPLICATE. Silver doesn't pick a winner.
- **PII:** `first_name`, `last_name` and `work_email` are dropped. `email_hash` is
  `PiiKey.email_hash` (ADR-0022), registered against the lake's salt like ATS silver.

### 4. Three reason codes, and their order
| Order | Code | Fails when |
|---|---|---|
| 1 | `MALFORMED_ROW` (new) | the field count isn't the header's, or a quote sits outside a quoted field |
| 2 | `MISSING_REQUIRED_FIELD` | `snapshot_date`, `employee_id` or `employment_status` is empty or absent |
| 3 | `INVALID_ENUM` | `employment_status` isn't active, leave or terminated |
| 4 | `UNPARSEABLE_TIMESTAMP` | a date that is present isn't `yyyy-MM-dd` |
| 5 | `SNAPSHOT_DATE_MISMATCH` (new) | the row's `snapshot_date` isn't its file's date |
| after | `CONFLICTING_DUPLICATE` (new) | the employee's copies in the file differ |

- **MALFORMED_ROW is an explicit check.** Spark's CSV parsing fills missing fields with nulls
  and drops extra ones without saying so. Silver checks two things itself:
  - the field count must equal the header's;
  - the extracted fields, joined back with commas, must reproduce the line. A quote outside a
    quoted field, or one never closed, leaves characters no field matched.
- **Order:** a row that doesn't line up with its header can't be read, so its other checks mean
  nothing. A date is compared with its file's date only once it parses. CONFLICTING_DUPLICATE
  is decided across rows, only among those that pass everything else.
- **Shared enum:** the codes join `ReasonCode` and the generator's `REASONS` together, so the
  sync test holds unchanged. `first_reason` takes a precedence and refuses checks outside it, so
  stream sources still check exactly their seven (`PRECEDENCE`), and HRIS checks
  `HRIS_PRECEDENCE`.
- **Ground truth:** HRIS chaos only repeats a row identically, so `expected_quarantine.hris` is
  all zeros. `hris.expected_silver_rows` is every exported row less that one repeat.

### 5. Quarantine keeps no raw line
`quarantine/hris/snapshot_date=…/` has the shared quarantine columns with `raw_line` always null,
plus `employee_id` as written. A raw line holds names and an email, which silver must not keep
(SPEC §9.1). `_source_file` and `_source_line` point at it in bronze, which keeps PII for 30
days. Reason details name columns and values, never a name or an email.

### 6. A conflicting duplicate drops the employee from that date
The employee has no row in that partition. Gold has to account for it:
- **Headcount for that date (T2.13)** would be one short. The metric must either count from
  `dim_employee` validity ranges, which are unaffected because absence never closes a version
  (SPEC §10.3 step 6), or add back the quarantined employee ids for that date.
- **SCD2 (T2.7)** sees the employee missing for a day. That is a no-op by §10.3 step 6, and the
  change shows up on the next good snapshot with its true `job_effective_date`.
- **S-HR-04 (T2.11)** must not count an employee quarantined that day as unexpectedly missing.
  The quarantine's `employee_id` column is there for exactly this join.

## Results (T2.5)
Measured on 2026-11-28 on a Mac (Apple silicon, 10 cores), `local[*]`, Spark's default 1 GB
driver heap, 8 shuffle partitions, seed 1602. Times are wall clock for the CLI, JVM start
included.

| Preset | Files | Data lines | Written | Collapsed | Quarantined | Bulk | Nothing new | Silver size |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| tiny | 89 | 26,768 | 26,767 | 1 | 0 | 8.7 s | 3.1 s | 3.5 MB |
| dev | 364 | 1,128,100 | 1,128,099 | 1 | 0 | 24.3 s | 3.8 s | 99 MB |
| full | 545 | 14,275,451 | 14,275,450 | 1 | 0 | 163 s | 4.9 s | 1.1 GB |

- **Correct:** at every preset, rows written equal the ground truth's
  `hris.expected_silver_rows`, and nothing is quarantined, matching
  `expected_quarantine.hris`. At tiny every row also equals a plain-Python reading of its CSV
  line, with hashes from the test reference.
- **The road to full:** dev first ran out of memory (caches, then a starved sort). Once dev ran,
  full ran out of memory three more times (line numbering, the dedup sort, the write's sort),
  then took 483 s until the filters moved above the window (163 s).
- **Size:** silver is 2.6 times bronze's gzip. The email hash is 78% of a partition (one full
  day: 2,137 KiB, 468 KiB without it): 64 random hex characters per row per day don't
  compress. `dim_employee` (T2.7) keeps one per version, not per day.

## Alternatives considered
- **Merge a correction's rows into the earlier file's.** Rejected. An HRIS export is a full
  statement of the day, and a merge couldn't express "this employee shouldn't be in that day."
- **Treat two files for one date as conflicting duplicates of each other.** Rejected: it
  quarantines the correction, the opposite of its purpose.
- **Order revisions by arrival time.** Rejected (§2): copying a lake resets mtimes.
- **Keep the earlier file's rows when a correction arrives broken.** Rejected: silently building
  from a file the HRIS has withdrawn. Stopping and asking for a corrected revision is explicit.
- **Spark's CSV reader with `header=true`.** Rejected. It takes one header for all files, and the
  renamed day's differs. In PERMISSIVE mode it hides short and long rows. Reading text keeps
  `_source_line`, as stream silver does.
- **Fit CSV faults into the seven JSON codes** (a short row as MISSING_REQUIRED_FIELD, a conflict
  as INVALID_ENUM). Rejected: a reason code that names the wrong fault sends the person
  debugging it the wrong way.
- **Keep the raw line in quarantine, as stream silver does.** Rejected (§5).
- **Raise the driver heap instead of fixing the plan.** Rejected. Full has 14.3 M rows against
  dev's 1.1 M, and a setting that hides a plan problem at dev fails again at the next size. The
  causes were in the plan (parses per column, sorts per task), and the same plan runs on EMR.
- **Keep `from_csv` and switch off the optimizer's CSV pruning.** Rejected: a session-wide
  setting to work around one expression, and the parse still hides short and long rows.
- **Pick a winner among conflicting copies** (the last line, or the latest `job_effective_date`).
  Rejected: SPEC §9.2 says quarantine, and a guess would put a possibly wrong row into SCD2.

## Consequences
- **Amended by ADR-0024 (2026-11-30):** a bulk run no longer deletes the table, quarantine and
  records first. It fills a new version and publishes it when it finishes, so a failed run
  leaves the old version live.
- **Amended by ADR-0049 (2026-12-04):** an incremental run takes only the snapshot dates before
  its as-of, so a daily run on a backfilled lake reads its own day, not the whole window. A bulk
  run still reads every date.
- **T2.7 (SCD2):** reads one row per (date, employee) and `touched_partitions/<run>/hris.json`.
  A correction rewrites a date that may be weeks old, so the incremental SCD2 build must re-process
  from the earliest touched date, which §10.3 step 8's "re-process the last N days" has to cover.
- **T2.11 (DQ):**
  - S-HR-03 reads CONFLICTING_DUPLICATE from the quarantine.
  - S-HR-05 reads the record's `headers`.
  - X-01 reconciles `lines = written + collapsed + quarantined` per run.
  - S-HR-04 has to exclude quarantined employees (§6).
- **T2.13 (metrics):** headcount must handle §6.
- **T3.x (corrections):** the generator, or a drill, lands `_rN` files. Silver needs no change.
- **PII salt rotation** now rebuilds `--source hris` too (RUNBOOK).
- **Stream silver** gets the shuffle-free line numbering. It still caches its raw lines, the
  way the first version of this runner did, and it hasn't been run at dev or full. T2.15's
  `make pipeline PRESET=dev` is where to check it. `write_partitioned`'s new `tasks` option is
  there if its writes need it.
- **ADR-0019 §8** still describes what a line number is (its place in the file, from 1); only
  how `read_lines` computes it changed.

## References
- `docs/SPEC.md` §7.5, §8, §9.1, §9.2, §10.3, §12.2
- ADR-0005 (the export and its chaos), ADR-0019 (records, touched files, bulk), ADR-0022 (email
  hashing, the salt, per-file facts)
