# ADR-0019: Stream silver: rules from the contracts, one reason per line, and the bronze manifest

- **Status:** Accepted
- **Date:** 2026-11-02
- **Task:** T2.2 (T2.2a: the scheduling transform; T2.2b: the manifest and incremental runs)
- **Deviates from:** SPEC §9.1's touched-partitions path. It becomes one file per source inside a
  run directory (§9). Everything else fills in what §8, §9.1 and ADR-0014 §5 leave open.

## Context
The spec and earlier ADRs fix most of silver:
- **SPEC §9.1:** the rules.
  - Read lines as text and detect malformed JSON explicitly.
  - Parse against the contract, with ANSI mode on and `try_*` parsing.
  - Quarantine with seven reason codes.
  - Dedupe on `event_id`, keeping the earliest `_arrival_ts`, tie-broken on `_source_file`.
  - Read naive starts in their zone, with a DST policy.
  - Unify v1 and v2.
- **SPEC §9.2:** the table's columns.
- **ADR-0014 §5:** the order of five of the seven codes, and the quarantine set: the envelope and
  the entity key.
- **ADR-0011:** the producer versions and the naive-start bug.
- **ADR-0012:** duplicates, per-copy malformation, and each object's mtime as its arrival time.
- **ADR-0015:** expected quarantine counts per reason.

What they leave open:
- **The other two codes:** where `UNPARSEABLE_TIMESTAMP` and `OUT_OF_RANGE_TIMESTAMP` sit in the
  order, and what they mean.
- **Non-key fields:** what happens to one that is missing or has the wrong type.
- **Unknown dates:** which quarantine partition holds a line without a usable `event_ts`.
- **Ties:** how to order copies of an event that share an object.
- **State:** the layout of the manifest and touched-partitions files, what bulk mode does, and how a
  retried run behaves.

Probing Spark 4.1.1 on 2026-11-02 found the following:

| Question | Result | Consequence |
|---|---|---|
| Invalid JSON | `try_parse_json` returns null for it, and for duplicate keys | Both are MALFORMED_JSON |
| Valid JSON that isn't an object | `null`, `[1]` and `"x"` parse | Silver needs its own object check |
| DST | `to_utc_timestamp` uses java.time: a gap moves later, an overlap takes the earlier offset | That is §9.1's policy exactly |
| An unknown zone | `to_utc_timestamp` throws `INVALID_TIMEZONE` | One bad zone would fail the whole job |
| Format strictness | `try_to_timestamp` with `ss.SSS'Z'` rejects a missing fraction and invalid dates, without throwing | Contract formats can be enforced |
| Same-partition rewrite | Reading partitions and dynamically overwriting them in one job works | The merge needs no staging copy |

## Decision

### 1. Two PRs
- **T2.2a:** the transform, a pure function of a batch of lines and the run.
- **T2.2b:** the manifest, incremental and bulk runs, the writes, and `hirestream run silver`.

### 2. The rules come from the contracts
- **`SourceRules`:** flattens a source's JSON Schemas into one rule per field and contract
  (`event_type`, version): path, Spark type, nullability, enum or const.
  - JSON `integer` becomes `bigint`.
  - A field with two types across contracts fails at load.
- **Enums per contract:** they are kept per contract because they differ. `position_filled` is a
  reason to cancel but not to reschedule.
- **Column mapping:** renames, the v1 wrap and the `_utc` columns are silver's own code. A test
  requires every contract field to map to a column (only `source` is checked and not stored).

### 3. One reason per line
- **How:** every rule is checked on every line, and the first failure in `PRECEDENCE` wins.

  | Order | Code | Fails when |
  |---|---|---|
  | 1 | `MALFORMED_JSON` | not JSON, duplicate keys, or not an object |
  | 2 | `MISSING_REQUIRED_FIELD` | an envelope field (`event_id`, `event_type`, `source`, `producer_version`, `event_ts`, `sent_ts`) or `payload.interview_id` is missing, null, or can't be cast |
  | 3 | `INVALID_ENUM` | the event type, the source, or a payload enum is outside its contract |
  | 4 | `UNKNOWN_SCHEMA_VERSION` | no contract for (`event_type`, `schema_version`), including a missing version |
  | 5 | `UNPARSEABLE_TIMESTAMP` | a present time is not in its contract format |
  | 6 | `UNRESOLVABLE_TIMEZONE` | a naive start has no zone, or one the JVM doesn't know |
  | 7 | `OUT_OF_RANGE_TIMESTAMP` | `event_ts` is more than 1 h after its object arrived |

- **Placement of the two open codes:**
  - A time that can't be parsed comes before a zone that can't be found: the zone only matters
    once the time parses.
  - The plausibility check comes last, because it needs everything else to parse.
- **What out of range means:** an event can't be delivered before it happens; 1 h allows for clock
  skew. Ranges that depend on the simulation window stay in DQ (S-SCH-04). The generator never
  produces this, so it is zero by construction, as ADR-0015 expects.
- **Payload fields are read only for the contracts that define them,** so a stray field from
  another event type is drift and is ignored (ADR-0014 §5).
- **Lines with several faults:** silver checks every rule at once. The jsonschema-based reference
  classifier stops early in places (an unknown event type hides everything else), so it can pick a
  different, still valid code. Chaos breaks one thing per line, and the tiny reconciliation requires
  agreement on every generated line.

### 4. What silver keeps
- **Non-key fields:** a field outside the quarantine set that is missing or can't be cast arrives as
  null (ADR-0014 §5), and DQ owns it. Enums and times still quarantine, because they have codes.
- **Casts:** values are cast to the contract's type with Spark's ANSI rules, so `"45"` reads as 45
  and `45.5` as 45. The jsonschema reference keeps wrongly typed values too, so the two agree.

### 5. Time
- **UTC fields** (`event_ts`, `sent_ts`, `actual_*`): `yyyy-MM-dd'T'HH:mm:ss.SSS'Z'`, exactly as the
  contracts say.
- **Starts:**
  - With an offset, it is used as given (`XXX`; `Z` is accepted).
  - Naive (the 1.3.0 build), it is read in `payload.timezone` with `to_utc_timestamp`, and
    `start_tz_inferred` is set. A start is detected as naive by its format, never by producer
    version.
- **Zones:** checked against the JVM's region ids first, fetched in one py4j call, so an unknown
  zone quarantines one line instead of failing the job.
- **`event_date`:** the UTC date of `event_ts`.

### 6. Unification
- **`interviewer_ids`:** v1 scheduled events wrap their one `interviewer_id`, and v2 lists its
  panel.
- **`interviewer_id`:** only feedback events fill it.
- **`interview_format`:** null for v1.
- **Also stored:** `sent_ts`, for delivery lag.
- **Schema:** `SCHEDULING_EVENTS_SCHEMA` fixes the column order and types.

### 7. Duplicates
- **Within a batch:** the earliest copy wins, ordered by (`_arrival_ts`, `_source_file`,
  `_source_line`).
- **Across batches (T2.2b):** the spec's anti-join applies: a row already in silver wins. Objects
  arrive, and are processed, in mtime order, so the first copy processed is the earliest one, and
  incremental runs agree with a bulk run. T2.2b tests this.

### 8. Lineage gains `_source_line`
- **What:** `Lake.read_lines` numbers each line within its object, from 1. The order is the read
  order inside each split, sorted by split start, so it stays correct for an uncompressed file
  Spark splits.
- **Why:** it completes the tie-break, and it identifies a quarantined line, so a retried run can't
  quarantine it twice.

### 9. Quarantine and state (T2.2b)
- **Quarantine:** `quarantine/<source>/event_date=…/` with `raw_line, reason_code, reason_detail,
  _source_file, _source_line, _arrival_ts, _run_id`. A line whose `event_ts` can't be read goes in
  the null partition; silver doesn't invent a date for it.
- **Manifest:** write-once `state/bronze_manifest/<source>/<run_id>.json`. It lists the objects the
  run processed (key, size, mtime), its counts and its touched partitions. It is written after the
  tables, so it is the run's commit point. A run whose manifest exists does nothing when retried.
- **Touched partitions:** `state/touched_partitions/<run_id>/<source>.json`, so two silver jobs in
  one pipeline run never write the same write-once file. The content is §9.1's: the source and the
  `event_date`s it rewrote.
  - It records the event dates of the batch's deduplicated rows, even where every row turned out to
    be a duplicate.
  - Reporting too many partitions only costs gold a rebuild; reporting too few would lose a change.
  - The file is written from the committed record, after the commit, and a skipped retry writes it
    again if it is missing. A crash before the commit leaves neither, so the retry reprocesses its
    objects and writes both. That stays consistent even if new objects arrived in between,
    because the retry's batch includes the crashed attempt's.
- **Incremental mode:** lists the trailing 48 h of hour prefixes before the run's logical time and
  skips objects already in the manifest.
- **Bulk mode:** rebuilds the source. It deletes the source's silver table, quarantine and manifest,
  then processes all of its bronze. That is what is needed after `make generate` replaces bronze.
  (ADR-0024 replaced the delete: a bulk run fills a new version and publishes it when it
  finishes, so a failed run leaves the old tables live.)

## Results (T2.2a, tiny)
- **Lines:** 4,624 bronze scheduling lines in 1,378 objects became 4,541 events, the ground truth's
  `expected_silver_events`.
- **Quarantine:** 9 lines, exactly the ground truth's counts per reason: 4 unresolvable time zones,
  2 malformed, 2 missing fields, 1 invalid enum.
- **Reference agreement:** every line's code equals the jsonschema reference classifier's.
- **Columns:** every column of every event equals plain Python's reading of the raw line.
- **Naive starts:** 262 resolved and flagged, the 266 naive starts minus the 4 without a zone.
- **Panels:** 185, from v2's 1,265 interviewer ids over 1,080 scheduled events.

## Results (T2.2b, tiny)
- **CLI:** `hirestream run silver --source scheduling --mode bulk` over tiny's bronze took 46 s,
  including the JVM's start.
  - It wrote 4,541 rows, dropped 74 duplicates and quarantined 9 lines, so lines = written +
    duplicates + quarantined (4,624).
  - It touched 86 `event_date` partitions.
- **Retries:** the same run id again was a no-op (8 s). An incremental run after it found nothing new
  (20 s).
- **The runner's tests on hand-made bronze:**
  - three hourly incremental runs, with a late object delivered into a past hour, produce exactly
    the silver and quarantine of one bulk run over the same objects (content fingerprints);
  - a run replayed after a crash before its commit adds nothing twice and reports the same touched
    partitions;
  - a finished run is skipped;
  - bulk rebuilds from what bronze holds now;
  - a rewritten object stops incremental runs.
- **Listing:** `binaryFile` lists tiny's 1,378 objects in about 1 s, where py4j took 11–78 s, and
  passes the hidden-file tests unchanged. Empty files are never listed: Spark makes no split for a
  zero-byte file, and such a file holds no lines anyway.
- **A gotcha:** `spark.read.option("wholetext", "true").text(...)` reads line by line, because
  `text()` passes its own `wholetext=False` over the option. It has to be `text(paths,
  wholetext=True)`.

## Alternatives considered
- **`from_json` with a struct schema.** Rejected. Detecting a type mismatch depends on its
  partial-results behaviour, and it can't tell "not an object" from "an empty object". VARIANT
  parses once and extracts each field with `try_variant_get`.
- **Hard-coding enums and types in silver.** Rejected. SPEC §7 makes the contracts the source, and
  copies drift.
- **Stopping at the first failed check,** as the reference does. Rejected. Order would then depend
  on how the code is written. Checking everything and choosing by an explicit precedence makes the
  order a reviewable constant.
- **Quarantining every contract violation,** including non-key fields. Rejected by ADR-0014 §5:
  COE-001 needs the renamed `req_id` to reach silver as null.
- **Partitioning quarantine by arrival date.** Rejected. §9.1 names `event_date`, and a null
  partition is honest about the lines that have none.
- **One `<run_id>.json` for touched partitions.** Rejected. Parallel silver jobs would have to
  read, modify and write one write-once file.
- **Union-and-rededupe across batches** (the earliest copy wins globally). Rejected. It equals the
  anti-join whenever objects are processed in arrival order, which they are, and it would rewrite
  existing rows' lineage on retries.
- **Bulk mode as "process everything, merge as usual".** Rejected. After bronze is regenerated, old
  silver rows and manifest entries describe objects that no longer exist.

## Consequences
- **Amended by ADR-0065 (2026-12-24):** an incremental run's listing window can end at the time a
  day's lines arrived instead of its as-of, for a simulated day that went through Kinesis.
- **T2.3:** the job board reuses `SourceRules`, `stream.py` and the quarantine shape, adding its
  `context` fields and epoch-millisecond `event_ts`.
- **T2.2b:** adds the manifest, the writes, the CLI, crash-retry and incremental-vs-bulk tests, and
  the listing fix below.
- **T2.11:** X-01 reconciles each run's manifest counts (lines = kept + quarantined + duplicates).
  S-SCH-02 reads the quarantine by `_run_id`.
- **T4.3:** `contracts/` must ship with the job, as ADR-0014 already says.
- **Known cost:** Spark spends about 11 ms per small gzip object on this VM, so reading tiny's 1,378
  objects takes about 15 s. Firehose writes far fewer, larger objects.
- **Found while planning T2.2b, fixed in it:** `Lake.list_files` made about six py4j calls per
  file, which took 11–78 s for 1,378 files here. It now lists through Spark's `binaryFile` source,
  in about 1 s and without reading contents.
- **T3.2/T3.3:** Airflow passes `--run-id` and `--as-of`. A retried task reuses its run id, so it
  either does nothing or completes the crashed attempt.

## Amendment (2026-11-30): runs within Spark's default 1 GB heap
How a run executes changed; what it writes did not. The bulk and incremental runs above still
produce the same tables, and the runner's tests check that.

### Problem
The first runs above tiny, in bulk on Spark's default 1 GB local heap (seed 1602, main at
`726d13f`), mostly ran out of memory:

| | dev | full |
|---|---|---|
| scheduling | finished, 35 s | out of memory after 67 s |
| job board | out of memory after 92 s | out of memory after 30 s |

- **Where:** the job board's dev stack ends in `UnsafeSorterSpillReader.<init>` under
  `WindowGroupLimitExec`: the dedup window's sort, opening its spill files to merge them.
  Scheduling's full stack ends in `columnar.STRING.extract`, reading the cache.
- **Why:** the runner cached the raw lines, the rows and the rejects (`MEMORY_AND_DISK`) so that
  each was computed once for its ten or so actions. The cached blocks took the heap the dedup
  sorts needed. The window's shuffle had the session's 8 partitions, so 8 sorts held a whole
  batch between them, spilled into many files, and merging those allocates a 1 MB read buffer
  per file that Spark's memory manager doesn't count. ADR-0023 found the same at HRIS dev.

### Decision
1. **Nothing is cached.** Each job reads the batch's bronze again.
2. **Bulk writes directly.** The tables were just deleted, so the anti-join has nothing to merge
   against: the rows go straight into silver and the rejected lines straight into quarantine, in
   two jobs that each read bronze once. Through the merge, uncached, it would be six.
3. **Counts are observed metrics** of jobs that run anyway (`stream_silver._counts`).
   - The line count is observed on the rows' first job; written rows, touched dates
     (`collect_set`) and counts per reason are observed at the writes, in the write's own tasks,
     which Spark applies once per successful task. Duplicates are still lines - written -
     quarantined.
   - **Known limit:** the line count is observed before a shuffle, so a re-run map stage would
     count its lines again. Local runs don't re-run stages; on EMR an executor lost mid-job could
     (T4.3).
4. **The dedup window gets an explicit exchange,** `repartition(n, event_id)`, with
   n = max(cores, ⌈bronze bytes / 2 MiB⌉), and only the table's columns enter it (the raw line is
   dropped first). The bulk silver write uses n tasks too. Measured on 10 cores:

   | | bronze (gzip) | lines | gzip bytes a line | n | lines a task |
   |---|--:|--:|--:|--:|--:|
   | scheduling, dev | 6,965,142 | 58,211 | 119.7 | 10 (cores) | 5,821 |
   | scheduling, full | 66,077,217 | 780,880 | 84.6 | 32 | 24,402 |
   | job board, dev | 112,982,733 | 1,795,141 | 62.9 | 54 | 33,243 |
   | job board, full | 1,416,984,611 | 22,507,977 | 63.0 | 676 | 33,296 |

   The job board's lines compress the same at both sizes, so a task sorts about 33,000 rows at
   either. Scheduling's objects are small (7 lines each at dev), so they compress worse, and the
   same rule gives it smaller tasks, never larger ones.
5. **The incremental merge plans without constraint propagation**
   (`spark.sql.constraintPropagation.enabled=false`, for the merge's jobs only).
   - Uncached, the merge's union of a partition's rows with the batch's new rows plans through
     the classification's dozens of aliased checks. Inferring constraints across that union grew
     without bound: it ran a 4 GB heap out of memory on a four-line batch. With the flag off,
     the same run took 10 s, 1.5 s of it in the optimizer.
   - The flag only stops the optimizer from adding filters it would have inferred, so results
     can't change. Bulk has no union and plans in 0.7 s with it on.

### Results
Bulk, Spark's default 1 GB heap, seed 1602, on a 10-core Mac. Written and quarantined equal the
ground truth (`expected_silver_events`, `expected_quarantine`) in every row. Heap is in use after
a collection, the highest after any and after a mixed one; the second is the nearer to live data.

| | lines | written | quarantined | duplicates | n | time | heap: any | heap: mixed | full GCs |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| scheduling, dev | 58,211 | 57,301 | 77 | 833 | 10 | 30 s | 870 MB | 329 MB | 0 |
| scheduling, full | 780,880 | 768,413 | 954 | 11,513 | 32 | 151 s | 988 MB | 517 MB | 0 |
| job board, dev | 1,795,141 | 1,766,720 | 1,772 | 26,649 | 54 | 221 s | 915 MB | 578 MB | 0 |
| job board, full | 22,507,977 | 22,153,165 | 22,767 | 332,045 | 676 | 5,389 s | 918 MB | 827 MB | 1 |

- **The one full collection,** in the job board's full run, left 173 MB in use: the heap was
  full of garbage, not of live data.
- **Duplicates** are lines - written - quarantined, and equal the ground truth's
  `expected_duplicates` in every row (ADR-0015 §8, version 2). Version 1 had only
  `duplicates`, which also counts a copy silver quarantines: 1, 30, 60 and 687 lines here.
- **The merge at size:** after the dev bulk runs, an incremental replay of the last 48 h with the
  bulk record removed (as after a crash) wrote nothing, counted every line as a duplicate or a
  reject, and left both tables' fingerprints unchanged: scheduling's 27 objects in 6.7 s, the job
  board's 48 in 8.4 s.

### Alternatives considered
- **Raise `driver_memory`.** Rejected, as in ADR-0023: it hides the plan's problem until the next
  size up, and EMR's executors are bounded too.
- **Cache on disk only, or checkpoint.** Rejected. It keeps every line off the heap, but it is
  still a copy of the whole batch, and bulk would still pay the merge's six actions. Writing
  directly is less work and less code.
- **Let adaptive execution size the shuffle.** Rejected. It coalesces toward 64 MB of shuffle
  data a partition, which is what starved the sorts. An explicit count is never coalesced.
- **Turn constraint propagation off for the whole session.** Rejected: only the merge needs it,
  and other jobs keep the filters it infers.

### Consequences
- **Two writers:** bulk and incremental now run different code. The runner's history test
  records which writer each run used and checks that incremental runs equal one bulk run, which
  is what keeps them from drifting.
- **The CLI prints n:** `dedup: 676 partitions for 1,351.3 MiB of bronze`.
- **Known cost, resolved the same day:** the job board took 221 s at dev and 90 min at full,
  because the JSON parse was substituted into its filters 133 times. The next amendment has the
  cause and the fix. The first version of this bullet said filter pushdown was not the cause:
  that experiment excluded only `PushDownPredicates`, and Spark also runs
  `PushPredicateThroughNonJoin` on its own, which did the same.

## Amendment (2026-11-30): each line is parsed once
### Problem
After the first amendment, the job board took 221 s at dev and 5,389 s (90 min) at full. Spark's
event log put nearly all of it in the classification stages, at 480 to 700 µs of CPU a line, and
the optimized filters that keep and reject lines each held the JSON parse 133 times.

### Diagnosis
Optimizer rules excluded one set at a time (`spark.sql.optimizer.excludedRules`), counting the
parse in the job board's optimized plans:

| excluded | parse copies (in the filters) |
|---|--:|
| nothing | 134 (133) |
| `CollapseProject` | 134 (133) |
| `PushDownPredicates` | 134 (133) |
| `PushPredicateThroughNonJoin` | 134 (133) |
| `InferFiltersFromConstraints` | 134 (133) |
| `ColumnPruning` | 134 (133) |
| `PushDownPredicates` and `PushPredicateThroughNonJoin` | 1 (0) |

- **Filter pushdown:** pushing a filter through a projection replaces each alias it reads with
  the alias's definition. The filters read `reason_code`, whose checks read dozens of fields, each
  an extraction from the parsed line, so the parse was copied into the filter once per reference.
  Spark has no cost check on that substitution, and its generated filter code ran every copy.
- **Why one exclusion changed nothing:** `PushDownPredicates` includes `PushPredicateThroughNonJoin`,
  and Spark also runs that one on its own in another batch, so either does the substitution
  when the other is excluded. Spark's plan change log, with `spark.sql.debug.maxToStringFields`
  raised so it doesn't truncate, names `PushDownPredicates` first and then, with it excluded,
  `PushPredicateThroughNonJoin`.
- **The cost:** with both excluded, the job board's dev bulk took 37 s instead of 221 s.

### Decision
Each source's `build` counts its classified lines with an observed metric (`stream.counted`)
between the classification and the filters that keep and reject lines.
- Spark never pushes a filter below observed metrics, because that would change them. The
  filters stay above the classification and test its computed `reason_code`, and the parse runs
  once a line.
- The count is the run's line count, which the runner already needed. It used to be observed on
  the raw lines, with the frames built twice so that only the rows' jobs carried it; `build` now
  returns it with the frames (`stream.Built`).
- A test counts the parse in both optimized plans of both sources and expects one. With the old
  plan it finds 214 in scheduling's and 134 in the job board's.

### Results
Bulk, seed 1602, 10-core Mac, Spark's default 1 GB heap, Spark's event log on. Lines, written,
duplicates and quarantined by reason all equal the ground truth (`expected_silver_events`,
`expected_duplicates`, `expected_quarantine`, ADR-0015 §8) in every row. Heap is as in the first
amendment.

| | n | time (first amendment) | time | heap: any | heap: mixed | full GCs |
|---|--:|--:|--:|--:|--:|--:|
| scheduling, dev | 10 | 30 s | 24 s | 744 MB | 247 MB | 0 |
| scheduling, full | 32 | 151 s | 42 s | 887 MB | 451 MB | 0 |
| job board, dev | 54 | 221 s | 42 s | 903 MB | 529 MB | 0 |
| job board, full | 676 | 5,389 s | 221 s | 919 MB | 734 MB | 0 |

- **Same output:** the dev tables' content fingerprints equal those of the first amendment's
  runs.
- **The merge at size:** the incremental replay of dev's last 48 h again wrote nothing and left
  both tables unchanged, in 6.5 s and 7.5 s.

### Alternatives considered
- **Exclude both pushdown rules in the runner's jobs.** Rejected. It is a setting, not a property
  of the plan: code that builds the frames outside the runner gets the copies back, and so would a
  Spark release that moves the substitution into another rule.
- **Keep the filters above the dedup window, as ADR-0023 did.** Rejected. It works for the rows,
  but the rejects don't pass through that window, and routing them through it would shuffle every
  raw line (about 13 GB at full) to keep 22,767 of them.

## References
- `docs/SPEC.md` §7, §8, §9.1, §9.2, §12.2, §20
- ADR-0011, ADR-0012, ADR-0014 §5, ADR-0015, ADR-0018, ADR-0023
- Spark 4.1 SQL functions: `try_parse_json`, `try_variant_get`, `try_to_timestamp`,
  `to_utc_timestamp`
