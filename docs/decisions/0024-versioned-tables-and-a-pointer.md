# ADR-0024: Versioned silver tables, published by a pointer file

- **Status:** Accepted
- **Date:** 2026-11-30
- **Task:** T2.2 (with T2.4b and T2.5: every silver job's bulk mode)
- **Deviates from:** SPEC §8 and §9.1's paths. `silver/<table>/`, `quarantine/<source>/` and
  `state/bronze_manifest/<source>/` each hold version folders, and `state/current/<source>.json`
  names the live one. Formats, partitioning and §9.1's incremental writes are unchanged.

## Context
- **The problem:** a bulk run deleted the source's silver table, quarantine and manifest, then
  rebuilt them. A run that failed partway left no table, or half of one, until a rerun finished.
  ATS silver had the same gap on every rebuild: `write_table`'s overwrite deletes the old files
  as the write starts (ADR-0022).
- **What SPEC says about table format (checked 2026-11-30):**
  - Silver is "Parquet (snappy)", partitioned by date (§9.1), and gold is "Parquet in
    `gold/<table>/`" (§10.1).
  - The warehouse load reads gold's Parquet directly: a pyarrow scan locally, Redshift
    `COPY … FROM 's3://…' FORMAT AS PARQUET` in the cloud (§11, ADR-0003 G6). Both read every
    file under a prefix.
  - Iceberg appears only as a Phase 6 stretch goal, "Iceberg tables + Athena for the lake", one
    of "at most two, ask first" (§23). There is no table catalog anywhere in the spec.
- **S3:** ADR-0003 G2 already rules that nothing relies on rename-as-commit on S3, which has no
  atomic rename: "write to a staging prefix and then publish". A single PUT is atomic, and reads
  have been strongly consistent since 2020.
- **Iceberg, checked 2026-11-30:**
  - `emr-spark-8.1.0` ships Iceberg `1.11.0-amzn-0` (with Hadoop `3.4.2-amzn-3` and Spark
    `4.1.1-amzn-0`).
  - Iceberg 1.11.0 is the release that added Spark 4.1 support; 1.12.0 is the newest.
  - On S3, Iceberg's AWS docs steer away from a file-system catalog, which needs a lock to commit
    atomically there, toward the Glue catalog.

## Decision
1. **Versions.** A source's tables, quarantine and manifest records are one unit, versioned
   together, because only together are they consistent. Each version is a folder named after
   the run that started it:

   ```
   silver/scheduling_events/_v_<run_id>/event_date=…/part-….parquet
   quarantine/scheduling/_v_<run_id>/event_date=…/…
   state/bronze_manifest/scheduling/_v_<run_id>/<run_id>.json
   state/current/scheduling.json   {"source": …, "version": <run_id>, "previous": …}
   ```

   ATS's five tables share one pointer. Not versioned: bronze, `state/touched_partitions/`,
   `state/ats_watermarks/` and the salt registry.
2. **Which version a run writes** (`versions.target`):
   - a bulk run, every ATS rebuild, and a source's first run fill a new version, named after the
     run, emptied first in case a crashed attempt left it;
   - every other run writes into the live version, exactly as before.
3. **Publishing is the commit point of a new version.** The run writes its tables, then its
   record into the version's manifest, then replaces the pointer.
   - The local lake replaces it with a hidden temp file and one `os.replace`, an atomic rename.
     S3 uses a single PUT through S3A, which uploads on close (`Lake.replace_json`).
   - A run that fails before publishing leaves the old version live and whole. Its retry
     empties its own version and rebuilds it.
   - A run is finished only when the live version holds its record; a retry then does nothing.
4. **After publishing**, the version it replaced is kept for a rollback, and everything else
   under the roots goes (`versions.prune`): older versions, what crashed runs left, and tables
   written before this ADR.
5. **Readers resolve the live version and read its folder itself** (`versions.live_key`,
   `read_live`). The folder name starts with `_` and has no `=`, so both engines skip it when
   they scan a table's root, and an accidental read of the root finds nothing:
   - Spark hides names that start with `_` unless they contain `=`. It would read `_v=<id>` as a
     partition column and return every version's rows at once.
   - pyarrow skips any name that starts with `_` or `.`.
6. **One writer per source.** `publish` refuses if the live version is no longer the one live
   when the run started (`VersionConflictError`). That catches a second writer rather than
   locking it out, because the check and the replace are two steps. Airflow will run a source's
   jobs one at a time (T3.x).
7. **Tables from before this ADR** have no pointer. An incremental run refuses them
   (`UnversionedTablesError`): a new version would hold only its own 48 h window. A bulk run
   builds the first version and prunes the old layout. ATS rebuilds whenever there is no live
   version, so it needs nothing extra.

## Alternatives considered
- **Iceberg tables.** Rejected for now; it remains §23's stretch goal.
  - It would give atomic commits everywhere, incremental partition writes included, plus time
    travel and schema evolution.
  - It deviates from §9.1, §10.1 and §11. An Iceberg table's folder also holds data files that
    are no longer current, so §11's COPY and pyarrow scans would need redesigning.
  - It adds a dependency, `iceberg-spark-runtime-4.1_2.13:1.11.0`, fetched by every local
    session and CI.
  - On AWS it needs the Glue catalog, so CDK resources and IAM, while a local Hadoop catalog
    opens a parity gap. Snapshot expiry and orphan cleanup become jobs of their own.
  - `Lake`'s resolve and publish methods are the seam where it would plug in.
- **Swap folders by renaming.** Rejected: S3 has no atomic rename (G2), and a local swap takes
  two renames, with a moment when the table doesn't exist.
- **Build in a staging prefix, then copy into place.** Rejected: on S3 that copies the whole
  table, 1.3 GB for the job board at full, and the copy isn't atomic either.
- **One pointer per table.** Rejected: a source's table, quarantine and records must switch
  together, or an incremental run could read records that describe a different table.

## Results
Dev, seed 1602, Spark's default 1 GB heap, run on the lake #32 had left in the old layout:

| | written (= ground truth) | time (#32) | time | heap after a collection: any / mixed |
|---|--:|--:|--:|--:|
| scheduling | 57,301 | 24 s | 24 s | 829 / 439 MB |
| job board | 1,766,720 | 42 s | 43 s | 900 / 559 MB |
| HRIS | 1,128,099 | 24 s (T2.5) | 27 s | 908 / 593 MB |

- **Ground truth:** duplicates (`expected_duplicates`) and quarantine by reason equal the ground
  truth too, and no run had a full GC.
- **Migration:** each bulk published its version and pruned the old layout. The roots hold only
  `_v_<run_id>`.
- **Incremental:** a replay of dev's last 48 h wrote into the live version without publishing.
  Both stream tables kept the fingerprints they had in #30 and #32.
- **Tests:**
  - a publish that fails leaves the old version live, and the retry publishes;
  - pruning keeps two versions;
  - a conflicting publish is refused;
  - tables written before versioning are refused by an incremental run and replaced by a bulk
    one;
  - the first run and every bulk run publish;
  - ATS's crash case is now a failed publish: readers keep the old tables, and the retry
    rebuilds exactly what the crashed attempt built;
  - both engines skip `_v_` folders at a table's root, and a runner-written version reads
    through pyarrow at its own prefix.

## Consequences
- **Every reader resolves the live version first.** Gold (T2.6 onward), DQ (T2.11) and the
  warehouse load (T2.12) read through `versions`. The local load points pyarrow at the version's
  prefix, never at the table's root; `test_versions.py` pins that down. pyarrow is a dev
  dependency for that test, and T2.12 makes it a runtime one.
- **A bulk run briefly stores two versions,** and one stays as the previous. That is negligible
  at this scale, and it is what makes a rollback possible: point
  `state/current/<source>.json` back at `previous` (RUNBOOK).
- **Incremental partition writes are not atomic,** as before (dynamic partition overwrite,
  §9.1). Only a version's first publish is atomic.
- **T4.3:**
  - S3's publish (one PUT through S3A) is untested until the cloud runs.
  - Check whether S3A supports S3's conditional writes (`If-Match`, `If-None-Match`).
  - If it doesn't, publish the pointer through the AWS SDK. A PUT with `If-Match` on the
    pointer's ETag (`If-None-Match: *` for a source's first) makes publishing a real
    compare-and-swap instead of check-then-replace.
  - Answered in T4.3c: S3A 3.4.2 has both, and publishing uses them (ADR-0061).
- **Gold:** gold's tables (T2.6 onward) should be versioned the same way.

## References
- `docs/SPEC.md` §8, §9.1, §10.1, §11, §23; ADR-0003 G2 and G6; ADR-0019, ADR-0022, ADR-0023
- [emr-spark-8.1.0 release](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark810-release.html)
- [Apache Iceberg releases](https://iceberg.apache.org/releases/) and
  [Iceberg on AWS](https://iceberg.apache.org/docs/latest/aws/)
