# ADR-0061: Conditional writes on S3 for the version pointer and write-once state

- **Status:** Accepted
- **Date:** 2026-12-17
- **Task:** T4.3c (confirmed on EMR in T4.3d)

## Context
A versioned table goes live when its pointer, `state/current/<source>.json` (gold:
`state/current/gold/<table>.json`), names the new version (ADR-0024). Publishing reads the
pointer, refuses if it no longer names the version that was live when the run started, then
replaces it. On a local lake those are two steps with nothing between them but this process, and
Airflow runs a source's jobs one at a time. On S3, two writers could both pass the check and both
replace: the second would silently undo the first. ADR-0024 left T4.3 to find out whether S3A
can make the replace conditional, and ADR-0054 left the run register to "conditional writes"
once it lives in S3.

Write-once state (generator and silver manifests, DQ attempt records, ATS watermark records) goes
through `Lake.write_new_text`, which on S3 checked that the key was absent and then wrote it:
the same race.

T4.3b found Hadoop 3.4.2-amzn-3 on `emr-spark-8.1.0`. Read from Hadoop's `rel/release-3.4.2`
source on 2026-12-17 (HADOOP-19256):

- `FileSystem.createFile(path)` takes two mandatory options:
  - `fs.option.create.conditional.overwrite` (boolean) sends `If-None-Match: *`;
  - `fs.option.create.conditional.overwrite.etag` (string) sends `If-Match: <etag>`.
- Both need `fs.s3a.create.conditional.enabled`, true by default; when it is false, S3A refuses the
  create with "Conditional Writes Unavailable" instead of writing unconditionally.
- S3 answers a failed precondition with 412, which S3A raises as
  `org.apache.hadoop.fs.s3a.RemoteFileChangedException` when the stream closes (the PUT happens
  then). A concurrent conditional write gets 409 `ConditionalRequestConflict`, raised as a bad
  request.
- `S3AFileStatus` carries the object's ETag (`EtagSource.getEtag()`); multipart completes carry
  the headers too.

## Decision
1. **Publishing is a compare-and-swap on S3.** `versions.publish` reads the pointer with its ETag
   (`Lake.read_json_tagged`), checks the version as before, and replaces it with
   `Lake.swap_json`: `If-Match` on that ETag, or `If-None-Match: *` when there was no pointer. A
   refusal (412 or 409) raises `PreconditionFailed`, which publish reports as a
   `VersionConflictError`: another run published while this one did. The run's version stays
   unpublished, as when the check refuses it.
2. **The ETag is read before the content.** If the object changes between the two reads, the
   ETag is older than the content, so the replace is refused: never a replace of content this
   run hasn't seen.
3. **Write-once state is one PUT with `If-None-Match: *`** on S3, so S3 refuses a key that exists.
   A refusal is `FileExistsError`, as before. No HEAD or LIST first.
4. **A local lake is unchanged:** one writer per source, a temp file renamed into place for
   write-once state (Hadoop's rename never replaces), and an unconditional replace of the pointer.
   Hadoop's local file system offers neither option.
5. **A storage check job proves it on the real store.** `hirestream cloud submit check` runs
   `jobs.storage_check` on EMR, writing only under `state/checks/<run id>/` and deleting it
   afterwards. It names the file system and whether it offers conditional creates, then checks that
   a second create of a key is refused and a replace of what was read goes through; on S3 also
   that a replace of what changed since it was read is refused, and a first publish onto an
   existing pointer is refused. It exits 1 on any failure. The unit tests run it on a fake store
   that honors the conditions and on one that ignores them, which fails three of the four.
6. **The run register stays local until T4.6.** `chain_runs.py` writes plain files without Spark
   (ADR-0054) and refuses a lake that isn't local; nothing registers runs in S3 yet. T4.6 decides
   where the register lives when the chain runs against the S3 lake, with these same conditions
   (ADR-0064: in the lake bucket, written from the laptop).

## Alternatives considered
- **The JVM's AWS SDK S3 client** with `ifMatch` and `ifNoneMatch`: works on any Hadoop, but a
  second client, with its own credentials and retries, beside S3A for the same bucket. S3A 3.4.2
  has the options, so it isn't needed.
- **boto3 on the driver:** EMR's Python has no boto3 (ADR-0018).
- **A lock (DynamoDB, or a lock object):** a new service and a lease to expire, for what one
  conditional PUT does.
- **Keeping check-then-replace and relying on Airflow's one-at-a-time:** true today, but a manual
  `cloud submit` beside a scheduled run would break it silently.

## Consequences
- Two publishes of one source racing on S3: one wins, the other fails with
  `VersionConflictError` and leaves its version for the next prune. Nothing is lost.
- A store that ignored the headers would leave publishing check-then-replace. The storage check
  is the session's first job, so a session learns it before any table is published.
- Moving off S3A 3.4 (an EMR release with an older Hadoop) would fail conditional creates loudly:
  the options are mandatory (`must`), not hints.
- Confirmed on EMR in T4.3d (2026-12-18), below.

## Amendment: confirmed on EMR (T4.3d, 2026-12-18)
- **The storage check passed on the lake bucket,** once on standard capacity and once with Flex
  executors. S3A reported conditional creates offered (`hasPathCapability`). S3 refused the three
  writes it should, and each refusal surfaced when the stream closed, as the source says.
- **What S3A logs at a refused write:** two WARN lines, "Transfer failure of block" from
  `S3ABlockOutputStream` and "Closing output stream statistics while data is still marked as
  pending upload" from `S3AInstrumentation`, with the stream's statistics
  (`object_put_request.failures`). They are expected and mean nothing else went wrong.
- **A real job replaced a live pointer:** the dev chain built ATS silver, and later the same day
  ATS silver was rebuilt in bulk under a new run id. Its publish replaced the pointer with
  `If-Match` on the ETag it read, and the new version went live with the same row counts.

## References
- [HADOOP-19256: S3A conditional writes](https://issues.apache.org/jira/browse/HADOOP-19256)
- [Amazon S3: conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)
- [Hadoop 3.4.2: the `createFile()` option names (`Options.CreateFileOptionKeys`)](https://github.com/apache/hadoop/blob/rel/release-3.4.2/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/fs/Options.java)
- [Hadoop 3.4.2: S3A's `CreateFileBuilder`](https://github.com/apache/hadoop/blob/rel/release-3.4.2/hadoop-tools/hadoop-aws/src/main/java/org/apache/hadoop/fs/s3a/impl/CreateFileBuilder.java)
- ADR-0018, ADR-0024, ADR-0054, ADR-0060
