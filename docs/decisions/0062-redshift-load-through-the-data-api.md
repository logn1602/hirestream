# ADR-0062: Loading gold into Redshift Serverless through the Data API

- **Status:** Accepted
- **Date:** 2026-12-18
- **Task:** T4.4 (to be confirmed on Redshift in T4.4b)
- **Deviates from:** SPEC §11 (the Data API signs in with the namespace's managed admin secret,
  not as an IAM database user), SPEC §16 (the COPY role also reads `loads/`)

## Context
SPEC §11 gives the warehouse load's protocol: stage, upsert, verify against the Parquet, record,
analyze, "in one transaction where supported". Locally that is one psycopg transaction per table
(ADR-0032). On AWS the warehouse is Redshift Serverless in isolated subnets with no public
endpoint (HirestreamWarehouse), reached only through the Redshift Data API.

What the AWS docs say, read on 2026-12-18:

- `BatchExecuteStatement` runs up to 40 statements in order as one transaction: if one fails, all
  of them roll back. `ExecuteStatement` runs one. A statement is at most 200 KB.
- A Data API session (`SessionKeepAliveSeconds`) keeps a connection between calls, but the docs
  don't say that a transaction stays open across calls in it.
- A batch's parameters are shared by its statements, each must be used at least once, and a value
  has a minimum length of 1, so a parameter can't carry an empty string or a null.
- With IAM credentials on Serverless, a statement runs as the database user `IAM:<user>`, created
  at its first sign-in, with no rights on tables the admin made. With `SecretArn`, it runs as the
  secret's user.
- COPY from Parquet matches columns by position, and the table and the file must have the same
  number of columns. Spark keeps a partition column (`fct_jobboard_event.event_date_key`) in the
  folder names, not the files.
- MERGE has no `WHEN MATCHED AND`, no `WHEN NOT MATCHED BY SOURCE`, and no alias for the target.
  TRUNCATE commits, so it can't be part of a batch's transaction.
- `LEN` counts characters, trailing spaces included, as pyarrow's `utf8_length` does. `DATEDIFF`
  takes `microsecond` and returns BIGINT. `TIMESTAMPTZ ... AT TIME ZONE 'UTC'` is a TIMESTAMP.
  `SUM` of an integer is a BIGINT.
- A table made with `LIKE` takes its columns, nullability, distribution and BACKUP from the
  other table and can't set them itself.
- Not stated: whether a backslash escapes in a string literal, a bitwise `&`, an aggregate
  `FILTER`, and how COPY reads Parquet's INT64 microsecond timestamps into TIMESTAMPTZ. Gold's
  timestamps are written that way (`spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS`).
- CloudFormation has no attribute for the namespace's managed admin secret; `GetNamespace`
  returns its ARN.

## Decision
1. **The DDL** is in `sql/ddl/redshift/`, one file per schema group, applied in name order by
   every load, each statement idempotent. The gold tables have gold's columns in gold's order
   and nullability; strings are `varchar(256)` (Redshift makes TEXT that anyway, counted in
   bytes; the widest gold string at dev is 64 bytes, and COPY refuses a wider value rather than
   cutting it); timestamps are TIMESTAMPTZ; DISTSTYLE AUTO, no sort keys (the baseline SPEC asks
   for); primary keys on the grains, which Redshift doesn't enforce. Staging tables are `LIKE`
   gold's, except `staging.fct_jobboard_event`, which lists the files' columns. The ops tables
   are Postgres's with text as `varchar(256)` and JSON as `varchar(65535)`.
   `tests/unit/warehouse/test_redshift_ddl.py` holds them to gold's schemas and to the Postgres
   DDL.
2. **Sign-in** is the namespace's managed admin secret: `cloud load` reads its ARN with
   `GetNamespace` and passes it as `SecretArn`, with the workgroup and the database from
   HirestreamWarehouse's outputs. IAM still decides who may call the Data API and read the
   secret.
3. **Each table loads in two steps** (`hirestream.cloud.redshift_load`), after the plan from
   `ops.load_state` that the Postgres load makes (`load.plan`):
   - **Stage**, one batch: check that the files' columns are staging's, in order (from the
     footers gold's reader already reads); write a manifest of the files to load, with their
     sizes, to `s3://<lake>/loads/<run id>/<table>.manifest`; `DELETE FROM staging.<t>` and
     `COPY ... FORMAT AS PARQUET MANIFEST`. Then query staging's row count and every column's
     checksum and compare them with the Parquet's in Python.
   - **Publish**, one batch: the upsert; one `INSERT ... UNION ALL` into `ops.load_checks` of
     the table's rows and every loaded column's values and sum as Redshift finds them beside
     the Parquet's; `CALL ops.require_checks`, which raises on the first that differs and so
     rolls the whole batch back; `ops.load_state`; the audit row; staging emptied. Then
     `ANALYZE`.
   - A failure at either step leaves gold as it was, records an audit row of its own (`mismatch`
     when the table didn't match its Parquet, `failed` when a statement failed otherwise), and
     stops the load with exit 1.
4. **Upserts** by the Postgres load's strategies: a MERGE on the grain, which rewrites every
   matched row, then the keys staging lacks deleted; the changed dates of `fct_jobboard_event`
   deleted and inserted, `event_date_key` made from `event_ts_utc`'s UTC date as gold makes it;
   the tables gold rebuilds in full deleted and inserted. DELETE, never TRUNCATE.
5. **The checksum** is `gold_files.checksum`'s, in what Redshift documents: `len`, a
   non-negative `%` for a bigint's low 20 bits and a timestamp's low 30 bits of microseconds,
   `count(CASE WHEN ...)` for a boolean's trues, `DATEDIFF` for days and microseconds. A double's
   sum matches within the Postgres load's 1e-9, compared in SQL inside the publish step.
6. **Values go in as literals** (`redshift.literal`): quotes doubled, and a string holding a
   backslash or a control character refused rather than guessed at; free text such as an error
   message is made safe first (`redshift.plain`). The run id is limited to letters, digits and
   `._:-`.
7. **Manifests** live under `loads/` of the lake bucket. The COPY role may read `gold/*` and
   `loads/*`, and a lifecycle rule expires `loads/` after a day.
8. **Gold reaches S3** with `cloud upload --gold`: each table's live version, then the pointers,
   last. Gold is read on S3 by the same pyarrow code as locally, on `pyarrow.fs.S3FileSystem`
   with the session's short-lived credentials (`gold_files.FileSystemLake`).
9. **The admin secret goes with the stack.** Redshift makes it outside CloudFormation, and a
   deleted namespace's secret can wait out a recovery window. `make cloud-destroy` runs
   `infra/sweep-secrets.sh`, which deletes Redshift-owned secrets named `redshift!hirestream`
   without recovery once HirestreamWarehouse is gone, and `aws-status` lists secrets scheduled
   for deletion as left behind.
10. **Scope:** T4.4 loads gold, `ops.load_state` and `ops.load_audit`. The DDL has
    `ops.dq_results` and the run summary's tables; loading them, the metrics views and the
    warehouse gate on Redshift are T4.6's.

## Alternatives considered
- **IAM sign-in to the database.** The `IAM:<user>` user would need the admin to grant it every
  table and schema, from a session signed in as the admin anyway; the managed secret already
  exists, made by Redshift, and costs $0.40 a month, prorated.
- **A driver connection** (psycopg or JDBC) to the workgroup. It needs a route into the isolated
  subnets: a public endpoint, or a NAT or bastion that bills by the hour. SPEC §11 rules it out.
- **One transaction across calls in a Data API session.** The docs don't say a transaction
  survives between calls, and checking staging from Python needs a call in between. The publish
  batch checks inside its own transaction instead.
- **Checking from Python after publishing, rolling back by hand on a mismatch.** Gold would hold
  the wrong rows in between, and a failure in the rollback would leave them.
- **COPY straight into gold.** A mismatch would have to be undone; staging keeps gold untouched
  until the publish step commits.
- **Batch parameters instead of literals.** They can't carry `''`, which is the partition value
  of a table loaded whole, or NULL, and each must be used in the batch.
- **Redshift Spectrum or an external table over the Parquet.** A Glue catalog to keep and a
  per-scan charge, for a load that COPY does.

## Consequences
- T4.4b confirms on a workgroup what the docs leave open: COPY of INT64 timestamps into
  TIMESTAMPTZ (plain TIMESTAMP is the fallback), the procedure's `SELECT INTO` and `RAISE`
  inside a batch, MERGE naming its target by the table's name, `CREATE OR REPLACE PROCEDURE` and
  the DDL in one batch, the managed secret's name and whether its forced delete works. It loads
  one small table first.
- Two loads at once are not locked out as Postgres's `FOR UPDATE` does; Redshift's serializable
  isolation refuses the second writer's commit. One load runs at a time: the CLI, then Airflow
  in T4.6.
- MERGE rewrites every matched row of a dimension on every load that changes it. At dev size
  that is seconds, and Redshift vacuums in the background.
- A string wider than 256 bytes fails COPY loudly; widening a column is a DDL change and a full
  load.

## References
- Data API, BatchExecuteStatement:
  https://docs.aws.amazon.com/redshift-data/latest/APIReference/API_BatchExecuteStatement.html
- SqlParameter: https://docs.aws.amazon.com/redshift-data/latest/APIReference/API_SqlParameter.html
- COPY from columnar formats:
  https://docs.aws.amazon.com/redshift/latest/dg/copy-usage_notes-copy-from-columnar.html
- Manifests: https://docs.aws.amazon.com/redshift/latest/dg/loading-data-files-using-manifest.html
- MERGE: https://docs.aws.amazon.com/redshift/latest/dg/r_MERGE.html
- LEN: https://docs.aws.amazon.com/redshift/latest/dg/r_LEN.html
- DATEDIFF: https://docs.aws.amazon.com/redshift/latest/dg/r_DATEDIFF_function.html
- AT TIME ZONE: https://docs.aws.amazon.com/redshift/latest/dg/r_AT_TIME_ZONE.html
- CREATE TABLE: https://docs.aws.amazon.com/redshift/latest/dg/r_CREATE_TABLE_NEW.html
- Stored procedure transactions:
  https://docs.aws.amazon.com/redshift/latest/dg/stored-procedure-transaction-management.html
