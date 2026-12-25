# ADR-0066: The rest of the warehouse on Redshift, with the SQL Postgres runs

- **Status:** Accepted
- **Date:** 2026-12-24
- **Task:** T4.6c
- **Amends:** ADR-0062 decision 10 (its scope), ADR-0064 decision 2 (the steps the cloud's chain
  left out)

## Context
- **What was missing:** ADR-0062 loads gold and the load's own records. The DQ results, a run's
  summary, the metrics views, the warehouse gate (X-04) and the ground-truth check worked only on
  Postgres, so `cloud pipeline` stopped after the load and said what it left out.
- **The Data API** runs each call as a transaction of its own, at most 40 statements in a batch.
  Values go in as literals, and `literal` refuses a backslash or a control character, since
  Redshift's docs don't say how a string literal reads one. Numerics, dates and timestamps come
  back as text.
- **EMR's jobs can't reach Redshift.** They run outside the warehouse's VPC, which has no public
  endpoint, and the job role has no right to call the Data API.
- **A DQ result's sample is JSON,** quoted source values included, so backslashes are ordinary in it.

## Decision
1. **One set of SQL.** The ground-truth check, a run's DQ counts and the views in `sql/metrics/` are
   the files and constants Postgres runs. `warehouse.connect.Rows` is the interface: a query with
   `%s` placeholders in, tuples out. `connect.rows` answers from psycopg, `redshift_ops.rows` puts
   the arguments in as literals and asks the Data API. The callers convert what they read, so text
   numbers and dates compare equal.
2. **DQ results go through a file.** `cloud load` ends by copying every attempt the warehouse lacks,
   as the Postgres load does: one Parquet file at `loads/<run id>/dq_results.parquet`, then one
   COPY, which loads all of them or none. A sample is cut to 16,383 characters, what always fits
   `varchar(65535)`, which counts bytes; the lake keeps it whole.
3. **The views are replaced in one batch,** so a reader sees the old ones or the new. More than 40
   statements is an error before any view is touched; there are 30.
4. **The warehouse gate is counted here and judged on EMR.** `cloud submit dq --layer warehouse`
   counts the ten gold tables in one query, puts the counts in the job spec, and the job hands them
   to X-04 as `dq run` does locally. The spec is refused without them. Then the DQ results are
   copied into Redshift, whether the gate passed or blocked, since no load follows it. A copy that
   fails fails the step, with the results still in the lake.
5. **`hirestream cloud summary` publishes a run's summary,** in one batch, after copying the DQ
   attempts Redshift lacks. `cloud pipeline` ends with it whatever happened to the chain, as `run
   pipeline` does, except after Ctrl-C.
   - A run continued with `--from` publishes the whole run: the steps it skipped keep the state
     last published for them, or count as succeeded when nothing was, because a chain stops at its
     first failure. It started when it registered.
   - A run the register refuses publishes nothing and exits 1. `cloud pipeline` refuses such a run
     before its first step, so only a summary typed by hand gets there.
6. **`hirestream cloud metrics refresh` and `cloud metrics check-ground-truth`** are the other two
   commands, under `hirestream cloud` because they bill. The truth comes from the local lake, which
   generated the data. As locally, the check isn't a step of the chain.

## Alternatives considered
- **Let the EMR job ask Redshift itself.** A VPC connection for the application, or Data API rights
  for the job role and calls through the JVM's AWS SDK, to read ten numbers.
- **Judge X-04 on the laptop.** A second implementation of a check, whose result would need the
  gate's record and attempt written by other code.
- **INSERT the DQ results as literals.** It would mean rewriting backslashes in evidence, or trusting
  undocumented escaping.
- **Data API parameters.** They can't carry a null or an empty string (ADR-0062).
- **A Redshift copy of the views or the check.** Two versions of a metric are two answers; portable
  SQL was ADR-0034's reason to exist.
- **`run summary --target redshift`,** and the same for the others: a billable command outside
  `hirestream cloud`, against SPEC §16.

## Consequences
- A day on AWS now ends as a local one does: gate, views and summary, with the same tables to query.
- Each run has one more small EMR job, and wakes the workgroup again after it: about $0.05 a run
  (COST.md).
- The counts are taken a few minutes before they are judged. Nothing else loads in between: the
  register admits one run at a time.
- Tests run the batch and query text sent to Redshift on Postgres, and require the summary, the
  counts and the ground-truth checks to match what the Postgres code gives. That covers our SQL, not
  Redshift's dialect. T4.6d confirmed the rest on a workgroup, without a change: the views (a date
  minus a date as an integer, PERCENTILE_CONT, FULL JOIN), and the COPY of a Parquet file with null
  doubles and microsecond UTC timestamps into `ops.dq_results`.

## References
- [COPY from columnar data formats](https://docs.aws.amazon.com/redshift/latest/dg/copy-usage_notes-copy-from-columnar.html)
- [BatchExecuteStatement](https://docs.aws.amazon.com/redshift-data/latest/APIReference/API_BatchExecuteStatement.html)
- ADR-0030, ADR-0033, ADR-0034, ADR-0035, ADR-0048, ADR-0062, ADR-0064
