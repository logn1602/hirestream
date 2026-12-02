# ADR-0030: The data quality framework: checks, gates, results and alerts

- **Status:** Accepted
- **Date:** 2026-12-02
- **Task:** T2.11 (T2.11a)

## Context
- **What SPEC fixes:**
  - §12.1: checks are declared in `config/dq/checks.yaml`, with eleven types. Results go to
    `ops/dq_results` in a fixed schema, with up to 20 violating rows as JSON. A failing blocking
    check fails its gate, so what comes after doesn't run. Alerts go to the console always, Slack
    if configured, and SNS in the cloud. Each carries the check id, the table, the observed value
    against the threshold, the run id and a RUNBOOK anchor.
  - §12.2: the catalog, 34 ids, with each one's severity and whether it blocks.
  - §15: the daily DAG's gates, `dq_silver`, `dq_gold` and `dq_warehouse`. §5.3: `hirestream dq
    run --layer {silver,gold,warehouse} --run-id ...`.
- **What constrains it:**
  - `src/hirestream/dq` is Spark code: the standard library and pyspark only (ADR-0018). PyYAML
    and boto3 can't be imported there.
  - Tables are versioned: a reader goes through the source's pointer, never a table's root
    (ADR-0024).
  - Gold's build already refuses to publish some broken facts: duplicate keys, two rows per
    application or per interview and interviewer, negative feedback latency (ADR-0025 to 0029).
- **What the data does:** at dev the job board has a median 4,831 events a day. It has a weekly
  cycle (Saturday weighs 0.55 against Monday's 1.15) and a few very popular requisitions
  (ADR-0006), so one day can be 60% above its weekday's median. That matters for the volume check
  (decision 7).

## Decision
1. **Where the pieces live.**
   - The engine is Spark code in `src/hirestream/dq`: `spec.py` (a check and its result),
     `checks.py` (the types), `tables.py` (the tables a check may name, each read through its
     live version) and `runner.py` (a gate's run).
   - `hirestream.config.load_dq_checks` reads the YAML. `hirestream.alerts` sends alerts.
     `hirestream dq run` joins them.
2. **A check** has an id, a layer (its gate: silver, gold or warehouse), a table, a type, the
   type's params, a severity, whether it blocks, and a description.
   - One id may cover several tables: S-ATS-01 is declared once for each of the five ATS
     tables. An (id, table) pair is declared once, since a result is named by both.
   - A check is validated when the YAML loads: its type's required params are there, no param is
     unknown, thresholds are numbers in order, every table exists, and a warn-severity check
     doesn't block. A bad catalog stops the command before Spark starts.
3. **Thresholds.**
   - `fail`, and optionally `warn`, are the largest observed value that still passes; for
     `row_count_min`, the smallest. Equal to the threshold is a pass.
   - A counting check without them fails on its first violation.
   - Severity `warn` turns a failure into a warning. The result records the failing threshold.
4. **The types,** each measuring one number:

   | Type | Observed value |
   |---|---|
   | `not_null`, `unique`, `accepted_values`, `referential` | violating rows; `unique` counts the extra copies, a null reference isn't an orphan, nulls are accepted unless `allow_null: false` |
   | `expression` | rows a SQL condition selects; `among` limits the rows a rate is out of |
   | `cross_source` | rows a SQL query returns; `tables` names what else it reads |
   | `null_rate_max` | the share of nulls, among the rows `among` selects |
   | `row_count_min` | rows |
   | `freshness` | hours from the column's newest value to the end of the logical date |
   | `volume_anomaly` | the robust z-score of the logical date's rows (decision 7) |

   Counting types give a share with `measure: rate`. `reconciliation` comes with the run-record
   checks in T2.11b.
5. **SQL.**
   - Checks read tables as temporary views named like `silver_jobboard_events`.
   - They may use four named parameters: `:sim_start` and `:sim_end` (from the generator's
     manifest, read only when a query uses them), `:as_of` and `:logical_date`. A test keeps
     every parameter in the catalog among these.
6. **The logical date is the day before `as_of`'s UTC date.** Airflow's daily run at midnight is
   for the day that just ended.
   - `as_of` defaults to now, to the hour, as in the other commands.
   - A backfilled lake is checked with `--as-of` set to the day after `sim_end`. Its freshness
     reads negative: arrivals came after the logical date ended.
7. **The volume check.** SPEC's "the trailing 28 same-weekday days" reads two ways, so I measured
   both on dev's job board.
   - **The decision:** the same weekday in the trailing 28 days, four points. The MAD is floored
     at 10% of their median (`min_mad_share`), and at one row.
   - Over the dev days each reading can judge, 337 with four weeks of history and 169 with 28:

     | History | MAD floor | Fail (z > 4) on clean days | Detects a total outage | Detects a doubled day |
     |---|---|---|---|---|
     | 28 weeks | none | 0% | 27% | 38% |
     | 4 weeks | none | 17% | 91% | 83% |
     | 4 weeks | 10% of the median | 2% | 91% | 78% |

   - With 28 weekly points the MAD includes months of real swings, so even a day with no events
     at all mostly passes.
   - With four points the MAD can be near zero by chance. An ordinary day then looks like a
     4-sigma event, on about one dev day in six.
   - The floor stops that, and keeps the method SPEC names: median and MAD. A check before four
     weeks of history reports nothing, which is a pass.
8. **Reads.**
   - Every table is read through its live version.
   - If any table a gate's checks read has no live version, the run stops before checking
     anything and writes nothing (exit 1): a gate with missing inputs has nothing to pass.
9. **Results.**
   - Each run writes `ops/dq_results/<run_id>/<layer>/<attempt>/`, one Parquet file in SPEC's
     schema.
   - Then it writes `state/dq_runs/<run_id>/<layer>/<attempt>.json`, the record that says the
     results are complete, with the counts by status and the blocking failures.
   - The attempt is the time the run started, to the microsecond. A retried gate, after silver
     is fixed, checks again under a new attempt, and the first attempt's evidence stays.
   - Nothing is overwritten, and `ops/` isn't a layer the lake will delete. Readers take a run's
     latest recorded attempt.
10. **Samples hold keys and the checked columns, not whole rows.**
    - `expression` names its `sample` columns, and the other types keep the columns they check.
    - Silver and gold hold no names or emails. A sample also lands in `ops.dq_results` in the
      warehouse, though, so it holds what finds the row and nothing more.
    - Alerts carry no sample.
11. **The circuit breaker.**
    - `hirestream dq run` exits 1 when a blocking check fails, naming each one. Warnings and
      non-blocking failures only alert.
    - Gold's own checks stay in its build: they stop a broken version from being published. The
      gold gate checks what is live and stops the warehouse load (SPEC §15's order).
12. **Alerts.**
    - Every warning and failure goes to stderr.
    - With `HIRESTREAM_SLACK_WEBHOOK` set (SPEC §5.1) they also go to Slack: one message per
      gate, https only, a 10 s timeout. The URL is a secret, so a failed send reports only its
      error type. A sink that fails never changes the gate's result.
    - SNS comes with the monitoring stack that creates its topic (Phase 4). The CLI will publish
      to it, since boto3 can't be imported in `dq/`.
13. **The catalog** holds the 22 ids of §12.2 that read a table:

    | ID | Expressed as |
    |---|---|
    | S-SCH-01, S-JB-01, S-ATS-01, S-HR-03, G-APP-01, G-INT-01 | `unique` on the key (S-HR-03: snapshot date and employee) |
    | S-SCH-03 | `accepted_values` on every scheduling enum: event_type, interview_type, interview_format, reason, initiated_by, no_show_party, recommendation. A test keeps each list equal to what any contract version allows |
    | S-SCH-04, S-JB-04 | `expression`: before `:sim_start` - 1 day, or after the table's newest arrival + 1 day |
    | S-SCH-05, S-JB-05 | `freshness` of `_arrival_ts`, 26 h |
    | S-JB-06 | `volume_anomaly` on `event_date`, warn 3, fail 4 |
    | S-ATS-02 | `referential`: applications to candidates and requisitions, offers to applications, and stage changes to applications, which SPEC doesn't list |
    | S-ATS-03 | `expression`: the state machine, so a submission enters applied, an active application advances one stage or ends where it is, hired and offer_declined only at offer, and a hire may become a no-start. A test runs it over every stage change of the tiny backfill, which has all seven kinds |
    | G-EMP-01, G-EMP-02 | `cross_source`: one current version per employee; each version ends where the next starts (`effective_to` is exclusive) and after it starts |
    | G-APP-02 | `expression`: no milestone earlier than one reached before it |
    | G-APP-03 | `expression`: the stages reached are those up to `current_stage`, an ended application ended where it is, and the offer decision and start match the outcome |
    | G-INT-02, G-INT-03 | `expression`: negative latency; unresolved interviewer keys as a rate, 0.1% |
    | G-JB-01, G-JB-02 | `expression` rates: unresolved requisitions among the events that name one, 0.1%; suspected bots, 15% |

    Tests keep each check's severity and blocking equal to §12.2, and give every id a RUNBOOK
    section. Each check fails on a violation made for it and passes on the same rows without it.
14. **T2.11 is split in two.**
    - T2.11b adds the checks that read run records rather than tables, plus `reconciliation`:
      S-SCH-02, S-JB-02 and S-JB-07 (quarantine and duplicate rates per run), S-ATS-04
      (watermarks), S-HR-01/02/04/05 (snapshots and columns), and X-01 to X-03.
    - X-04 comes with the warehouse in T2.12.

## Alternatives considered
- **Great Expectations, Soda or dbt tests:** each is a new dependency. None runs inside EMR
  Serverless unless its packages ship with every job, and `requirements-spark.txt` is empty on
  purpose. Eleven types over Spark SQL fit in a few hundred lines.
- **One results folder per run id, overwritten:** a retry that passes after a fix would erase
  the failure it followed. Attempts keep both.
- **The literal 28 weekly points, or four points without a floor:** decision 7's numbers.
- **Checking gold before it is published, inside the build:** the build already refuses what
  would make a version unusable. SPEC's DAG puts `dq_gold` after the gold tasks, and the
  warehouse load is what that gate protects.
- **Alerts sent from `dq/`:** SNS needs boto3, and a Spark job shouldn't be what talks to
  Slack. The command sends them once the run is over.

## Consequences
- T2.12 loads `ops.dq_results` from the recorded attempts, and adds `warehouse` to `--layer`
  with X-04.
- The DAG's gates (T3.x) call `hirestream dq run --layer <gate> --run-id <the DAG run's id>
  --as-of <the data interval's end>`.
- Each check reads its table's whole live version. At dev the silver gate takes 17 s and the
  gold gate 7 s, Spark's start included. Full is measured in the end-of-Phase-2 smoke run; if
  it's too slow, the fallback is to scope checks to the partitions the run touched.
- S-JB-06 follows slow drifts by design, since its four weeks move with them. With quiet
  history it fails a day 59% off the median.
