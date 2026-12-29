# HireStream

A recruiting and internal-mobility data platform for Halcyon, a simulated 25,000-person company. HireStream ingests four source systems, builds a bronze/silver/gold lake with Spark, models it as a Kimball warehouse, gates silver, gold and the warehouse with data quality checks, and serves weekly business review metrics in Metabase. It runs locally under Airflow and deploys to AWS (Kinesis, Firehose, S3, EMR Serverless, Redshift Serverless) with CDK. It models the recruiting and internal-mobility analytics a large employer runs, from raw source events to weekly business review metrics.

The generator also records what really happened. After a run, the warehouse's hires, offers, interviews, job board events and workforce movements are checked against that ground truth, along with four effects planted in the data.

| Weekly business review | Pipeline Health |
|---|---|
| ![Weekly business review dashboard](docs/img/metabase_wbr.png) | ![Pipeline Health dashboard](docs/img/metabase_pipeline_health.png) |

## At a glance

| | Full scale (25,000 people, 18 months) |
|---|---|
| Stream events | 22,964,961 (job board 22.2 M, scheduling 0.76 M) |
| Bronze | 23.3 M lines in 26,305 files, plus 545 daily HRIS files (14.3 M rows) |
| ATS | 547,919 applications, 10,204 offers, 7,402 hires started in the window (2.4 M rows in Postgres) |
| Warehouse | 23,847,753 rows in 10 tables, each verified against its Parquet files |
| End to end | 22 min 23 s on a 10-core laptop, Spark on its default 1 GB heap |
| Data quality | Silver 31 of 31 pass, gold 10 pass and 1 warn, warehouse 1 of 1 |
| Ground truth | 10 of 10 checks pass (also 10 of 10 on Redshift, at dev scale) |
| Tests | 1,645 tests, 97% coverage, 7 required CI checks |

## Architecture

```mermaid
flowchart LR
  G["Generator<br/>job board, scheduling,<br/>ATS, HRIS"] --> B[("Bronze")]
  B --> S["Silver<br/>dedupe, quarantine,<br/>PII hashing"]
  S --> SG{"Silver gate"}
  SG --> GD["Gold<br/>Kimball star schema"]
  GD --> GG{"Gold gate"}
  GG --> W[("Warehouse")]
  W --> WG{"Warehouse gate"}
  WG --> M["Metrics views"] --> D["Metabase"]
```

| Layer | Local | AWS |
|---|---|---|
| Streams | Generator writes hourly files | Kinesis Data Streams into Firehose |
| Lake | Local files, Parquet from silver on | S3, same layout |
| Compute | Spark 4.1 | EMR Serverless (same code, same Spark version) |
| Warehouse | Postgres | Redshift Serverless |
| Orchestration | Airflow 3.4 | CLI driven from a laptop |
| Infrastructure | Docker Compose | AWS CDK, deployed from a laptop or from GitHub Actions with OIDC |

## Sources

- **Job board:** page views, applies and bot traffic as JSON event streams
- **Interview scheduling:** scheduling, feedback, reschedules and no-shows
- **ATS:** applications, stage changes, offers and hires in Postgres, extracted incrementally
- **HRIS:** a full daily employee snapshot as CSV

The generator also injects the problems real sources have: duplicates, late and out-of-order events, malformed lines, schema changes and late HR corrections. Incidents such as a partial HR file or a burst of late events can be switched on.

## What the pipeline does

- **Silver:** deduplicates, types and validates each source; quarantines bad records with a reason code; drops names and hashes emails with a salted HMAC, so neither reaches gold.
- **Gold:** a Kimball model with an SCD Type 2 employee dimension, plus facts for the application pipeline, interviews, employee movements and job board events.
- **Data quality gates:** 43 checks across three gates. A blocking failure in the silver or gold gate stops the run before the warehouse loads, so dashboards keep showing the last good day. The warehouse gate then checks that every table holds as many rows as its Parquet files.
- **Versioned tables:** each rebuild writes a new version and switches a pointer only when it succeeds. On S3 the switch is a conditional write, so two writers can't overwrite each other.
- **Incremental runs:** each daily run takes in only newly arrived data. A test builds a small lake both ways and requires 95 daily runs to give the same silver, quarantine and gold rows as one bulk build. It takes too long for pull requests, so it runs every night and after merges that change how the lake is built.
- **Metrics:** time to hire, time to fill, stage conversion, interviewer load, feedback SLA, interview disruption, offer acceptance, internal fill rate, internal mobility rate, job board funnel and pipeline health (M01 to M11), defined once as SQL views that run unchanged on Postgres and Redshift.

## Orchestration

Airflow runs the chain as one task per step, with retries, timeouts and a run summary that publishes even when a run fails:

- `hirestream_daily`: one simulated day, incrementally
- `hirestream_backfill`: a full rebuild in bulk
- `hirestream_live_tail`: lands held-back days one at a time and triggers a daily run for each
- `hirestream_check`: proves the image, Java, Spark and both databases work

Two incident drills run in CI every night and after merges that affect them: a burst of late events (corrections flow through on the day they arrive, and a check warns) and a partial HR file (the circuit breaker holds every source until a corrected file lands).

## AWS deployment

Six CDK stacks: Lake (S3), Streaming (Kinesis and Firehose), Compute (EMR Serverless), Warehouse (Redshift Serverless in an isolated VPC with no NAT), Monitoring (budgets and failure alerts) and GitHub OIDC (keyless deploys with manual approval).

A dev-scale demo ran one bulk build on EMR and Redshift, then three days streamed live through Kinesis and Firehose. All four runs completed all 13 steps, all ten Redshift tables matched the local build's row counts (1,759,181 rows in total), and the ground-truth check passed 10 of 10 on Redshift. The session cost about $1.70 at list prices; AWS billed $0.89, because Redshift was on its free trial.

Cost controls are built in: a total budget, a daily spend alert, a Redshift usage limit, an EMR capacity cap, auto-stop on idle compute, and a teardown that ends with a check that nothing is left behind. The pipeline stacks are deployed on demand and destroyed after each session. Only the budget, deploy-role and CDK bootstrap stacks stay up, so there is no live environment to visit.

![Pipeline runs in Redshift](docs/img/aws/redshift_pipeline_runs.jpeg)

## Quickstart (local)

Requires Docker, [uv](https://docs.astral.sh/uv/) and Java 17.

```bash
cp .env.example .env          # replace every change-me value
openssl rand -hex 32          # use as HIRESTREAM_PII_SALT
uv sync
make up                       # Postgres, warehouse and Metabase
make pipeline PRESET=dev      # generate a dev lake, run the full chain, check ground truth
make dashboards               # build the Metabase dashboards
make test                     # the 58 tests that need a database server are skipped
```

The RUNBOOK's [End to end](docs/RUNBOOK.md#end-to-end-t215-adr-0037) section shows how to point the skipped tests at the local Postgres.

Airflow, the live tail and the AWS deployment are covered in the [RUNBOOK](docs/RUNBOOK.md).

## Tech stack

Python 3.11, PySpark 4.1, Airflow 3.4, Postgres, Amazon Redshift Serverless, Amazon EMR Serverless, Amazon Kinesis and Firehose, Amazon S3, AWS CDK (Python), GitHub Actions, Metabase, uv, pytest.

## Documentation

- [SPEC](docs/SPEC.md): requirements and design
- [DESIGN](docs/DESIGN.md) and [decisions](docs/decisions/): the design decisions and the alternatives considered
- [DATA_MODEL](docs/DATA_MODEL.md), [METRICS](docs/METRICS.md) and [DQ](docs/DQ.md): tables, metric definitions and the check catalog
- [RUNBOOK](docs/RUNBOOK.md): how to run, rerun and recover everything
- [NOTES](docs/NOTES.md): incidents, root causes and fixes
- [COST](docs/COST.md): AWS estimates, actuals and guardrails

## Data

Everything is synthetic. Every person, company and event is generated, and no demographic or protected attributes exist anywhere in the project.

## License

[MIT](LICENSE)
