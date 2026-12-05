# HireStream

A data platform for the recruiting and internal-mobility systems of **Halcyon**, a fictional
25,000-person company: multi-source event ingestion, a bronze/silver/gold lake, a Kimball
warehouse, data-quality gates, WBR-style metrics, query tuning, and an AWS deployment via CDK.

> **Status:** Phase 2, the batch pipeline, runs end to end locally: four sources into bronze,
> silver and gold in Spark, a Postgres warehouse behind three data-quality gates, the metrics
> views and two Metabase dashboards, checked against the generator's ground truth on every pull
> request. At full scale every Spark job fits the default 1 GB driver heap and the warehouse
> passes every ground-truth check. Phase 3 has begun: Airflow runs beside the stack, and its daily
> DAG runs a simulated day through every layer. See [`docs/PROGRESS.md`](docs/PROGRESS.md).

- Design and requirements: [`docs/SPEC.md`](docs/SPEC.md)
- Simulation parameters: [`config/generator/base.yaml`](config/generator/base.yaml)

## Quickstart
You need Docker, [uv](https://docs.astral.sh/uv/) and Java 17. First copy `.env.example` to `.env`
and replace its `change-me` values: the PII salt, the database passwords and the Metabase admin.

```bash
make setup                 # the Python 3.11 environment and the git hooks
make up                    # ats-db, warehouse-db and Metabase, in Docker
make pipeline PRESET=dev   # a year of Halcyon through every layer, checked against the truth
```

Then `make dashboards` builds the WBR and Pipeline Health dashboards at `http://localhost:3000`.
`PRESET=tiny` takes a couple of minutes; `full` simulates 18 months. The RUNBOOK's
[Pipeline runs](docs/RUNBOOK.md#pipeline-runs) explains each step and what to do when one fails.
`make airflow-up` starts Airflow beside the stack at `http://localhost:8080` (it needs the
`AIRFLOW_*` keys in `.env`), `make airflow-check` runs its check DAG, `make airflow-backfill
DATE=2025-12-31` builds the lake in bulk through the backfill DAG, and `make airflow-daily DATE=D`
runs one simulated day incrementally through the daily DAG
([RUNBOOK: Airflow](docs/RUNBOOK.md#airflow)).

## The generator at full scale
`hirestream generate backfill --preset full` simulates 18 months of a 25,000-person company. These
are the actuals SPEC §6.11 asks for, from seed 1602, in the same run as the pipeline numbers below:

| | Measured | Target |
|---|--:|---|
| Stream events | 23.0 M (job board 22.2 M, scheduling 0.76 M) | ≥ 10 M |
| Bronze | 23.3 M lines in 26,305 hourly parts, plus 545 HRIS files (14.3 M rows): 2.0 GB | |
| ATS | 548 k applications, 10.2 k offers, 7.4 k hires who started in the window; 2.40 M rows loaded into Postgres | |
| Runtime | 4 min 16 s by the run's clock (256 s, the ATS load included) | ≤ 45 min |
| Peak memory | 1.9 GiB | ≤ 4 GB |
| Calibration | 18 of 18 targets within range | all |
| Contracts | every scheduling line, and 1 job-board line in 50, valid or failing exactly as injected | sampled at full |

- **Machine:** a 10-core Apple-silicon Mac, with Postgres in Docker.
- **First accepted in T1.11** on WSL2 Ubuntu (8 vCPUs, a 3 GB VM): 824 s on a quiet machine,
  1,417 s on a busy one, and byte-identical files across three runs
  ([ADR-0017](docs/decisions/0017-full-preset-acceptance.md)).
- **Dev for comparison:** 1.6 to 1.7 M events on each of five seeds, and 17 or 18 of 18 targets
  on each. Seed 1602 runs in 19 s at 268 MiB. HT4's acceptance fails to fall on one seed in
  five, an explained miss ([ADR-0016](docs/decisions/0016-calibration-tuning-at-dev.md)).

## The pipeline at full scale
`make smoke PRESET=full` runs the generator, every layer in bulk and the ground-truth check in a
lake and two databases of its own, every Spark job on Spark's default 1 GB driver heap
([ADR-0037](docs/decisions/0037-pipeline-e2e-and-smoke.md)). From the same run:

| Step | Time | Driver heap after a collection, at most |
|---|--:|--:|
| Generate, and load the ATS into Postgres | 4 min 18 s | |
| ATS extract | 15 s | 408 MiB |
| Silver: scheduling, job board, ATS, HRIS | 10 min 00 s | 875 MiB |
| Silver gate, 29 checks | 1 min 03 s | 717 MiB |
| Gold, 10 tables | 3 min 35 s | 815 MiB |
| Gold gate, 11 checks | 14 s | 223 MiB |
| Warehouse load, verified against the Parquet | 5 min 20 s | |
| Warehouse gate, metrics views, ground truth | 24 s | 91 MiB |
| **Total** | **25 min 09 s** | |

- **No Spark job had a full collection.** It took two plan changes and no extra memory: the
  `unique` check and `dim_employee` each shuffle into one task per file
  ([ADR-0039](docs/decisions/0039-pipeline-at-full.md), which has every job's numbers).
- **Gates:** silver passes 28 of 29 checks, gold 10 of 11, the warehouse 1 of 1. Each warning is
  one row:
  - a no-start whose start fell nine days before the window's end, still `hired` in the ATS
    because its correction comes 1 to 10 days after the start (X-02, which now waits two weeks:
    [ADR-0042](docs/decisions/0042-x02-waits-two-weeks.md));
  - an internal transfer exported together with a leave start, which gold types `leave_start`
    (X-03, and one of the four changes the `workforce` check names).
- **Ground truth: 10 of 10 checks pass.**
  - Hires, accepted and declined offers, and the job board's 22,179,499 events match exactly.
  - Interviews are 372 short of 244,937, within the 882 events chaos left with no usable line.
  - HT1 (1.97), HT2 (1.81) and HT3 (2.94) are in their bands, and HT4's acceptance falls.
  - Transfers and promotions are within their bounds in all 18 months, and the check names the
    4 listed changes gold has no movement for
    ([ADR-0041](docs/decisions/0041-movements-a-snapshot-may-not-show.md)).
- **What the first full runs found:** a candidate who accepted two offers, now prevented in the
  generator ([ADR-0040](docs/decisions/0040-one-acceptance-per-candidate.md)), and changes a
  daily snapshot merges into another one, which the exact movements check had no room for. The
  ground truth now lists those changes, and the check bounds each month by them.

**Synthetic data, no real people.** Every person, company, and event is generated. No
demographic or protected attributes exist anywhere in the project, by design.

## License
[MIT](LICENSE)
