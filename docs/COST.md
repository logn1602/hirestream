# COST: HireStream

Cloud cost: a written estimate before the first deploy (T4.2), then the actual cost of every cloud
session, logged once AWS has settled the day. Rules: SPEC §16, "Cost rules", and the guardrails
below.

Actuals come from the daily tripwire's own history, which is free: `aws budgets
describe-budget-performance-history --budget-name hirestream-daily-tripwire --account-id <id>`
gives each UTC day's actual spend, credits and refunds excluded, once AWS has billed it (a day
or so later). A day with two sessions is split by what each one measured: EMR's billed usage per
run, the PUTs of its uploads, Redshift's RPU-seconds. Print only the dates and the rounded
amounts: the account id must not reach a log.

**The history leaves Redshift out while its free trial runs.** An account's first Redshift
Serverless workgroup starts a trial of $300 or 90 days, here from T4.4b on 2026-12-18, so until
about 2027-03-18, and AWS shows no trial usage in billing ([Billing for Amazon Redshift
Serverless](https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-billing.html)). The
budgets can't see it either. So a session's cost here is two numbers: what AWS billed, and
Redshift at list price from `sys_serverless_usage` (RUNBOOK), which is what it would cost
without the trial.

The tripwire's current figure can lag by days. On 2026-12-19 at 00:27 UTC, its current period
still started on 2026-12-17 and read $1.11, over its $1 limit, so its 100% alert should have gone
out. That $1.11 equaled the total budget's $1.111 for the whole month. Nothing was running:
`aws-status` was clean.

The history, read on 2026-12-29 at 00:29 UTC, with every day through 2026-12-27 settled:

| UTC day | Actual (USD) | Sessions that day |
|---|---|---|
| 2026-12-17 | 0.001 | T4.2b |
| 2026-12-18 | 1.12 | T4.3b (from 00:12), T4.3d |
| 2026-12-19 | 0.008 | T4.4b, without its Redshift |
| 2026-12-20 | 0 | |
| 2026-12-21 | 0.001 | T4.5b |
| 2026-12-22 to 2026-12-24 | 0 | |
| 2026-12-25 | 0.888 | T4.6d, without its Redshift |
| 2026-12-26 and 2026-12-27 | 0 | |

They add up to $2.02, as the total budget does. Redshift's $0.25 in T4.4b and $0.85 in T4.6d are
in neither: the total budget already read $1.111 while T4.4b was still running, and ended at
$1.13. At list prices Phase 4 cost about $3.12, against about $4.70 estimated. 2026-12-18's $1.12
is T4.3b and T4.3d together, against $0.79 measured during them; the S3 requests in those figures
were estimates.

## Guardrails
All of them are in place before anything billable is deployed (ADR-0059). Budgets are alarms: billing
data lags by hours, and leaves out Redshift during its free trial (above). The brakes that act at
once are the Redshift limit and the EMR cap.

| Guardrail | Setting | What it stops | Where |
|---|---|---|---|
| Total budget `hirestream-total` | $15 from 2026-12-01 to 2027-05-31 (custom period; AWS deletes it after), actual spend, credits and refunds excluded; alerts at 50, 80 and 100% ($7.50, $12, $15) to the topic and the address | Phases 4 and 5 drifting past the ceiling; T5.3 counts against it too | `infra/stacks/monitoring.py` |
| Daily tripwire `hirestream-daily-tripwire` | $1 a day, actual spend, credits excluded; AWS judges the previous full day | Something left running: expected on a session day, a leak on any other | `infra/stacks/monitoring.py` |
| Redshift Serverless usage limit | 5 RPU-hours a day, breach action `deactivate` (no user queries until the next UTC day); 4 RPU base, 8 at most | Redshift past $1.88 a day | `infra/stacks/warehouse.py` |
| EMR Serverless maximum capacity | 16 vCPU, 64 GB, 200 GB of disk: the account's vCPU quota (L-D05C8A75); auto-stop after 15 idle minutes; no pre-initialized capacity; each job stopped by EMR after 60 minutes and cancelled by `cloud submit` when it stops waiting (ADR-0060) | Spark past about $0.97 an hour; billing while idle | `infra/stacks/compute.py` |
| S3 lifecycle | `bronze/` and `quarantine/` expire after 30 days; incomplete uploads after 1 | Storage growing between sessions | `infra/stacks/lake.py` |
| Tags | `project=hirestream`, `owner=logn1602`, `env=demo` on every resource that takes tags, budgets included; a stack test fails on a billable type without them. Activate `project` as a cost allocation tag in the Billing console once (free; it counts from that day) | Spend no one can attribute | `infra/app.py`, `test_app.py` |
| No NAT gateway, internet gateway, Elastic IP, interface endpoint or customer-managed KMS key | A stack test fails on any of them | Hourly charges that never stop | `test_app.py` |
| Teardown | `make cloud-destroy` stops the EMR application, removes a session's stacks (Lake, Streaming, Compute, Warehouse), deletes the log groups their Lambdas made (`infra/sweep-logs.sh`) and the warehouse's admin secret if Redshift left it (`infra/sweep-secrets.sh`), and then runs `make aws-status`, which exits 1 if anything of a session is left in any Region. HirestreamMonitoring, HirestreamGithubOidc and `CDKToolkit` stay, free while idle | A forgotten deployment: about $0.75 a day, $0.72 of it Kinesis | `Makefile`, `infra/status.sh` |
| Approval and the stop rule | Every `make cloud-*` target is approved before it runs, against what it creates or removes, the cost and the teardown. A session that reaches 1.5 times its estimate stops and is re-planned | Surprises | RUNBOOK "Cloud" |

The worst a guardrail lets through: an hour of EMR at the cap ($0.97) plus a day of Redshift at the
limit ($1.88) plus a forgotten stream for a day ($0.72) is $3.57, below the $15 total.

## Estimate (T4.2)
Prices for us-east-1, from AWS's Price List API on 2026-12-07:

| Service | Price |
|---|---|
| EMR Serverless, ARM64 | $0.042094 per vCPU-hour + $0.004628 per GB-hour, per second with a minute's minimum per worker |
| Redshift Serverless | $0.375 per RPU-hour ($1.50 an hour at 4 RPU), per second with a 60 s minimum, nothing while idle; storage $0.024 per GB-month |
| Kinesis Data Streams, provisioned | $0.015 per shard-hour, 24 h retention included |
| Firehose | $0.029 per GB, each record rounded up to 5 KB |
| S3 | $0.023 per GB-month, $0.005 per 1,000 PUT or LIST requests, $0.0004 per 1,000 GETs |
| Secrets Manager | $0.40 per secret-month, prorated (Redshift's managed admin password) |
| Budgets without actions, SNS email, EventBridge rules on AWS events, IAM and OIDC, the S3 gateway endpoint, CloudFormation | Free |
| Cost Explorer API | $0.01 per request: the daily budget's history gives the actuals free instead |

Assumptions: each EMR job runs a 2 vCPU / 8 GB driver and two 4 vCPU / 16 GB executors, about $0.01
per billed minute, and a run of the daily chain is 7 Spark jobs. The dev lake is 191 MB of bronze
(17.5k files), 447 MB of silver and 179 MB of gold.

| Task | What is billed | Estimate (USD) | Stop and re-plan at (USD) |
|---|---|---|---|
| T4.1 | Nothing (synth only) | 0 | |
| T4.2 | `cdk bootstrap`, HirestreamMonitoring (the topic, the rule, the budgets) | 0 | |
| T4.3 | Nothing (code only; the salt parameter, when written, is free) | 0 | |
| T4.3b | About 20 tiny debug jobs, a tiny run and a dev bulk run on EMR, S3 | 1.00 | 1.50 |
| T4.3c | Nothing (code only) | 0 | |
| T4.3d | The storage check on S3, standard and Flex; the dev lake uploaded again; the dev chain's seven jobs on Flex and one silver source rebuilt again; S3 | 0.40 | 0.60 |
| T4.4 | Nothing (code only; read-only calls) | 0 | |
| T4.4b | About 45 active minutes at 4 RPU; gold uploaded from the local lake, so no EMR | 1.10 | 1.65 |
| T4.5 | Nothing (code only: the workflows, the deploy role's policy) | 0 | |
| T4.5b | HirestreamGithubOidc from the laptop (IAM, free); Lake and Compute deployed and destroyed from GitHub, idle, the EMR application started with no workers (billed only while workers run); the buckets' auto-delete Lambda, a few S3 requests | 0.01 | 0.05 |
| T4.6, T4.6b, T4.6c | Nothing (code only) | 0 | |
| T4.6d | The dev demo, one session of about 3 hours | 2.20 | 3.00 |
| **Phase 4** | | **about 4.70** | |

T4.6d: the bulk EMR run $0.21; the Redshift load, checks and metrics $0.48; three live-tail days
$0.72; Kinesis and Firehose $0.16; S3 and the rest $0.40: $1.97. It was $3.65 with seven drain-day
runs, one for each later day that late lines arrive on, which were kept on 2026-12-17. With
Kinesis the late lines all arrive with the last day, so those runs would find nothing new, and they
were dropped on 2026-12-24 (ADR-0065). T4.6c then added two things to each of its four runs: a small
EMR job for the warehouse gate ($0.006 to $0.03), and a second wake of the Redshift workgroup after
that job, to copy the gate's results, replace the views and publish the summary (a minute at least,
$0.025). That is about $0.05 a run: $2.20 for the session. The $3.00 stop stays.

EMR Serverless Flex runs the executors on spare capacity at about 60% off, the driver staying on
standard, and may start them later: about 45% off a job at our sizing. Since T4.3c it is an option,
`cloud submit --flex`, not the default (ADR-0060), and the estimates above assume standard. T4.3d
measures it on the dev chain. A run's billed usage doesn't say what ran on Flex, so the session
tally prices a Flex run at the standard rate, an upper bound; the bill gives the real figure.

T4.3d's estimate (the actual is in the table below): the two check jobs $0.02, the dev chain on Flex at most $0.20 at the standard
rate (T4.3b's standard run billed $0.18), the silver rebuild $0.03; the upload's 17,494 PUTs $0.09
and the jobs' own requests about $0.05; CloudWatch Logs, SSM and CloudFormation about $0.01. A Flex
job that waits for executors bills its driver, about $0.12 an hour, for up to the 20 minutes EMR
waits before failing it.

Measured in T4.3b: a small job bills EMR's minimum, a minute of the driver and one executor (0.100
vCPU-hours and 0.400 GB-hours, $0.006); the dev chain's seven jobs billed $0.18, against the $0.21
the estimate gives T4.6d's bulk run.

Measured in T4.6d: EMR billed $0.18 for the bulk run and $0.07 to $0.08 for each live day, eight jobs
a run. Redshift charged about nine minutes for the bulk run and seven or eight for each day, $0.025 a
minute, so a day on AWS costs about $0.25, more than two thirds of it Redshift. Price Redshift from
`sys_serverless_usage` (RUNBOOK), never from CloudWatch's `ComputeSeconds` (NOTES 2026-12-25).

## Actual cost per session
| Date | Session | Duration | Services | Actual (USD) | Estimate (USD) | Notes |
|---|---|---|---|---|---|---|
| 2026-12-17 | T4.2b: `cdk bootstrap` and HirestreamMonitoring, which stay deployed | 3 min | CloudFormation, S3 (one 7.7 KB template), SNS, Budgets, EventBridge | 0.001: 2026-12-17's whole day | 0 | Both budgets read $0.001 of actual spend right after the deploy: the console's own usage from before |
| 2026-12-17 | T4.3b: the first EMR session: HirestreamLake and HirestreamCompute, the salt, the chain's seven jobs on a tiny lake and on the dev lake, destroyed | 2 h 15 min | EMR Serverless, S3, CloudFormation, SSM, CloudWatch Logs | EMR $0.26 as billed per run; with T4.3d, $1.12 by the history (above), which can't split them; about $0.64 at its measured share | 1.00 | 15 job runs, one refused before it started a worker: tiny $0.08, dev $0.18. 21,183 files uploaded ($0.11 in PUTs), plus the jobs' own requests: about $0.45 in all, under the $1.50 stop |
| 2026-12-18 | T4.3d: HirestreamLake and HirestreamCompute, the storage check twice, the dev lake uploaded, the dev chain's seven jobs on Flex, ATS silver rebuilt, destroyed | 13 h 30 min, about 1.5 h of it awake (NOTES 2026-12-18) | EMR Serverless, S3, CloudFormation, SSM, CloudWatch Logs | EMR $0.20 at the standard rate, an upper bound for Flex; with T4.3b, $1.12 by the history; about $0.48 at its measured share | 0.40 | 10 job runs, all succeeded: the checks $0.012, the chain $0.180, the rebuild $0.006. 17,494 files uploaded ($0.09 in PUTs) plus the jobs' requests: about $0.34 in all, under the $0.60 stop. Flex's real saving shows on the bill, about $0.08 if the 60% applies to everything but the driver |
| 2026-12-19 | T4.4b: HirestreamLake and HirestreamWarehouse, the dev gold uploaded, four loads and a probe through the Data API, destroyed | 32 min deployed (23:58 to 00:30 UTC), the workgroup charged for 10 of them | Redshift Serverless, S3, Secrets Manager, CloudFormation, CloudWatch Logs | 0.008: 2026-12-19's whole day, without Redshift; about $0.26 with Redshift's $0.25 at list price (2,400 RPU-seconds by `sys_serverless_usage`), which its free trial covered | 1.10 | 396 files uploaded (84 MiB, under $0.01 in PUTs), the secret for half an hour (under $0.01): about $0.26 in all, under the $1.65 stop. One publish failed and was fixed in #84 while the workgroup idled (NOTES 2026-12-19) |
| 2026-12-21 | T4.5b: HirestreamGithubOidc from the laptop, which stays; HirestreamLake and HirestreamCompute deployed and destroyed from GitHub, the EMR application started with no workers | 10 min deployed (19:09 to 19:19 UTC) | CloudFormation, S3, IAM, EMR Serverless (idle), Lambda, CloudWatch Logs | 0.001: 2026-12-21's whole day | 0.01 | Six workflow runs or attempts, three of them failed and fixed in #87 and #88 (PROGRESS T4.5b); no worker ran, so EMR billed nothing |
| 2026-12-25 | T4.6d: the cloud demo. All four session stacks, one job made to fail, the dev bulk run on Flex, three live days through Kinesis on standard, the ground-truth check, Query Editor, destroyed | 3 h 26 min (03:32 to 06:58 UTC) | EMR Serverless, Redshift Serverless, Kinesis, Firehose, S3, Secrets Manager, CloudFormation, SSM, CloudWatch Logs | 0.888: 2026-12-25's whole day, without Redshift; about $1.74 with Redshift's $0.85 at list price, which its free trial covered | 2.20 | EMR $0.41 at the standard rate, an upper bound for the bulk run's Flex (33 job runs); Redshift $0.85 (34 charged minutes by `sys_serverless_usage`, plus the minute or two of that last query); Kinesis $0.12 (two shards, four hours begun); S3 requests about $0.29, an estimate: $1.67 in all by these figures, $0.82 of it outside Redshift, where AWS billed $0.888. Under the $3.00 stop |
