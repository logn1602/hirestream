# ADR-0059: Cost guardrails: budgets that stay deployed, hard caps in the stacks, a destroy path tested at synth

- **Status:** Accepted
- **Date:** 2026-12-17
- **Task:** T4.2 (amended by T4.3c, the log group sweep)
- **Deviates from:** SPEC §16 (HirestreamMonitoring's budget, the compute cap's example, which stacks a session destroys)

## Context
T4.2 puts every cost guardrail in place before anything billable is deployed. SPEC §16 asks for an
AWS Budgets budget ($20 a month, alerts at 50, 80 and 100%), a Redshift Serverless usage limit on
RPU-hours whose breach stops user queries, an EMR Serverless maximum capacity, lifecycle rules and
tags. ADR-0003 G9 puts the EMR cap at or below the account's vCPU quota.

Decided on 2026-12-07: Phase 4 under $10 in total. Instead of $20 a month, a $15 budget over a
custom period, alerting at 50, 80 and 100%, plus a $1 a day budget as a tripwire. Redshift
Serverless at 4 RPU base and 8 at most. A session that reaches 1.5 times its estimate stops and is
re-planned. Added on 2026-12-17: a synth test showing that the lake's bronze deny blocks only reads
of objects, and that auto-delete and the laptop's IAM user can still empty and delete the bucket.

Facts checked on 2026-12-17:
- **The EMR quota:** Service Quotas L-D05C8A75, "Max concurrent vCPUs per account", is 16 in this
  account (the default).
- **Budgets:** `TimeUnit` takes `CUSTOM` (since 2025-09; AWS deletes such a budget after its end
  date) and `DAILY`. Daily cost budgets alert on actual spend only, judged on the previous full
  day. `IncludeCredit` defaults to true, so on this credit-funded account a budget would read $0.
  Forecast alerts need about five weeks of history the account doesn't have. cfn-lint, which
  CDK's synth runs, accepts both budgets.
- **Redshift Serverless usage limits** have no CloudFormation resource. The API is
  `CreateUsageLimit` (`usageType` `serverless-compute`, `period` daily, weekly or monthly,
  `breachAction` `log`, `emit-metric` or `deactivate`).
- **The destroy path:**
  - `cdk destroy` deletes a stack with the bootstrap's CloudFormation execution role.
  - Before a bucket goes, the auto-delete custom resource empties it. It is a Lambda whose role
    gets an Allow in the bucket policy (`s3:DeleteObject*`, `s3:GetBucket*`, `s3:List*`,
    `s3:PutBucketPolicy`).
  - Its handler calls GetBucketTagging (it empties only a bucket tagged
    `aws-cdk:auto-delete-objects`), GetBucketPolicy and PutBucketPolicy (it adds a deny on new
    objects while it works), ListObjectVersions and DeleteObjects. It never reads an object.
  - IAM's policy simulator, run read-only against the synthesized lake policy for the laptop's IAM
    user, allowed ListBucket, ListBucketVersions, DeleteObject, DeleteObjectVersion, DeleteBucket
    and the bucket policy calls, and denied GetObject and GetObjectVersion on a bronze object only.
- **The CLI:** CDK CLI 2.1151.0 bundles the SDK's `aws login` credentials provider, so
  `--profile hirestream` works without exported keys.

## Decision
| Choice | Where |
|---|---|
| Two cost budgets in HirestreamMonitoring, both on actual spend with credits and refunds left out. `hirestream-total` is $15 from 2026-12-01 to 2027-05-31 (custom period), alerting at 50, 80 and 100% ($7.50, $12, $15); T5.3 counts against it too. `hirestream-daily-tripwire` is $1 a day, alerting at 100% | `stacks/monitoring.py`, `infra/config.py` |
| Each alert goes to the topic and straight to the address. The topic's email subscription does nothing until someone confirms it, and a budget's own email needs no confirmation. The topic policy lets only this account's budgets publish (`aws:SourceAccount`, `aws:SourceArn`), and the budgets are created after it | `stacks/monitoring.py` |
| HirestreamMonitoring and HirestreamGithubOidc stay deployed between sessions, so the tripwire can see what a session left running. A session deploys the stacks it needs and destroys Lake, Streaming, Compute and Warehouse. CDK's `CDKToolkit` stays too. All three are free while idle. `cdk destroy --all` still leaves nothing but `CDKToolkit` | `Makefile`, `infra/status.sh` |
| The usage limit is an `AwsCustomResource`: CreateUsageLimit on deploy, UpdateUsageLimit when the amount changes, DeleteUsageLimit before the workgroup goes. 5 RPU-hours a day, breach action `deactivate`: at most $1.88 a day, above T4.4's stop point. Its Lambda role may manage only usage limits, on the workgroup and the account's limit ARNs | `stacks/warehouse.py` |
| EMR Serverless's maximum capacity equals the quota: 16 vCPU, 64 GB, 200 GB of disk, about $0.97 an hour at most on ARM64. A job that asks for more waits. The auto-stop after 15 idle minutes and no pre-initialized capacity stay from ADR-0058. A per-job timeout is set at submit (T4.3) | `stacks/compute.py` |
| The destroy path is tested at synth, so it holds in CI without credentials. `infra/tests/policy.py` evaluates Deny and Allow statements (action wildcards, case, principals, `Bool`, `Arn`/`String` `Like`, `NotLike` and `Equals`). It raises on anything else (`NotAction`, `NotPrincipal`, `NotResource`, other operators, a condition key the request doesn't give), so a test can't pass by accident. The lake tests ask whether any deny applies when the laptop's IAM user, the CloudFormation execution role or the auto-delete role empties or deletes either bucket: none does. They also check that bronze reads are denied to everyone but `hirestream-pipeline-*`, that a request without TLS is refused, that the auto-delete Allow covers every call its handler makes, and that each auto-delete resource depends on its bucket policy and has its tag. The evaluator's own tests show it catches a deny written with a wildcard; widening the bronze deny to `s3:*` fails three lake tests | `infra/tests/policy.py`, `test_policy.py`, `test_lake.py` |
| The cloud make targets: `cloud-bootstrap` (once, tagged), `cloud-guardrails` (HirestreamMonitoring; `ALERT_EMAIL` the first time, never echoed), `cloud-deploy STACKS=...` (refuses until HirestreamMonitoring exists, and wants the stacks named, so a session deploys only what it needs) and `cloud-destroy` (a session's four stacks, then the status check). Each one acts on the billable account and is approved first. Whether `hirestream cloud deploy\|destroy\|status` (SPEC §5) wraps them was T4.5's call: no wrapper, the workflows run these targets (ADR-0063) | `Makefile` |
| `make aws-status` (`infra/status.sh`) reads the account with list, describe and get calls only, all unbilled. It reports the budgets' spend and the stacks. In every enabled Region it reports what is tagged `project=hirestream` outside the persistent stacks, plus EMR applications, Redshift workgroups, namespaces and snapshots, streams, Firehoses, NAT gateways, Elastic IPs, VPC endpoints and secrets. It masks the account id and exits 1 if a session left anything behind. A call that fails is listed as not checked rather than counted. Lambda log groups, which outlive their stacks at cents a year, are listed for sweeping | `infra/status.sh` |

## Alternatives considered
- **SPEC's $20 a month budget:** we chose $15 over the whole of Phases 4 and 5, with a daily tripwire. A monthly budget resets and alerts late on a slow leak.
- **Budgets filtered by the `project` tag:** cost allocation tags count only from the day they are activated, and a filter would miss untagged spend such as data transfer, CDKToolkit and CloudShell. The account holds nothing else, so the budgets cover the whole account.
- **Forecast alerts:** they need weeks of history; a forecast alert that can never fire would read as cover it doesn't give.
- **Budget actions** (an IAM deny or SCP applied when a budget is exceeded): they act on billing data that is hours old, need a role for Budgets, and could lock the admin user out in the middle of a teardown. The brakes that act at once are the Redshift limit and the EMR cap.
- **Destroying HirestreamMonitoring after each session:** the tripwire would be gone exactly when it is needed.
- **The usage limit created by hand or by a script after a deploy:** a forgotten step leaves Redshift without a brake. The custom resource ties the limit to the workgroup's lifecycle.
- **SPEC's example cap of 32 vCPU / 128 GB:** it exceeds the quota, so jobs above 16 vCPU fail on the quota instead of waiting. A quota increase would be a decision of its own (ADR-0003 G9).
- **The IAM policy simulator as the test:** it needs credentials and the deployed account, so it can't run in CI. It was used once, as a cross-check.
- **cfn-guard or IAM Access Analyzer's policy checks:** cfn-guard is a new tool to install, and Access Analyzer's API needs credentials. Neither answers "does any deny block this destroy call" more directly than a small evaluator over the template.

## Consequences
- Budgets are alarms, not brakes: billing data lags by hours, and the tripwire reports a day the next day. It is expected to fire on the days of T4.3, T4.4 and T4.6. On any other day it means something was left running.
- Kinesis has no brake: two shards cost $0.72 a day whether or not anything is sent. HirestreamStreaming is deployed only for T4.6's session, and `aws-status` fails while it exists.
- The budgets don't count Redshift Serverless during its free trial ($300 or 90 days, from 2026-12-18), because AWS shows no trial usage in billing. Until it ends, only the usage limit guards Redshift (NOTES 2026-12-28).
- T4.6's Redshift use may pass 5 RPU-hours in a day. Raising the limit for that session is a change to `REDSHIFT_DAILY_RPU_HOURS` and a redeploy, approved first.
- If the workgroup were ever replaced (a new name), the custom resource would update the old workgroup's limit and leave the new one without a limit. Nothing renames it, and sessions deploy it fresh.
- The usage limit's Lambda and the buckets' auto-delete Lambda leave log groups behind after a destroy: Lambda makes them at run time, so CloudFormation never deletes them. Amended in T4.3c (2026-12-17), after T4.3b left two: `make cloud-destroy` runs `infra/sweep-logs.sh` after `cdk destroy`, which deletes the `/aws/lambda/<stack>-` log groups of each session stack that no longer exists, and `aws-status` counts a session stack's log groups as left behind. A retention period was the other way: it would only empty them.
- The first deploy of HirestreamMonitoring needs the alert address. The topic's subscription is confirmed from the email it sends, and until then the budgets still email the address directly.
- `make aws-status` takes about 2.5 minutes across 17 Regions.
- Only a deploy can check:
  - that Budgets accepts a custom period that started before the deploy day (if it doesn't, the start moves to that day);
  - that the custom resource's Lambda runtime has the Redshift Serverless SDK client;
  - that the EMR application takes the cap.

  The first is checked by HirestreamMonitoring's first deploy, the second in T4.4 and the third in T4.3b (ADR-0060).

## References
- [AWS Budgets: creating a cost budget](https://docs.aws.amazon.com/cost-management/latest/userguide/create-cost-budget.html)
- [AWS Budgets: an SNS topic for budget notifications](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-sns-policy.html)
- [Budgets API: CostTypes (`IncludeCredit`)](https://docs.aws.amazon.com/aws-cost-management/latest/APIReference/API_budgets_CostTypes.html)
- [Redshift Serverless API: CreateUsageLimit](https://docs.aws.amazon.com/redshift-serverless/latest/APIReference/API_CreateUsageLimit.html)
- [EMR Serverless: quotas](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/endpoints-quotas.html)
- [CDK: AwsCustomResource](https://docs.aws.amazon.com/cdk/api/v2/python/aws_cdk.custom_resources/AwsCustomResource.html)
