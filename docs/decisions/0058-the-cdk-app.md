# ADR-0058: The CDK app: one package, synth without an account, T4.2's guardrails left out

- **Status:** Accepted
- **Date:** 2026-12-17
- **Task:** T4.1
- **Amends:** ADR-0003 G11 (the laptop's AWS identity is an `aws login` profile for an IAM user, not an SSO profile)

## Context
SPEC §16 asks for six stacks in CDK for Python, every resource tagged and destroyed with its
stack, no context lookups and no NAT gateways. SPEC §17 adds an `infra` CI job that runs
`cdk synth` with no AWS credentials.

Facts checked on 2026-12-17:
- **Versions:** `aws-cdk-lib` 2.279.0 and `constructs` 10.8.1 on PyPI; the CDK CLI (`aws-cdk` on
  npm) 2.1151.0. `aws-cdk-lib` runs its constructs in Node through jsii, so synth needs Node even
  from Python.
- **The account** (Shubh): a classic account on the Paid plan, in us-east-1. The laptop signs in
  as an IAM user with MFA through `aws login`, under the profile `hirestream`. GitHub OIDC is
  allowed. A read-only check of all 17 Regions found no HireStream resource and no budget.
- **Availability zones:** a stack without an account resolves only two AZs at synth
  (`Fn::GetAZs`), and a Redshift Serverless workgroup needs subnets in three.
- **Firehose:** `KinesisSink` sends each event as one record with no trailing newline, and
  Firehose writes records back to back. Without a delimiter, an object would not be JSON Lines.
- **The OIDC thumbprint:** CDK's `OidcProviderNative` documents the thumbprint list as optional.
  When it is absent, IAM retrieves the thumbprint of the provider's top intermediate CA.

## Decision
| Choice | Where |
|---|---|
| `infra/` is a package beside `src/`: `app.py`, `config.py`, one module per stack in `stacks/`, `tests/`, `cdk.json`. It imports `hirestream.versions`, so ADR-0002's EMR release has one source | `infra/` |
| `aws-cdk-lib` and `constructs` sit in a dependency group `infra`, outside the default groups, so `uv sync`, the test job and the Airflow image never install them. The CLI is pinned once, as `CDK_VERSION`, and runs through `npx` | `pyproject.toml`, `Makefile` |
| `cdk.json` holds the feature flags `cdk init` writes for CLI 2.1151.0, `versionReporting: false` (no metadata resource and no CLI telemetry) and `notices: false`. The tests synthesize with the same flags: without them, the templates differ (cross-stack references, partitions, the VPC's default security group). Among the flags, `defaultCrossStackReferences: weak` makes a stack read another's outputs (`Fn::GetStackOutput`) instead of importing exports, so no export ties two stacks together. The app runs from `infra/` with the repository root on `PYTHONPATH`, because the CLI hands the app a relative output folder | `infra/cdk.json`, `infra/tests/conftest.py` |
| The Region is fixed and the account is not. Without lookups, synth needs no credentials, and `cdk deploy` takes the account from the profile. The tests require the manifest to have no missing context, and every stack's environment to be `aws://unknown-account/us-east-1` | `infra/app.py`, `test_app.py` |
| The VPC names its AZs: us-east-1a, b and c. cfn-lint's W3010 notes it at synth, suppressed by default | `infra/config.py` |
| Bronze stays readable only by pipeline roles. The lake's bucket policy denies `s3:GetObject` on `bronze/*` unless `aws:PrincipalArn` matches `role/hirestream-pipeline-*`, and EMR's job role is `hirestream-pipeline-emr`. A name pattern, because the job role's grants already make Compute depend on Lake, so Lake can't refer to the role. Neither the admin user nor the GitHub deploy role can read bronze | `stacks/lake.py`, `stacks/compute.py` |
| Each Firehose is the CloudFormation resource itself, with a role of its own. The L2 `DeliveryStream` would grant read, write and delete on the whole lake bucket; this role may only put objects under `bronze/<source>/` and `bronze/_firehose_errors/<source>/`. Firehose adds the `AppendDelimiterToRecord` processor and writes `.jsonl.gz`, so objects are JSON Lines named like `FileSink`'s, and its errors expire with bronze | `stacks/streaming.py` |
| The alert address is the CloudFormation parameter `AlertEmail` (NoEcho), given at deploy. It never reaches a template, commit or log | `stacks/monitoring.py` |
| GitHub OIDC uses the native `AWS::IAM::OIDCProvider`: no Lambda and no pinned thumbprint. The deploy role's trust requires, by `StringEquals`, the audience `sts.amazonaws.com` and the subject `repo:logn1602/hirestream:environment:aws-demo`. The role may only `sts:AssumeRole` the `cdk-hnb659fds-*` bootstrap roles, for one hour at most (amended by ADR-0063: the subject in GitHub's immutable form, `repo:logn1602@90748064/hirestream@1382675152:environment:aws-demo`; the CLI's deploy and file-publishing bootstrap roles only, plus the reads and the three scoped writes `make cloud-destroy` and `aws-status` need) | `stacks/github_oidc.py` |
| `RemovalPolicies.of(app).destroy()` marks every resource `Delete`, buckets delete their objects, and the namespace takes no final snapshot | `infra/app.py` |
| CI's `infra` job (Node 22, uv without pyspark) runs `make infra`: strict mypy on `infra/`, the 31 stack tests, then `cdk synth` of the 49 resources. It takes under 10 s on the laptop. It always runs, so it is a required check from this PR, and the ruleset is reapplied after the merge | `ci.yml`, `.github/rulesets/main.json` |

T4.1 builds everything in SPEC §16's table except three items whose numbers depend on the
account, which T4.2 adds:
- **The budgets:** Shubh's $15 budget over a custom period and a $1/day tripwire, replacing SPEC's
  $20/month. They get their own ADR.
- **The Redshift usage limit.**
- **EMR's maximum capacity,** at or below the account's vCPU quota (ADR-0003 G9).

Redshift's 4 RPU base and 8 RPU maximum (Shubh, 2026-12-07) and EMR's 15-minute auto-stop come
from SPEC and Shubh, so they are in T4.1.

## Alternatives considered
- **The CDK libraries in the default groups.** Rejected. Every `uv sync` and CI job would install
  them, and the Airflow image build would have to leave them out explicitly.
- **A separate infra project**, with its own `requirements.txt` as `cdk init` makes. Rejected. It
  needs a second lock file, and the app could no longer import `hirestream.versions`.
- **`cdk.json` at the repository root.** Rejected. It would put `cdk.out/` and the CDK config in
  the root; `infra/` keeps them together.
- **Context lookups** (`Vpc.from_lookup`, AZ lookups). Rejected by SPEC, and they need
  credentials at synth.
- **`Fn::GetAZs` with `Fn::Select` for three AZs.** Equivalent at deploy, but named AZs make the
  template and the tests concrete. Either choice can land in an AZ that Redshift Serverless
  doesn't support in this account, and T4.4's deploy is where that shows.
- **The L2 `DeliveryStream`.** Rejected. Its S3 destination grants read, write and delete on the
  whole bucket, and passing a role of our own doesn't stop that grant.
- **The custom-resource `OpenIdConnectProvider`.** Rejected. It runs a Lambda for something
  CloudFormation does natively.
- **`StringLike` on `repo:logn1602/hirestream:*`.** Rejected. Any branch, pull request or tag of
  the repository could then deploy.
- **Listing the pipeline roles' ARNs in the bucket policy.** Rejected. It needs a reference from
  Lake to Compute, a cycle.
- **`KinesisSink` appending the newline itself.** Not now. It changes the record contract that
  the moto tests check, and Firehose can add the delimiter with no code. T4.6 confirms that silver
  reads Firehose's objects.

## Consequences
- **Nothing is deployed.** T4.2 comes next: the budgets, the usage limit, EMR's cap and COST.md.
  After that, with Shubh's approval, the first deploy: the CDK bootstrap and `HirestreamMonitoring`.
- **Laptop steps that read bronze in the cloud must assume a `hirestream-pipeline-*` role.**
  These are the HRIS landing check and the live tail's replay. T4.3 decides how.
- **Only a deploy can check these:**
  - Redshift Serverless in us-east-1a, b and c (T4.4).
  - `AppendDelimiterToRecord` without dynamic partitioning (T4.6).
  - The provider without a thumbprint and the role from GitHub (T4.5b, ADR-0063).
- **With weak references, CloudFormation doesn't stop the lake's stack being deleted while
  Compute, Streaming or Warehouse still read its outputs.** `cdk destroy --all` deletes in
  dependency order; deleting one stack by hand must start with the dependents.
- **The VPC adds CDK's custom resource that removes the default security group's rules,** a
  small Lambda that runs only at deploy.
- **`cdk destroy --all` doesn't remove `cdk bootstrap`'s `CDKToolkit` stack,** or its bucket and
  ECR repository. T4.5's destroy and T4.6's final check must cover them.
- **ADR-0003 G11's "SSO profile" now means the `hirestream` profile of `aws login`,** and
  CLAUDE.md says so.

## References
- [AWS CDK v2 Python reference](https://docs.aws.amazon.com/cdk/api/v2/python/)
- [AWS::IAM::OIDCProvider](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-iam-oidcprovider.html)
- [Configuring OpenID Connect in AWS (GitHub)](https://docs.github.com/en/actions/security-for-github-actions/security-hardening-your-deployments/configuring-openid-connect-in-amazon-web-services)
- [Firehose processors](https://docs.aws.amazon.com/firehose/latest/APIReference/API_Processor.html)
- [Firehose destination settings](https://docs.aws.amazon.com/firehose/latest/dev/create-destination.html)
- [Signing in to the AWS CLI with `aws login`](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sign-in.html)
