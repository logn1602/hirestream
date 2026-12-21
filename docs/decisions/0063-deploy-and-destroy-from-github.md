# ADR-0063: Deploying and destroying from GitHub Actions

- **Status:** Accepted
- **Date:** 2026-12-20
- **Task:** T4.5 (the first runs are T4.5b)
- **Deviates from:** SPEC §16 (the deploy role may do more than assume the CDK bootstrap roles),
  SPEC §17 (the account id is a secret of the environment, not the role's ARN a repository
  variable)

## Context
SPEC §17 asks for `deploy.yml` and `destroy.yml`: started by hand, in a GitHub Environment
`aws-demo` with Shubh as the required reviewer, `permissions: id-token: write, contents: read`,
and `aws-actions/configure-aws-credentials` with the OIDC role, "ARN in a repository variable,
not hard-coded". SPEC §16's `HirestreamGithubOidc` gives that role nothing but `sts:AssumeRole`
on the CDK bootstrap roles. SPEC §5.3 and ADR-0059 already make deploy, destroy and the status
check `make cloud-*` and `make aws-status`; ADR-0059 left to this task whether a `hirestream cloud
deploy|destroy` wrapper should give the workflows one entry point.

Facts checked on 2026-12-20:

- The repository is public, so its Actions logs are too. A step's header prints its `with` and
  `env` values with expressions expanded: a variable's value appears in every step that uses it.
  Only secrets are masked, and GitHub masks a secret's value wherever it appears in the job's log.
  CLAUDE.md forbids logging the account id.
- `configure-aws-credentials` v6.3.3 (2026-12-15) can write the credentials into a named profile
  (`aws-profile`) instead of the environment, and masks the account id it signs in to when asked
  (`mask-aws-account-id`, off by default).
- `make cloud-destroy` is more than `cdk destroy`: `infra/stop-emr.sh` stops the EMR application,
  since CloudFormation can't delete a started one (T4.3b's DELETE_FAILED); `infra/sweep-logs.sh`
  and `infra/sweep-secrets.sh` delete what a session's stacks leave; `infra/status.sh` reads every
  Region. `make cloud-deploy` first checks that `HirestreamMonitoring` exists. All of these call
  AWS with the caller's own credentials, and none of CDK's bootstrap roles may make those calls.
- The synthesized manifest names three bootstrap roles for the CLI: the deploy role, the
  file-publishing role (the Lambda assets) and the lookup role. The execution role is passed to
  CloudFormation, and only CloudFormation may assume it.
- GitHub's concurrency groups keep, by default, one running and one pending run, and a newly
  queued run cancels the pending one. Its docs now describe `queue: max`, which keeps up to 100
  pending runs, started first in, first out by the time each began waiting on the group, which
  the docs say is not guaranteed to be the dispatch order. They don't say whether a job waiting
  for a reviewer holds the group. actionlint 1.7.12, its latest release, doesn't know `queue` yet.
- EMR Serverless's resources can be scoped by `aws:ResourceTag` in `StopApplication`; a secret's
  ARN is its name, a hyphen and six random characters, and the Secrets Manager docs recommend
  `-??????` over `*`, which would match any secret whose name merely starts the same.

## Decision
1. **The workflows run the laptop's make targets.** `deploy.yml` runs `make cloud-deploy
   STACKS=...` and `destroy.yml` `make cloud-destroy`. `configure-aws-credentials` writes the
   role's credentials into the profile those targets name (`hirestream`), so the targets, the CDK
   CLI and the four scripts run unchanged. No `hirestream cloud deploy` wrapper: it would only
   repeat the targets. (`.github/workflows/`; `test_workflows.py`)
2. **The account id is a secret of the `aws-demo` environment, `AWS_ACCOUNT_ID`.** The role's
   name is fixed (`hirestream-github-deploy`, `infra/config.py`), so the workflow builds its ARN
   from the secret. GitHub masks the id in every line of the job's log, CDK's stack ARNs
   included, and only an approved job in the environment can read it. `mask-aws-account-id` is
   on too. Nothing reads a repository variable. (`test_workflows.py`)
3. **The deploy role** (`infra/stacks/github_oidc.py`; `test_github_oidc.py`, which checks the
   policy with the evaluator in `infra/tests/policy.py`):
   - trusts, by `StringEquals`, only the audience `sts.amazonaws.com` and the subject
     `repo:logn1602@90748064/hirestream@1382675152:environment:aws-demo`, for an hour at most.
     GitHub gives a repository created after 2026-07-15 an immutable subject that names the
     owner and the repository with their numeric ids (`infra/config.py`'s
     `GITHUB_SUBJECT_REPO`). This one was created on 2026-09-23. The first `deploy.yml` run
     (T4.5b) was refused because the trust named the repository without the ids, as SPEC and
     this ADR first did. The ids make the trust tighter as well: a renamed repository, or
     another created later under the same name, doesn't match;
   - may assume only the two bootstrap roles the CLI uses, of this app's qualifier
     (`cdk-hnb659fds-{deploy,file-publishing}-role-<account>-us-east-1`). Not the lookup role,
     which the manifest names too: the CLI uses it for context lookups and a template-only
     diff, and the app makes no lookups and the workflows run no diff. T4.5b's runs never
     assumed it, and Shubh had it dropped (first granted, as the manifest names it);
   - may read what the targets check, in every Region: stack, application, workgroup, stream and
     secret names and states, tags, budgets, VPC parts, log group names. These are list, describe,
     get and view calls only, and none reads data. A test parses every `aws <service> <operation>`
     in the cloud targets and the four scripts and requires the policy to grant each one, so a new
     call can't be left out unnoticed;
   - may make three writes, each scoped to what a session leaves: `emr-serverless:StopApplication`
     on an application tagged `project=hirestream`, `logs:DeleteLogGroup` on
     `/aws/lambda/Hirestream{Lake,Streaming,Compute,Warehouse}-*`, and
     `secretsmanager:DeleteSecret` on `redshift!hirestream-hirestream_admin-??????`;
   - may not read the lake, the salt or the warehouse's password, make keys or pass roles. Not
     AWS's ReadOnlyAccess: its `ssm:Get*` with the account's `aws/ssm` key would let the role
     decrypt the PII salt.
4. **`deploy.yml` offers only session stacks**, as a choice GitHub checks when the run is
   started: Lake; Lake and Compute; Lake and Warehouse; those three; all four. `HirestreamMonitoring`
   and `HirestreamGithubOidc` stay laptop-only, so no workflow can rewrite the trust that lets it
   in, and the alert address stays off GitHub. The choice reaches the shell through `env`, never
   pasted into a script. `destroy.yml` takes no input: it always removes the four session stacks,
   ending with `aws-status`, which fails the job if anything of a session is left.
5. **One queue for both, `aws-demo`, with `cancel-in-progress: false` and `queue: max`.** A run
   never stops another mid-update, and a later deploy can't cancel a pending destroy, as the default
   queue would. Since the order of waiting runs isn't guaranteed, the RUNBOOK says to start the
   next run only once the last has finished when the order matters.
6. **`deploy.yml` checks the last destroy first.** `infra/check-last-destroy.sh` reads, with the
   job's token (`actions: read`), the last `destroy.yml` run created before this one. If it is
   still waiting, or ended cancelled or failed, the deploy warns, as an annotation and in its
   summary, and goes on. Two API calls; it never fails the job. (`test_check_last_destroy.py`)
7. **Every action in the two workflows is pinned to a commit**, with its version as a comment,
   and checkout keeps no token: these jobs hold credentials that can deploy anything through
   CloudFormation, and a moved tag would run unreviewed code beside them. `ci.yml` keeps its tags.
8. **The environment's settings are versioned** in `.github/environments/aws-demo.json` (Shubh,
   user id 90748064, as the only reviewer; his own runs approvable, as he starts them all; no
   wait) and `aws-demo.branch-policy.json` (only `main` may deploy), applied with `gh api` as the
   ruleset is (RUNBOOK "Deploy and destroy").

## Alternatives considered
- **The role's ARN as a repository variable (SPEC §17).** Its value, the account id with it,
  would be printed in every step header of a public log.
- **The role as SPEC §16 has it, and `destroy.yml` running only `cdk destroy`.** It fails on a
  started EMR application, and leaves the log groups, the secret and the check to the laptop: the
  workflow would not be a teardown anyone could trust.
- **A second role for the teardown and the check.** The same environment could assume both, so it
  separates nothing; it would only add a trust policy to keep right.
- **A custom resource that stops the EMR application when the stack is deleted.** It would need
  a Lambda that waits for the application to stop, with log groups of its own to sweep.
- **A text input validated in the shell for the stacks.** A choice needs no validation code, and
  GitHub refuses anything else before the job starts.
- **Warning only, with the default queue.** The warning tells after the fact; `queue: max` keeps
  the pending destroy. Both are in, since a destroy can still be cancelled by hand or fail.

## Consequences
- **The first runs are T4.5b,** after the merge: a workflow only `workflow_dispatch` starts can't be
  started before it is on main, and the environment admits only main. Before anything billable,
  check that GitHub parsed both files (`gh workflow view deploy.yml`): if it refuses `queue`, a
  follow-up drops it and the warning and the RUNBOOK note stay. T4.5b deploys
  `HirestreamGithubOidc` from the laptop, creates the environment and its secret, runs `deploy.yml`
  for Lake and Compute, starts the EMR application from the laptop (no workers, no charge) so
  that `destroy.yml` stops it through the role, and checks `aws-status` from the laptop.
- **Not checked before T4.5b:** the provider without a thumbprint (ADR-0058), the role's trust
  from a real token, whether the lookup role is needed, and whether a job waiting for approval
  holds the queue.
- **Checked in T4.5b (2026-12-21):** the provider without a thumbprint deployed and accepted
  GitHub's tokens once the trust named GitHub's immutable subject (decision 3). A job waiting for
  approval holds the concurrency group: the first destroy stayed `pending` behind the waiting
  deploy. The account id appears in no line of either job's log. CloudTrail shows the CLI
  assuming only the deploy role and the file-publishing role (the deploy once and three times,
  the destroy four times the deploy role), never the lookup role, which this app's synth
  without lookups doesn't need; Shubh had it dropped from the role (decision 3). The
  destroy stopped a started EMR application through the role, waited for it, destroyed Lake and
  Compute and deleted the Lake's Lambda log group. Its `aws-status` then failed on GitHub's OIDC
  provider: IAM resources get no `aws:cloudformation:stack-name` tag, so the tagging index lists
  the provider with the project's tags alone. `status.sh` now knows it by its ARN while
  `HirestreamGithubOidc` is up, and lists it as left behind once that stack is gone.
- **The job logs are public** and show the stacks, their outputs with the account masked, and
  `aws-status`'s budget lines (Shubh's call, 2026-12-20: keep them).
- **A context lookup in the app, or a `cdk diff --method template` in a workflow,** needs the
  lookup role back in `CDK_CLI_ROLES`, and `HirestreamGithubOidc` deployed again.
- **A new AWS call in a cloud target or its scripts must be granted to the deploy role**, or
  `test_every_call_of_the_cloud_targets_is_granted` fails.
- **The session stacks are named in one place** (`infra/config.py` `SESSION_STACKS`); a test holds
  the Makefile, `status.sh`, `sweep-logs.sh` and the workflow's choices to it.
- ADR-0058's deploy role and ADR-0059's open question (the wrapper) are settled here.

## References
- [Workflow syntax: concurrency](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#concurrency)
- [Control the concurrency of workflows and jobs](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency)
- [Managing environments for deployment](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments)
- [REST API: deployment environments](https://docs.github.com/en/rest/deployments/environments) and [branch policies](https://docs.github.com/en/rest/deployments/branch-policies)
- [Security hardening: pin actions to a full-length commit SHA](https://docs.github.com/en/actions/security-for-github-actions/security-guides/security-hardening-for-github-actions)
- [configure-aws-credentials](https://github.com/aws-actions/configure-aws-credentials)
- [Actions, resources and condition keys for EMR Serverless](https://docs.aws.amazon.com/service-authorization/latest/reference/list_emr-serverless.html)
- [Secrets Manager identity-based policies (the `-??????` suffix)](https://docs.aws.amazon.com/secretsmanager/latest/userguide/auth-and-access_iam-policies.html)
- [EMR Serverless pricing (billed from when workers run)](https://aws.amazon.com/emr/pricing/)
