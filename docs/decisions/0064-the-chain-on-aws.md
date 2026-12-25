# ADR-0064: The daily chain on AWS runs from the laptop, with its register in S3

- **Status:** Accepted
- **Date:** 2026-12-24
- **Task:** T4.6
- **Deviates from:** SPEC §2.1 (cloud orchestration was "the same Airflow")
- **Amends:** ADR-0054 decision 6 and ADR-0061 decision 6 (the run register), ADR-0003 G12

## Context
- **What the cloud demo needs and what there was:** `cloud submit`, `cloud upload` and `cloud
  load` each do one step (ADR-0060, ADR-0062). T4.3b and T4.3d ran the chain as seven commands
  typed in order. Nothing ran a day as one run, stopped it at a failed gate, or kept it from
  running behind a later one: the run register refused a lake that isn't local (ADR-0054).
- **T4.6 split (Shubh, 2026-12-24):** code first, at no AWS cost, then the session. T4.6 is the
  chain, T4.6b the live tail into Kinesis, T4.6c the operations tables, metrics and warehouse
  gate on Redshift, T4.6d the session.
- **Who drives it:** SPEC §2.1 has the same Airflow call `hirestream cloud`. Its containers would
  need the laptop's `aws login` credentials: short-lived, tied to a person with MFA, and refreshed
  through a browser. Access keys are ruled out (ADR-0058).
- **Every billable operation goes through `hirestream cloud` or `make cloud-*`** (SPEC §16's cost
  rules), so a command's name says whether it needs Shubh's approval.

## Decision
1. **`hirestream cloud pipeline`** runs the chain for a day from the laptop: `--date`, `--mode`,
   `--run-id` as `run pipeline` has them, `--flex` for every EMR job, `--from STEP` for the rest
   of a run that stopped, `--dry-run` to print the commands and call nothing.
2. **The steps are the local chain's** (`cloud/chain.py` maps `pipeline.steps`), so the two can't
   drift apart, each still a `hirestream` process of its own:

   | Step | Local | Cloud |
   |---|---|---|
   | ATS extract, HRIS landing check | the local lake | the same, on the laptop (ADR-0003 G4) |
   | upload | none | `cloud upload` of what landed |
   | silver, the silver and gold gates, gold | local Spark | `cloud submit` |
   | load | `load --target postgres` | `cloud load` |
   | warehouse gate, metrics views, summary | Postgres | on Redshift since T4.6c (ADR-0066); left out until then, and the command said so |

   A step with no cloud command is an error, so a step added to the local chain can't quietly run
   on the laptop.
3. **Everything is found before anything bills:** the stacks' outputs, the warehouse and its
   secret, then the register. A chain whose load has nowhere to go never starts EMR.
4. **The register moves behind an interface** (`chain_runs.Register`): the rules and the record
   are the same, `LocalRegister` keeps a local lake's as files, and `cloud/register.py`'s
   `S3Register` keeps the cloud's in the lake bucket at the same key,
   `state/chain_runs/<generator run>/<run id>.json`.
   - **A record is one PUT with `If-None-Match: *`** (ADR-0061), so S3 keeps the first one
     written for a run id. A refusal means it is there, and admitting reads it.
   - **boto3, not S3A:** the laptop starts every step, and admitting one must not start a JVM.
   - **The generator run is the local lake's,** since the first run registers before `_runs/` is
     uploaded. A bucket that holds another generator run is refused: tiny's and dev's files in
     one bucket would be one mixed lake.
5. **Ctrl-C waits for the running step.** It reaches the step too, and `cloud submit` then cancels
   its job run; the chain ends after that, and prints the `--from` that goes on.

## Alternatives considered
- **Airflow in the cloud mode, as SPEC had it:** mounting `~/.aws` into the containers hands a
  person's session to every task and still needs a browser to refresh. What G12 is about,
  polling, timeouts and cancelling, is in `hirestream cloud` either way, and Phase 3 showed the
  DAGs. A deployed scheduler would use a role; MWAA bills by the hour, idle or not.
- **`run pipeline --target cloud`:** one command for both modes, but a billable one outside
  `hirestream cloud`, against the rule above.
- **A second list of steps for the cloud:** easier to read, and free to drift from the local one.
- **The register in the local lake only:** a lake deleted and generated again, or a second
  checkout, would start an empty register beside a bucket that holds later runs.
- **DynamoDB for the register:** a table and its permissions for what one conditional PUT does.
- **Uploading `_runs/` before registering:** a refused run would already have written.

## Consequences
- One command runs a day on AWS, stops at a failed gate, and can go on from where it stopped
  without paying for the steps before it.
- `cloud pipeline` bills like the commands it runs, so it needs the same approval first.
- Two laptops can't both run the chain on one bucket: each registers, and the earlier one's next
  admission is refused. The chain admits once, at its start, so steps already running go on.
- The `HIRESTREAM_ENV` switch stays for the pipeline config that `cloud submit` reads; the laptop
  steps of the cloud chain always run as `local`.
- Tested against moto, which refuses a second `If-None-Match: *` as S3 does. T4.6d was its first
  run on AWS: four runs, each admitted and run to the end (ADR-0003, "Checked on AWS").
- An incremental day needs T4.6b first: the live tail moves the run's manifest on, which `cloud
  upload` refuses as a changed file, and Firehose files events under the real arrival hour, which
  silver's listing window doesn't cover. Both are settled in ADR-0065.

## References
- [Amazon S3: conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)
- ADR-0037, ADR-0046, ADR-0054, ADR-0060, ADR-0061, ADR-0062
