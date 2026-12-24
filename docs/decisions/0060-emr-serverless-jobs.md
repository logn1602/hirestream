# ADR-0060: EMR Serverless jobs: one job layer, a job spec, a hashed zip, the salt in SSM

- **Status:** Accepted
- **Date:** 2026-12-17
- **Task:** T4.3 (amended by T4.3b, the first session, and T4.3c, Flex)
- **Deviates from:** SPEC §5.3 (`hirestream cloud upload` and `put-salt` instead of `upload-artifacts`)

## Context
T4.3 runs the pipeline's Spark jobs on the EMR Serverless application HirestreamCompute deploys
(ADR-0058, ADR-0059). ADR-0003 promises one code path with only IO and the launcher differing,
and several ADRs left T4.3 a question:

- **ADR-0018:** EMR's Python has no typer, pydantic, PyYAML or boto3, so the Spark code imports
  only the standard library and pyspark. The `LAUNCH_CONFS` go on `spark-submit`. Does EMR's
  own `extraJavaOptions` survive ours? Does EMR 8 need `s3a://` roots? The package's version
  comes from installed metadata, which a `--py-files` zip lacks.
- **ADR-0014 and ADR-0019:** `contracts/` sits beside the package, not in it, and must ship
  with the job.
- **ADR-0002:** EMR 8.1 merges the application's Spark configuration with the job's, where 8.0
  replaced it. Submit must pass the full configuration rather than rely on either.
- **ADR-0022:** the ATS and HRIS jobs hash emails with a salt that lives in `.env` on the laptop.
- **ADR-0021 and ADR-0003 G4:** the ATS extract runs beside the ATS. In the cloud it would need
  a local Spark writing to S3 through S3A: the hadoop-aws jars and AWS credentials in that JVM.
- **ADR-0024 and ADR-0054:** a version pointer is published check-then-replace, and the run
  register orders runs the same way; S3's conditional writes would make both a real
  compare-and-swap.
- **ADR-0003 G12:** polling, timeouts and cancelling exist only in the cloud, and need tests.

Facts checked on 2026-12-17: botocore 1.43.109 has the credential provider for `aws login`
profiles (`LoginProvider`); `StartJobRun` takes `clientToken`, `executionTimeoutMinutes`, `tags`
and `configurationOverrides`; a job run's states are SUBMITTED, PENDING, SCHEDULED, QUEUED,
RUNNING, then SUCCESS, FAILED or CANCELLED, with CANCELLING between; the bucket policy's bronze
deny refuses `s3:GetObject`, which S3 also requires for a HEAD request.

## Decision
1. **One job layer.** `hirestream.jobs` holds what `run silver`, `run gold` and `dq run` do after
   reading their options: the calls into the transforms and every line they print. It is in the
   Spark import check (`tests/unit/test_spark_imports.py`), with `hirestream.emr_main`. The CLI
   resolves config and options and calls it; so does the EMR entry point, from a job spec.
2. **A job spec, resolved on the laptop.** `hirestream.cloud.jobspec.JobSpec` (standard library
   only) holds the job, run id, as-of time, lake root, Spark settings and the job's arguments, the
   DQ checks included, as JSON. `cloud submit` writes it into a small entry script,
   `s3://<artifacts>/jobs/runs/<run_id>/<job>.py`, which calls `hirestream.emr_main.main`. The
   script on S3 is the record of exactly what a run ran, and no argument needs quoting.
3. **A zip named by its hash.** `hirestream.cloud.package` zips `hirestream/**/*.py` and
   `contracts/` (under `hirestream_home/`) with sorted members, one timestamp and one file mode,
   so the same code gives the same bytes. It is uploaded as `jobs/hirestream-<sha256[:16]>.zip`
   only when that key is new, and passed with `--py-files`. `requirements-spark.txt` lists
   nothing, and the build refuses a listed dependency until vendoring is built. The package's
   version falls back to `0+unknown` without metadata; the zip's name identifies the code.
4. **Contracts unpacked first.** `emr_main.unpack_home()` extracts `hirestream_home/` from the zip
   the package was imported from, to a temporary folder, and sets `HIRESTREAM_HOME` before
   anything imports `hirestream.contracts`. A test imports the zip in an interpreter with no
   site-packages (`python -I -S`) and reads a contract through it.
5. **The salt in SSM Parameter Store.** `make cloud-salt` (`hirestream cloud put-salt`) copies
   `HIRESTREAM_PII_SALT` from `.env` into the SecureString `/hirestream/pii-salt` (standard tier,
   the AWS-managed `aws/ssm` key: free). It prints only the salt's fingerprint, compares before
   writing, and refuses to replace a different salt without `--replace`; its errors carry SSM's
   error code, never its message, which can quote the value. CDK never creates the parameter and
   grants the job role `ssm:GetParameter` on that one ARN; the managed key needs no KMS grant.
   On EMR, `emr_main` reads it on the driver through the AWS SDK for Java v2 already in the JVM,
   since the cluster has no boto3. The spec carries the parameter's name, never the value.
   Synth tests (`infra/tests/test_salt.py`): no stack has an `AWS::SSM::Parameter`, a salt set in
   the environment during a synth appears in no file of the cloud assembly (an output that leaked
   it failed the test), and the job role's statement is the app's only SSM or KMS permission.
6. **Submit and wait.** `cloud submit silver|gold|dq` reads the buckets, the application and the
   role from the stacks' outputs (refusing a stack that isn't deployed), and sizes the job from
   `config/pipeline/cloud.yaml`: a 2-vCPU, 7 GB driver and up to two 4-vCPU, 14 GB executors,
   10 vCPU and, with EMR's memory overhead, 40 GB: the job COST.md's estimate prices, inside the
   application's 16 vCPU and 64 GB (`tests/unit/cloud/test_sizing.py`), and 32 shuffle
   partitions, four waves on 8 executor cores. A third executor is a change to `cloud.yaml` and
   to the estimate. It passes the whole Spark configuration: `--py-files`, `LAUNCH_CONFS`, the
   driver's `TZ`, the sizing with one executor to start (T4.3b), the log location. EMR stops a run
   after 60 minutes (`executionTimeoutMinutes`); the laptop polls with pauses from 5 to 30
   seconds, stops waiting 10 minutes later, and cancels the run then, on Ctrl-C, or when it can't
   read the run's state. Each submit has a client token of its own, so botocore's retries of the
   call can't start a second run (T4.3b). It prints the driver's stdout and stderr (the last
   attempt's) and the billed vCPU-, GB- and storage-hours once EMR reports them, and exits 1
   unless the run succeeded. `emr_main` exits 0, 1 on an expected error
   or a failed blocking check, or 2 on a spec it can't read; EMR marks a run FAILED on anything
   but 0.
7. **The silver and gold gates run on EMR.** The warehouse gate counts the warehouse, so it runs
   where the warehouse is (T4.4). On EMR the alerts go to the driver's stderr, which submit
   prints; the cloud's alert sink (ADR-0003 G7) is T4.6's.
8. **Landed data goes up with `cloud upload`** (ADR-0003 G4 amended). The generator, the ATS
   extract and the HRIS export land in the local lake as they do now; `cloud upload` copies
   `bronze/`, `_runs/` and then `state/ats_watermarks/` (a record commits the files it names, so
   it goes last). Since the bronze deny also refuses HEAD, an object already there is recognized
   by listing: under SSE-S3 a one-part PUT's ETag is its MD5, and every file goes up in one PUT,
   eight at a time within a prefix. An object that differs is refused, sending nothing, unless
   `--replace`. `--dry-run` says what would go. (Amended by ADR-0065, 2026-12-24: a changed file
   under `_runs/` replaces the bucket's, and the stream parts of a day that went through Kinesis
   stay at home.)
9. **Every run prints what it ran on:** Python, Spark, Hadoop and AWS SDK versions and the
   driver's Java options, the evidence the first cloud run checks.

## Amendment: the first session (T4.3b, 2026-12-17)
Shubh approved the session: deploy HirestreamLake and HirestreamCompute, write the salt, run the
chain's seven jobs on a tiny lake and then on the dev lake, destroy. Both chains ran, and the tiny
chain's every count (silver, quarantine by reason, gold rows, movements, outcomes, the gates)
matched the same steps run locally on the same lake. At dev both gates gave the local lake's
results, X-03's one late move included. What the run answered:

| Question (Consequences, below) | Answer |
|---|---|
| Python on `emr-spark-8.1.0` | 3.11.18, as ADR-0002 expects |
| Spark, Hadoop, the AWS SDK | 4.1.1-amzn-0, 3.4.2-amzn-3, 2.44.5 |
| EMR's `extraJavaOptions` and ours | Both: EMR's options come first, ours (`-Duser.timezone=UTC`) last |
| `s3a://` roots | Work: every job read and wrote the lake through them |
| SSM and Apache HTTP clients on the driver | Present: the ATS and HRIS jobs read the salt |
| The cap and the sizing | Accepted, once a job starts with no more executors than its maximum |
| boto3 through `aws login` | Only with botocore's `crt` extra (awscrt), now a dependency |
| S3A conditional writes | Not tried; HADOOP-19256 lists them for 3.4.2: T4.3c |

Five changes came out of it, each in its own commit:

1. **`boto3[crt]`.** botocore signs in through an `aws login` profile only with awscrt; without it
   every cloud command stopped before reaching AWS. Shubh approved it as a main dependency. The
   session now resolves its credentials when it is made, so such a failure is one line.
2. **One executor to start.** EMR Serverless starts three executors by default and refused the
   first job: three is more than its maximum of two. Jobs now start with one, and dynamic
   allocation adds the second when tasks wait.
3. **A client token per submit.** The token was the entry script's hash, so the same spec submitted
   again after that refusal would have got the refused run back.
4. **Billed usage once reported.** EMR fills a run's billed usage in some seconds after the run
   ends; submit printed zeros for the first run that worked. It now reads the run again until EMR
   reports it, for up to a minute.
5. **Stop the application before destroying it.** CloudFormation refuses to delete a started
   application, and one stays started for its 15 idle minutes after a job: the reset between the
   two chains left HirestreamCompute in DELETE_FAILED. `make cloud-destroy` now runs
   `infra/stop-emr.sh` first, which stops it and waits, and refuses while a job runs. `aws-status`
   also skips a TERMINATED application and its job runs, which the tagging index keeps listing for
   a while after the destroy.

Billing: a small job bills EMR's minimum, a minute of the driver and one executor (0.100 vCPU-hours,
0.400 GB-hours, $0.006). The dev chain's seven jobs billed 3.04 vCPU-hours and 12.17 GB-hours,
$0.18, near COST.md's $0.21 for T4.6's bulk run; job board silver, the largest, took 1.06
vCPU-hours. The session's actual cost is in COST.md.

## Amendment: Flex as an option (T4.3c, 2026-12-17)
Shubh asked for EMR Serverless Flex as an opt-in on `cloud submit`, standard staying the default.
`--flex` sets `flexExecution.enabled` on `StartJobRun` (botocore 1.45 and later; the bump came
with it), and the result line says whether EMR ran the job on Flex, from `GetJobRun`. What Flex
is, from AWS's documentation read on 2026-12-17:

- Executors run on spare capacity at about 60% off; the driver stays on standard capacity.
- An executor can be reclaimed with two minutes' notice, and Spark reruns its tasks.
- A job fails if no executor joins within 20 minutes; EMR never falls back to standard.
- Flex executors must have 4 vCPU or more. `cloud submit --flex` refuses smaller ones before
  calling AWS (ours have 4).
- `billedResourceUtilization` doesn't separate Flex usage from standard, so the session tally
  prices every vCPU-hour at the standard rate: an upper bound for a Flex run.
- Flex counts against the account's maximum concurrent Flex vCPUs (L-1F2073CE, 16), and the
  application's maximum capacity covers both kinds.

Standard stays the default because a chain's jobs run one after another, and a job waiting 20
minutes for spare capacity and then failing costs more time than Flex saves money at this size.
T4.3d runs the dev chain on Flex to compare time and cost with T4.3b's standard run.

**Measured in T4.3d (2026-12-18, around 08:00 UTC):** the dev chain's seven jobs on Flex against
T4.3b's seven on standard, same lake, same sizing; times from EMR's `createdAt`, `startedAt` and
`endedAt`:

| | Standard (T4.3b) | Flex (T4.3d) |
|---|---|---|
| Every job's outputs | | The same counts, gold rows and gate results |
| Running, all seven | 1,329 s | 1,346 s |
| Submit to start, the first four (application started) | 57 to 158 s | 71 to 85 s |
| Submit to end, all seven | 1,948 s | 2,118 s, three of them cold starts (below) |
| Billed | 3.041 vCPU-h, 12.17 GB-h ($0.184) | 2.962 vCPU-h, 11.85 GB-h ($0.180 at the standard rate) |

Flex found executors at once every time; nothing waited for capacity. The last three Flex jobs
started cold, 144 to 161 s, because the laptop slept between jobs and the application stopped
after its 15 idle minutes (NOTES 2026-12-18). The billed usage reads the same either way, so what
Flex saved shows only on the bill: about $0.08 of the $0.18 if the 60% applies to everything but
the driver (estimated from the driver's 2 vCPU over each job's running time). One morning's
capacity says nothing about a busy afternoon, so standard stays the default; T4.6 decides whether
its bulk run asks for Flex.

The storage check job (`cloud submit check`, ADR-0061) joins silver, gold and dq: it takes no
arguments and needs no salt.

## Alternatives considered
- **Arguments instead of a spec file.** `entryPointArguments` could carry the options, but the
  checks of a gate are a nested structure, and a gate's arguments would then need quoting rules.
  The file is also a record on S3.
- **A wheel instead of a zip.** It carries metadata, but needs a build backend at submit time,
  and `--py-files` puts a wheel on the path as a zip anyway. A virtualenv archive (venv-pack)
  would let EMR install dependencies; there are none to install.
- **The salt in Secrets Manager.** $0.40 a secret a month and a charge per call, for a value
  SSM's standard tier keeps encrypted for free.
- **The salt in the job's environment or the spec.** `GetJobRun` returns the submit parameters,
  and the spec sits in S3: both would expose it.
- **boto3 on EMR** (a vendored zip or a custom image). It isn't in the release, a custom image
  bills its own registry, and the SDK the driver already runs reads the parameter.
- **A local Spark writing the extract to S3,** ADR-0021's first idea: hadoop-aws jars of the right
  version and AWS credentials inside a laptop JVM, for a step that needs neither locally.
  Uploading what landed keeps the extract unchanged.
- **HEAD per object to skip what is there.** The bronze deny refuses it for the admin user, as it
  should, and listing is one request per 1,000 keys.

## Consequences
- **Nothing ran in AWS in T4.3.** T4.3b was the first cloud session (its answers are in the
  amendment above): it checked what only a run can, each printed by the run itself or
  `cloud submit`:
  - the Python version on `emr-spark-8.1.0` (ADR-0002 expects 3.11);
  - whether EMR's own `spark.driver.extraJavaOptions` survive ours (ADR-0018);
  - that `s3a://` roots work on EMR 8 (ADR-0018);
  - that the SDK's SSM client and Apache HTTP client are on the driver's classpath;
  - that the application takes ADR-0059's cap, and the sizing fits it;
  - that boto3 signs in through the `aws login` profile;
  - the Hadoop version, and whether its S3A supports conditional writes.
- **Publishing stays check-then-replace on S3** until that answer is in. One writer per source
  holds in T4.3b: each job runs alone. Before T4.6 runs the chain in the cloud, the pointer and
  the run register (ADR-0024, ADR-0054) publish with `If-None-Match` and `If-Match`, through S3A
  if it supports them (HADOOP-19256 lists conditional create for 3.4.2, EMR's version), or through
  the JVM's S3 client if not: T4.3c.
- **Laptop steps that read bronze in the cloud** (ADR-0058: the HRIS landing check, the live
  tail's replay) are T4.6's, where they run. T4.3's commands never read bronze: upload compares by
  listing.
- `put-salt`'s parameter outlives `make cloud-destroy`, like the budgets: a lake keeps one salt
  forever, and a standard parameter is free. `aws-status` doesn't count it as left over.
- The ATS and HRIS jobs on EMR record the salt's fingerprint in the cloud lake's
  `state/pii/salt.json` on their first run, as locally; the same `.env` gives the same hashes.
- `make test` covers submit, wait, cancel, upload and the salt against moto and botocore's
  Stubber, and the entry point in process on the shared Spark session; no test reaches AWS.

## References
- [EMR Serverless: Flex execution](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/jobs-flex-execution.html)
- [EMR Serverless: using Python libraries](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/using-python-libraries.html)
- [EMR Serverless API: StartJobRun](https://docs.aws.amazon.com/emr-serverless/latest/APIReference/API_StartJobRun.html)
- [EMR Serverless: Spark jobs and their default properties](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/jobs-spark.html)
- [EMR Serverless: logging](https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/logging.html)
- [Systems Manager: SecureString parameters and AWS KMS](https://docs.aws.amazon.com/systems-manager/latest/userguide/secure-string-parameter-kms-encryption.html)
- [Amazon S3 API: Object (the ETag)](https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.html)
