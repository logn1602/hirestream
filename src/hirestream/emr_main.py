"""The entry point of the pipeline's jobs on EMR Serverless (ADR-0060).

`hirestream cloud submit` resolves a job on the laptop into a `JobSpec`, writes a small script that
holds it and calls `main`, and ships the package as a zip with `--py-files`. Here the spec becomes
the same calls `hirestream run silver`, `run gold` and `dq run` make locally (`hirestream.jobs`).
Standard library, pyspark and the package's Spark code only (ADR-0018): EMR Serverless has no
pydantic, PyYAML or boto3, so the config and the checks arrive resolved, and the PII salt is read
from SSM Parameter Store through the AWS SDK for Java that the cluster already runs.

Exit codes: 0 when the job finished, 1 when it stopped on an error it expects or a blocking check
failed, 2 when the spec can't be run. EMR Serverless marks a run FAILED on any code but 0.
"""

from __future__ import annotations

import os
import platform
import sys
import tempfile
import zipfile
import zipimport
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, cast

from hirestream import jobs, resources
from hirestream.cloud.jobspec import JobSpec, JobSpecError

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from hirestream.dq.spec import Layer
    from hirestream.transforms.common.manifest import Mode
    from hirestream.transforms.common.session import SparkSettings

HOME_IN_ZIP: Final = "hirestream_home/"  # contracts/ beside the package, inside the zip
ParameterReader = Callable[["SparkSession", str, str], str]
SessionFactory = Callable[["SparkSettings"], "SparkSession"]


def main(
    spec_text: str,
    *,
    read_parameter: ParameterReader | None = None,
    session: SessionFactory | None = None,
    now: Callable[[], datetime] | None = None,
) -> int:
    """Run the job `spec_text` describes. `read_parameter`, `session` and `now` are seams for
    tests; on EMR they are the JVM's SSM client, a new session and the clock."""
    try:
        spec = JobSpec.from_json(spec_text)
    except JobSpecError as exc:
        _warn(f"emr_main: {exc}")
        return 2
    unpack_home()  # before anything imports hirestream.contracts, which reads it at import
    from hirestream.transforms.common.lake import Lake, LakePaths
    from hirestream.transforms.common.lineage import RunContext
    from hirestream.transforms.common.session import SparkSettings, build_spark_session

    settings = SparkSettings(
        mode="emr",
        app_name=spec.name,
        shuffle_partitions=spec.shuffle_partitions,
        extra_confs=dict(spec.spark_confs),
    )
    spark = (session or build_spark_session)(settings)
    started = (now or (lambda: datetime.now(UTC)))()
    print(f"emr_main: {spec.name}, run {spec.run_id}, as of {spec.as_of}; {describe(spark)}")
    try:
        lake = Lake(spark, LakePaths.from_root(spec.lake_root))
        context = RunContext(spec.run_id, started)
        return _run(spec, lake, context, read_parameter or read_secure_parameter)
    except jobs.JobError as exc:
        _warn(str(exc))
        return 1
    finally:
        if session is None:  # a session main started; a test's shared one stays up
            spark.stop()


def _run(spec: JobSpec, lake: Any, context: Any, read_parameter: ParameterReader) -> int:
    as_of = datetime.fromisoformat(spec.as_of)
    args = spec.args
    if spec.job == "silver":
        source = str(args["source"])
        key = _pii_key(spec, lake.spark, read_parameter) if source in jobs.HASHED_SOURCES else None
        arrived_by = args.get("arrived_by")
        jobs.silver(
            lake,
            source,
            context,
            mode=cast("Mode", args["mode"]),
            as_of=as_of,
            window_hours=int(args["window_hours"]),
            key=key,
            echo=print,
            arrived_by=None if arrived_by is None else datetime.fromisoformat(arrived_by),
        )
        return 0
    if spec.job == "check":
        return 1 if jobs.storage_check(lake, context.run_id, echo=print) else 0
    if spec.job == "gold":
        tables = args["tables"]
        jobs.gold(
            lake,
            context,
            tables=None if tables is None else [str(t) for t in tables],
            mode=str(args["mode"]),
            as_of=as_of,
            reprocess_days=int(args["reprocess_days"]),
            interviewer_soft_cap=int(args["interviewer_soft_cap"]),
            echo=print,
        )
        return 0
    from hirestream.dq import tables as dq_tables
    from hirestream.dq.spec import CheckSpec

    try:
        specs = [CheckSpec(**check) for check in args["checks"]]
    except (TypeError, ValueError) as exc:
        raise jobs.JobError(f"dq run: the spec's checks: {exc}") from exc
    provided = {}
    if (counts := args.get("counts")) is not None:  # the warehouse's, counted on the laptop
        name = "warehouse.counts"
        provided[name] = lake.spark.createDataFrame(list(counts.items()), dq_tables.PROVIDED[name])
    result = jobs.dq(
        lake,
        specs,
        layer=cast("Layer", args["layer"]),
        run_id=context.run_id,
        as_of=as_of,
        provided=provided,
        echo=print,
    )
    jobs.send_dq_alerts(result, _warn)
    if (blocked := jobs.blocked_message(result)) is not None:
        _warn(blocked)
        return 1
    return 0


def _pii_key(spec: JobSpec, spark: SparkSession, read_parameter: ParameterReader) -> Any:
    from hirestream.transforms.common.pii import PiiKey, PiiKeyError

    name = spec.pii_salt_parameter
    if name is None:
        raise jobs.JobError(f"run silver --source {spec.args['source']}: the spec names no salt")
    salt = read_parameter(spark, name, spec.region)
    try:
        return PiiKey(salt)
    except PiiKeyError as exc:  # its messages never include the salt
        raise jobs.JobError(f"the PII salt in SSM parameter {name}: {exc}") from exc


def read_secure_parameter(spark: SparkSession, name: str, region: str) -> str:
    """An SSM SecureString's decrypted value, read with the AWS SDK for Java v2 in the driver's
    JVM under the job role. The value is returned, never printed; an error names the parameter
    and the SDK's complaint, which can't contain a value the call never returned."""
    from hirestream.transforms.common.session import jvm

    aws = jvm(spark).software.amazon.awssdk
    if _missing(aws.services.ssm.SsmClient):
        raise jobs.JobError("the AWS SDK's SSM client is not on the driver's classpath")
    try:
        client = (
            aws.services.ssm.SsmClient.builder()
            .region(aws.regions.Region.of(region))
            # S3A uses the Apache client, so it is on the classpath; naming it avoids the SDK's
            # refusal to choose when it finds more than one HTTP implementation.
            .httpClientBuilder(aws.http.apache.ApacheHttpClient.builder())
            .build()
        )
    except Exception as exc:  # py4j's errors; pyspark code may not import py4j (ADR-0018)
        raise jobs.JobError(f"cannot start an SSM client in the JVM: {_named(exc)}") from exc
    try:
        request = (
            aws.services.ssm.model.GetParameterRequest.builder()
            .name(name)
            .withDecryption(True)
            .build()
        )
        return str(client.getParameter(request).parameter().value())
    except Exception as exc:
        raise jobs.JobError(f"cannot read SSM parameter {name}: {_named(exc)}") from exc
    finally:
        client.close()


def describe(spark: SparkSession) -> str:
    """The versions a run ran on, and the driver's Java options: what T4.3b checks against
    ADR-0002, ADR-0018 (EMR's own Java options) and ADR-0024 (S3A's conditional writes)."""
    from hirestream.transforms.common.session import jvm

    def probe(read: Callable[[], Any]) -> str:
        try:
            value = read()
        except Exception:  # a setting or method this runtime lacks
            return "unknown"
        return "unknown" if _missing(value) else str(value)

    view = jvm(spark)
    conf = spark.sparkContext.getConf()
    parts = {
        "python": platform.python_version(),
        "spark": spark.version,
        "hadoop": probe(lambda: view.org.apache.hadoop.util.VersionInfo.getVersion()),
        "aws sdk": probe(lambda: view.software.amazon.awssdk.core.util.VersionInfo.SDK_VERSION),
        "driver java options": probe(lambda: conf.get("spark.driver.extraJavaOptions", "")),
    }
    return ", ".join(f"{name} {value}" for name, value in parts.items())


def unpack_home() -> Path | None:
    """When the package runs from a zip (`--py-files`), extract the files that ship beside it
    (`hirestream_home/`) to a temporary folder and point `HIRESTREAM_HOME` at it, since
    `resources.home()` finds them beside a checkout, not inside an archive. Returns that folder,
    or None when the package is a plain directory or `HIRESTREAM_HOME` is already set."""
    if os.environ.get(resources.HOME_ENV):
        return None
    import hirestream

    loader = hirestream.__spec__.loader if hirestream.__spec__ else None
    if not isinstance(loader, zipimport.zipimporter):
        return None
    target = Path(tempfile.mkdtemp(prefix="hirestream-home-"))
    with zipfile.ZipFile(loader.archive) as archive:
        members = [m for m in archive.namelist() if m.startswith(HOME_IN_ZIP)]
        archive.extractall(target, members)
    home = target / HOME_IN_ZIP.rstrip("/")
    os.environ[resources.HOME_ENV] = str(home)
    return home


def _missing(value: Any) -> bool:
    """Whether py4j answered with a package: what it gives for a class the JVM doesn't have."""
    return type(value).__name__ == "JavaPackage"


def _named(exc: BaseException) -> str:
    """The error's type and its first two lines: py4j's first line names only the call, its
    second the Java exception and its message."""
    lines = [line.strip(" :") for line in str(exc).splitlines() if line.strip(" :")]
    return " ".join([f"{type(exc).__name__}:", *lines[:2]]) if lines else type(exc).__name__


def _warn(line: str) -> None:
    print(line, file=sys.stderr)
