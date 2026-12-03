"""`hirestream doctor` (ADR-0044): can this machine run the pipeline? It runs the same checks
wherever the CLI runs: a checkout, the Airflow image, CI. Each check reports one line, and any
failure exits 1.

It reads the pipeline config, starts the pipeline's own Spark session, and connects to the
databases when asked to. The only thing it writes is a temporary file in the lake root, removed at
once, because only a write shows that the folder is writable.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import tempfile
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from importlib import metadata
from pathlib import Path
from typing import TYPE_CHECKING, Any

from hirestream import contracts, resources, versions
from hirestream.config import PipelineConfig, PipelineConfigError, load_pipeline_config
from hirestream.generator import ats_sink
from hirestream.warehouse import load, metrics

if TYPE_CHECKING:
    from hirestream.transforms.common.session import SparkSettings

GENERATOR_CONFIG = Path("config/generator/base.yaml")
_JAVA_VERSION = re.compile(r'version "(?P<major>\d+)(?:\.(?P<minor>\d+))?')


@dataclass(frozen=True)
class Finding:
    check: str
    ok: bool
    detail: str

    def line(self) -> str:
        return f"{'ok' if self.ok else 'FAIL':<5} {self.check:<13} {self.detail}"


def java_binary(environ: Mapping[str, str]) -> Path | None:
    """The `java` Spark's launcher starts: `$JAVA_HOME/bin/java`, else `java` on PATH."""
    if java_home := environ.get("JAVA_HOME"):
        return Path(java_home) / "bin" / "java"
    found = shutil.which("java", path=environ.get("PATH", ""))
    return Path(found) if found else None


def check_java(environ: Mapping[str, str] | None = None) -> Finding:
    environ = os.environ if environ is None else environ
    java = java_binary(environ)
    if java is None or not java.is_file():
        return Finding("java", False, f"no java at {java}" if java else "no JAVA_HOME, no java")
    try:
        done = subprocess.run(
            [str(java), "-version"], capture_output=True, text=True, timeout=60, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return Finding("java", False, f"{java} -version: {exc}")
    output = (done.stderr or done.stdout).strip()
    first = output.splitlines()[0] if output else ""
    match = _JAVA_VERSION.search(first)
    if done.returncode != 0 or match is None:
        return Finding("java", False, f"{java} -version: {first or f'exit {done.returncode}'}")
    major = int(match["major"])
    if major == 1 and match["minor"]:  # 1.8 is Java 8
        major = int(match["minor"])
    ok = major == versions.JAVA_MAJOR
    want = "" if ok else f", want {versions.JAVA_MAJOR}"
    return Finding("java", ok, f"{first} ({java}){want}")


def check_pyspark() -> Finding:
    try:
        found = metadata.version("pyspark")
    except metadata.PackageNotFoundError:
        return Finding("pyspark", False, "not installed")
    if found != versions.SPARK_VERSION:
        return Finding("pyspark", False, f"{found}, pinned {versions.SPARK_VERSION}")
    return Finding("pyspark", True, f"{found}, as pinned")


def shipped_files(config: PipelineConfig | None) -> list[Path]:
    """What the package reads beside itself (under `HIRESTREAM_HOME`) and from the working
    directory (the configs, as in a checkout)."""
    beside = [contracts.CONTRACTS_DIR, ats_sink.DDL, load.DDL, metrics.METRICS]
    from_cwd = [GENERATOR_CONFIG, *([config.dq_checks] if config is not None else [])]
    return [*beside, *from_cwd]


def check_files(paths: Iterable[Path], home: Path) -> Finding:
    missing = [str(path) for path in paths if not path.exists()]
    if missing:
        return Finding("files", False, f"missing: {', '.join(missing)} (home {home})")
    return Finding("files", True, f"contracts/ and sql/ under {home}, config/ in {Path.cwd()}")


def check_lake(root: str) -> Finding:
    """The lake root exists and takes a file. An object-store root isn't checked here."""
    if not root.startswith("file:"):
        return Finding("lake", True, f"{root}: not a local folder, not checked")
    folder = Path(root.removeprefix("file:"))
    if not folder.is_dir():
        return Finding("lake", False, f"{folder} is not a folder")
    try:
        handle, name = tempfile.mkstemp(prefix=".doctor-", dir=folder)
        os.close(handle)
        os.unlink(name)
    except OSError as exc:
        return Finding("lake", False, f"{folder} is not writable: {exc.strerror or exc}")
    return Finding("lake", True, f"{folder} is writable")


def check_spark(settings: SparkSettings) -> Finding:
    """The pipeline's session runs a JVM job and a job on a Python worker (PYSPARK_PYTHON)."""
    from pyspark.sql import functions as F

    from hirestream.transforms.common.session import build_spark_session

    try:
        spark = build_spark_session(settings)
        total = spark.range(1000).agg(F.sum("id")).first()
        squares = spark.sparkContext.parallelize(range(4), 2).map(lambda n: n * n).sum()
    except Exception as exc:  # a doctor reports what broke instead of raising it
        message = str(exc).strip().splitlines()
        return Finding("spark", False, f"{type(exc).__name__}: {message[0] if message else ''}")
    if total is None or total[0] != 499500 or squares != 14:
        return Finding("spark", False, f"wrong results: {total}, {squares}")
    return Finding("spark", True, f"Spark {spark.version} ran a JVM job and a Python worker")


def check_database(
    check: str,
    dsn: str | None,
    describe: Callable[[str], str],
    connect: Callable[..., Any] | None = None,
) -> Finding:
    if dsn is None:
        return Finding(check, False, "not configured (the .env keys, or its DSN variable)")
    import psycopg

    connect = psycopg.connect if connect is None else connect
    try:
        with connect(dsn, connect_timeout=10) as conn:
            conn.execute("SELECT 1")
    except psycopg.Error as exc:
        reason = str(exc).strip().splitlines()
        return Finding(check, False, f"{describe(dsn)}: {reason[0] if reason else exc}")
    return Finding(check, True, describe(dsn))


def run(*, databases: bool, environ: Mapping[str, str] | None = None) -> list[Finding]:
    environ = os.environ if environ is None else environ
    findings = [check_java(environ), check_pyspark()]
    config: PipelineConfig | None = None
    try:
        config = load_pipeline_config(environ=environ)
    except PipelineConfigError as exc:
        findings.append(Finding("config", False, str(exc)))
    else:
        findings.append(Finding("config", True, f"HIRESTREAM_ENV={config.env}"))
    findings.append(check_files(shipped_files(config), resources.home(environ)))
    if config is not None:
        findings.append(check_lake(config.lake_paths().root))
        findings.append(check_spark(config.spark_settings(app_name="doctor")))
    if databases:
        from hirestream.generator.ats_db import describe as describe_ats
        from hirestream.generator.ats_db import resolve_ats_dsn
        from hirestream.warehouse import connect

        findings.append(check_database("ats-db", resolve_ats_dsn(environ), describe_ats))
        findings.append(
            check_database("warehouse-db", connect.resolve_dsn(environ), connect.describe)
        )
    return findings
