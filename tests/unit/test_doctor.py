"""`hirestream doctor` (ADR-0044): one line per check, exit 1 on any failure."""

from __future__ import annotations

import stat
from importlib import metadata
from pathlib import Path
from typing import Any

import psycopg
import pytest
from pyspark.sql import SparkSession

from hirestream import doctor, versions
from hirestream.cli import app
from tests.cli import cli_runner, plain
from tests.conftest import TEST_SPARK

runner = cli_runner()
REPO = Path(__file__).resolve().parents[2]


def fake_java(home: Path, first_line: str, code: int = 0) -> Path:
    """A `java` that prints `first_line` to stderr, as `java -version` does."""
    java = home / "bin" / "java"
    java.parent.mkdir(parents=True)
    java.write_text(f"#!/bin/sh\necho '{first_line}' >&2\nexit {code}\n")
    java.chmod(java.stat().st_mode | stat.S_IXUSR)
    return java


def test_java_17_passes(tmp_path: Path) -> None:
    java = fake_java(tmp_path, 'openjdk version "17.0.21.1" 2026-11-17')
    found = doctor.check_java({"JAVA_HOME": str(tmp_path)})
    assert found.ok
    assert found.detail == f'openjdk version "17.0.21.1" 2026-11-17 ({java})'


@pytest.mark.parametrize(
    "first_line", ['openjdk version "21.0.5" 2024-10-15', 'java version "1.8.0_421"']
)
def test_another_java_fails(tmp_path: Path, first_line: str) -> None:
    fake_java(tmp_path, first_line)
    found = doctor.check_java({"JAVA_HOME": str(tmp_path)})
    assert not found.ok
    assert found.detail.endswith(f"want {versions.JAVA_MAJOR}")


def test_no_java_or_a_broken_one_fails(tmp_path: Path) -> None:
    assert doctor.check_java({"PATH": str(tmp_path)}) == doctor.Finding(
        "java", False, "no JAVA_HOME, no java"
    )
    missing = doctor.check_java({"JAVA_HOME": str(tmp_path / "none")})
    assert not missing.ok and missing.detail.startswith("no java at")
    fake_java(tmp_path, "Error: could not open lib/jvm.cfg", code=1)
    broken = doctor.check_java({"JAVA_HOME": str(tmp_path)})
    assert not broken.ok and broken.detail.endswith("could not open lib/jvm.cfg")


def test_java_on_path_when_java_home_is_unset(tmp_path: Path) -> None:
    java = fake_java(tmp_path, 'openjdk version "17.0.21" 2026-10-21')
    assert doctor.java_binary({"PATH": str(java.parent)}) == java
    assert doctor.check_java({"PATH": str(java.parent)}).ok


def test_pyspark_must_be_the_pin(monkeypatch: pytest.MonkeyPatch) -> None:
    assert doctor.check_pyspark() == doctor.Finding(
        "pyspark", True, f"{versions.SPARK_VERSION}, as pinned"
    )
    monkeypatch.setattr(versions, "SPARK_VERSION", "9.9.9")
    assert doctor.check_pyspark() == doctor.Finding(
        "pyspark", False, f"{metadata.version('pyspark')}, pinned 9.9.9"
    )


def test_files_names_what_is_missing(tmp_path: Path) -> None:
    present = doctor.shipped_files(None)
    assert doctor.check_files(present, REPO).ok
    found = doctor.check_files([*present, tmp_path / "sql" / "metrics"], tmp_path)
    assert not found.ok
    assert found.detail == f"missing: {tmp_path / 'sql' / 'metrics'} (home {tmp_path})"


def test_lake_must_be_a_writable_folder(tmp_path: Path) -> None:
    assert doctor.check_lake(f"file:{tmp_path}") == doctor.Finding(
        "lake", True, f"{tmp_path} is writable"
    )
    assert list(tmp_path.iterdir()) == []  # the probe is gone
    assert not doctor.check_lake(f"file:{tmp_path / 'none'}").ok
    tmp_path.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        found = doctor.check_lake(f"file:{tmp_path}")
    finally:
        tmp_path.chmod(stat.S_IRWXU)
    assert not found.ok and "not writable" in found.detail
    assert doctor.check_lake("s3a://bucket/lake").ok


def test_spark_runs_a_jvm_job_and_a_python_worker(spark: SparkSession) -> None:
    found = doctor.check_spark(TEST_SPARK)  # joins the tests' running session
    assert found == doctor.Finding(
        "spark", True, f"Spark {spark.version} ran a JVM job and a Python worker"
    )


def test_a_spark_that_cannot_start_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    from hirestream.transforms.common import session

    def no_gateway(settings: Any) -> None:
        raise RuntimeError("Java gateway process exited before sending its port number\nmore")

    monkeypatch.setattr(session, "build_spark_session", no_gateway)
    assert doctor.check_spark(TEST_SPARK) == doctor.Finding(
        "spark", False, "RuntimeError: Java gateway process exited before sending its port number"
    )


class FakeConnection:
    def __enter__(self) -> FakeConnection:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, query: str) -> None:
        assert query == "SELECT 1"


def test_a_database_must_answer() -> None:
    dsn = "host=ats-db port=5432 dbname=ats user=u password=secret"

    def describe(dsn: str) -> str:
        return "ats-db:5432/ats"

    def refused(dsn: str, **kwargs: Any) -> None:
        raise psycopg.OperationalError("connection refused\n\tIs the server running?")

    assert doctor.check_database("ats-db", None, describe).detail.startswith("not configured")
    assert doctor.check_database("ats-db", dsn, describe, refused) == doctor.Finding(
        "ats-db", False, "ats-db:5432/ats: connection refused"
    )
    found = doctor.check_database("ats-db", dsn, describe, lambda dsn, **kw: FakeConnection())
    assert found == doctor.Finding("ats-db", True, "ats-db:5432/ats")
    assert "secret" not in found.line()


def test_run_skips_the_lake_and_spark_without_a_config(tmp_path: Path) -> None:
    findings = doctor.run(databases=True, environ={"HIRESTREAM_ENV": "nowhere"})
    assert [f.check for f in findings] == [
        "java",
        "pyspark",
        "config",
        "files",
        "ats-db",
        "warehouse-db",
    ]
    assert [f.check for f in findings if not f.ok] == ["java", "config", "ats-db", "warehouse-db"]


def test_the_command_prints_a_line_per_check_and_fails_on_any(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    findings = [doctor.Finding("java", True, "17"), doctor.Finding("lake", False, "read-only")]
    asked: list[bool] = []

    def fake_run(*, databases: bool) -> list[doctor.Finding]:
        asked.append(databases)
        return findings

    monkeypatch.setattr(doctor, "run", fake_run)
    result = runner.invoke(app, ["doctor", "--databases"])
    assert result.exit_code == 1
    assert result.stdout.splitlines() == [
        "ok    java          17",
        "FAIL  lake          read-only",
    ]
    assert "doctor: 1 of 2 checks failed" in plain(result.stderr)
    assert asked == [True]
    findings.pop()
    result = runner.invoke(app, ["doctor"])
    assert result.exit_code == 0
    assert result.stdout.splitlines()[-1] == "doctor: 1 of 1 checks passed"
    assert asked == [True, False]
