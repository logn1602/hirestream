"""EMR Serverless's entry point, run in process on the shared session (ADR-0060): the job spec
becomes the same calls the local commands make, with the same lines printed."""

import dataclasses
import re
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from hirestream import emr_main, jobs
from hirestream.cloud.jobspec import JobSpec
from hirestream.config import load_dq_checks
from hirestream.dq.spec import CheckSpec
from hirestream.transforms.common.lake import Lake
from hirestream.transforms.common.session import SparkSettings
from tests.pii import TEST_SALT
from tests.unit.transforms.ats_bronze import candidate, land
from tests.unit.transforms.bronze import event_at, put_object, view_at

STARTED = datetime(2025, 3, 2, 1, tzinfo=UTC)
PARAMETER = "/hirestream/pii-salt"


@pytest.fixture
def emr_lake(lake: Lake, monkeypatch: pytest.MonkeyPatch) -> Iterator[Lake]:
    """The shared lake fixture with one scheduling and one job board object, no Slack webhook,
    and the entry point's session factory replaced by the shared session (it would otherwise
    set the spec's shuffle partitions on the session every test uses)."""
    monkeypatch.delenv("HIRESTREAM_SLACK_WEBHOOK", raising=False)
    hour = datetime(2025, 3, 1, 10, tzinfo=UTC)
    put_object(lake, hour, [event_at(hour), '{"broken'])
    put_object(lake, hour, [view_at(hour), view_at(hour), view_at(hour)], source="jobboard")
    yield lake


def run(spark: SparkSession, lake: Lake, job: str, args: dict[str, Any], **changes: Any) -> int:
    spec = JobSpec(
        job=job,
        run_id=changes.pop("run_id", f"emr-{job}"),
        as_of=changes.pop("as_of", "2025-03-02T00:00:00Z"),
        lake_root=lake.paths.root,
        region="us-east-1",
        shuffle_partitions=2,
        args=args,
        **changes,
    )
    seen: list[SparkSettings] = []

    def session(settings: SparkSettings) -> SparkSession:
        seen.append(settings)
        return spark

    code = emr_main.main(
        spec.to_json(),
        session=session,
        now=lambda: STARTED,
        read_parameter=reader,
    )
    assert [(s.mode, s.app_name, s.shuffle_partitions) for s in seen] == [("emr", spec.name, 2)]
    return code


def reader(spark: SparkSession, name: str, region: str) -> str:
    assert (name, region) == (PARAMETER, "us-east-1")
    return TEST_SALT


DAY_2 = datetime(2025, 3, 2, 10, tzinfo=UTC)
SCHEDULING = {"source": "scheduling", "mode": "bulk", "window_hours": 48}


def test_silver_runs_from_a_spec_as_it_does_from_the_cli(
    spark: SparkSession, emr_lake: Lake, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(spark, emr_lake, "silver", SCHEDULING, run_id="emr-1") == 0
    out = capsys.readouterr().out
    assert out.startswith(
        "emr_main: silver-scheduling, run emr-1, as of 2025-03-02T00:00:00Z; python 3.11."
    )
    assert f"spark {spark.version}, hadoop 3." in out
    assert "aws sdk unknown" in out  # local Spark has no AWS SDK
    first = out.splitlines()[0]  # Spark puts its module options before the pipeline's
    assert re.search(r"driver java options -D.* -Duser\.timezone=UTC$", first)
    assert "run_id=emr-1 source=scheduling mode=bulk as_of=2025-03-02T00:00:00Z" in out
    assert "lines: 2 · written: 1 · duplicates: 0 · quarantined: 1 (MALFORMED_JSON 1)" in out
    assert "version: emr-1 (published)" in out
    record = emr_lake.read_json("state/touched_partitions/emr-1/scheduling.json")
    assert record["run_id"] == "emr-1"


def test_stream_silver_lists_by_arrival_when_the_spec_says_when(
    spark: SparkSession, emr_lake: Lake, capsys: pytest.CaptureFixture[str]
) -> None:
    """A simulated day that arrived months later, as through Kinesis (ADR-0065)."""
    assert run(spark, emr_lake, "silver", SCHEDULING, run_id="emr-b") == 0
    put_object(emr_lake, datetime(2026, 12, 27, 15, tzinfo=UTC), [event_at(DAY_2)])
    day = {"source": "scheduling", "mode": "incremental", "window_hours": 48}
    as_of = "2025-03-03T00:00:00Z"
    assert run(spark, emr_lake, "silver", day, run_id="emr-n", as_of=as_of) == 0
    assert "objects: 0" in capsys.readouterr().out  # by the as-of alone, nothing is found
    arrival = {**day, "arrived_by": "2026-12-27T15:42:10Z"}
    assert run(spark, emr_lake, "silver", arrival, run_id="emr-a", as_of=as_of) == 0
    out = capsys.readouterr().out
    assert f"mode=incremental as_of={as_of} arrived_by=2026-12-27T15:42:10Z" in out
    assert "objects: 1 · lines: 1 · written: 1" in out
    assert "touched: 1 event_date partition (2025-03-02 .. 2025-03-02)" in out


def test_ats_silver_hashes_with_the_salt_from_ssm(
    spark: SparkSession, lake: Lake, capsys: pytest.CaptureFixture[str]
) -> None:
    rows = {"candidates": [candidate("c1", "ann@x.example", datetime(2025, 3, 1))]}
    land(lake, datetime(2025, 3, 2, tzinfo=UTC), rows, mode="full")
    args = {"source": "ats", "mode": "incremental", "window_hours": 48}
    code = run(
        spark, lake, "silver", args, as_of="2025-03-03T00:00:00Z", pii_salt_parameter=PARAMETER
    )
    captured = capsys.readouterr()
    assert code == 0, captured.err
    assert "run_id=emr-silver source=ats mode=incremental" in captured.out
    assert "ats_candidates: 1 row (1 read, 0 superseded)" in captured.out
    assert TEST_SALT not in captured.out + captured.err


@pytest.mark.parametrize(
    ("salt", "parameter", "message"),
    [
        ("tiny-salt", PARAMETER, f"the PII salt in SSM parameter {PARAMETER}: the PII salt is 9"),
        (TEST_SALT, None, "run silver --source hris: the spec names no salt"),
    ],
)
def test_without_a_usable_salt_hashing_jobs_stop(
    spark: SparkSession,
    lake: Lake,
    capsys: pytest.CaptureFixture[str],
    salt: str,
    parameter: str | None,
    message: str,
) -> None:
    args = {"source": "hris", "mode": "incremental", "window_hours": 48}

    def stub(spark: SparkSession, name: str, region: str) -> str:
        return salt

    spec = JobSpec("silver", "r", "2025-03-03T00:00:00Z", lake.paths.root, "us-east-1", 2, args)
    spec = dataclasses.replace(spec, pii_salt_parameter=parameter)
    code = emr_main.main(spec.to_json(), session=lambda _: spark, read_parameter=stub)
    err = capsys.readouterr().err
    assert code == 1
    assert message in err
    assert "tiny-salt" not in err


def test_the_jvm_without_the_aws_sdk_says_so(spark: SparkSession) -> None:
    with pytest.raises(jobs.JobError, match="SSM client is not on the driver's classpath"):
        emr_main.read_secure_parameter(spark, PARAMETER, "us-east-1")


def test_gold_runs_from_a_spec(
    spark: SparkSession, emr_lake: Lake, capsys: pytest.CaptureFixture[str]
) -> None:
    args = {
        "tables": ["dim_source_channel"],
        "mode": "incremental",
        "reprocess_days": 7,
        "interviewer_soft_cap": 4,
    }
    assert run(spark, emr_lake, "gold", args, run_id="emr-gold") == 0
    out = capsys.readouterr().out
    assert "run_id=emr-gold mode=incremental as_of=2025-03-02T00:00:00Z" in out
    assert "dim_source_channel: 6 rows · version emr-gold (published)" in out


def test_the_storage_check_runs_from_a_spec(
    spark: SparkSession, lake: Lake, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(spark, lake, "check", {}, run_id="emr-check") == 0
    out = capsys.readouterr().out
    assert "/lake; " in out and "LocalFileSystem, conditional create absent" in out
    assert "ok: a second create of a key is refused" in out
    assert "skipped: conditional replaces; a local lake has one writer (ADR-0061)" in out
    assert out.rstrip().endswith("storage check: passed")
    assert not lake.exists(lake.paths.state("checks", "emr-check"))


def checks(layer: str, *ids: str) -> list[dict[str, Any]]:
    specs = load_dq_checks(Path("config/dq/checks.yaml"))
    return [dataclasses.asdict(s) for s in specs if s.layer == layer and (not ids or s.id in ids)]


@pytest.fixture
def board_lake(spark: SparkSession, emr_lake: Lake) -> Lake:
    """emr_lake with its job board silver built, and the generator's window recorded."""
    board = {"source": "jobboard", "mode": "bulk", "window_hours": 48}
    assert run(spark, emr_lake, "silver", board, run_id="board-1") == 0
    window = {"sim_start": "2025-01-01", "sim_end": "2025-03-31"}  # S-JB-04 reads :sim_start
    emr_lake.write_new_json("_runs/backfill/manifest.json", {"window": window})
    return emr_lake


def test_a_gate_passes_from_a_spec(
    spark: SparkSession, board_lake: Lake, capsys: pytest.CaptureFixture[str]
) -> None:
    args = {"layer": "silver", "checks": checks("silver", "S-JB-01", "S-JB-04")}
    capsys.readouterr()
    assert run(spark, board_lake, "dq", args, run_id="dq-1") == 0
    out = capsys.readouterr().out
    assert "S-JB-01 silver.jobboard_events: pass 0 (threshold 0)" in out
    assert "checks: 2 · pass 2 · warn 0 · fail 0" in out


def test_a_gate_whose_blocking_check_failed_exits_1(
    spark: SparkSession, board_lake: Lake, capsys: pytest.CaptureFixture[str]
) -> None:
    failing = CheckSpec(
        "S-JB-90",
        "silver",
        "silver.jobboard_events",
        "row_count_min",
        "error",
        True,
        "at least ten events",
        {"fail": 10},
    )
    args = {"layer": "silver", "checks": [dataclasses.asdict(failing)]}
    assert run(spark, board_lake, "dq", args, run_id="dq-2") == 1
    captured = capsys.readouterr()
    assert "S-JB-90 silver.jobboard_events: fail 3 (threshold 10)" in captured.out
    assert "DQ FAIL (blocking) S-JB-90 silver.jobboard_events" in captured.err
    assert "dq run: 1 blocking check failed: S-JB-90 (silver.jobboard_events)" in captured.err


@pytest.mark.parametrize(("held", "code"), [(3, 0), (2, 1)])
def test_the_warehouse_gate_judges_the_counts_the_spec_brings(
    spark: SparkSession,
    board_lake: Lake,
    capsys: pytest.CaptureFixture[str],
    held: int,
    code: int,
) -> None:
    against_lake = CheckSpec(
        "X-90",
        "warehouse",
        "warehouse.counts",
        "reconciliation",
        "error",
        True,
        "the warehouse holds the lake's events",
        {
            "tables": ["silver.jobboard_events"],
            "sql": "SELECT w.table_name, w.rows AS left, s.n AS right FROM warehouse_counts w "
            "CROSS JOIN (SELECT count(*) AS n FROM silver_jobboard_events) s",
        },
    )
    args = {
        "layer": "warehouse",
        "checks": [dataclasses.asdict(against_lake)],
        "counts": {"jobboard_events": held},
    }
    assert run(spark, board_lake, "dq", args, run_id=f"dq-w{held}") == code
    outcome = "pass 0" if code == 0 else "fail 1"
    assert f"X-90 warehouse.counts: {outcome} (threshold 0)" in capsys.readouterr().out


def test_a_job_that_stops_on_its_inputs_exits_1(
    spark: SparkSession, emr_lake: Lake, capsys: pytest.CaptureFixture[str]
) -> None:
    args = {"layer": "gold", "checks": checks("gold")}
    assert run(spark, emr_lake, "dq", args, run_id="dq-3") == 1
    assert "dq run: no live version of gold.dim_employee, " in capsys.readouterr().err


def test_checks_the_spec_garbled_stop_the_gate(
    spark: SparkSession, emr_lake: Lake, capsys: pytest.CaptureFixture[str]
) -> None:
    args = {"layer": "silver", "checks": [{"id": "S-JB-01", "colour": "red"}]}
    assert run(spark, emr_lake, "dq", args) == 1
    assert "dq run: the spec's checks: " in capsys.readouterr().err


def test_a_spec_it_cant_read_exits_2(capsys: pytest.CaptureFixture[str]) -> None:
    assert emr_main.main("{}") == 2
    assert "emr_main: job spec: " in capsys.readouterr().err


def test_a_package_outside_a_zip_needs_no_unpacking() -> None:
    assert emr_main.unpack_home() is None
