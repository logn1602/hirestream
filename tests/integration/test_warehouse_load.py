"""The load protocol against a real Postgres (SPEC §11, ADR-0032): a first load, a load with
nothing new, a merge, a date gold rewrote reloaded alone, and a warehouse that drifted from its
Parquet failing the load and keeping its data."""

from __future__ import annotations

import shutil
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
import pytest

from hirestream.transforms.common.lake import LakePaths
from hirestream.warehouse import load
from hirestream.warehouse.gold_files import LocalLake
from tests.pg import integration
from tests.unit.warehouse.gold_lake import write_gold

pytestmark = [pytest.mark.integration, integration]

T1 = datetime(2025, 3, 1, 10, 0, 0, 123456, tzinfo=UTC)
BOARD = "fct_jobboard_event"


@pytest.fixture
def wh(fresh_db: str) -> Iterator[psycopg.Connection[Any]]:
    with psycopg.connect(fresh_db, autocommit=True) as conn:
        conn.execute("SET TIME ZONE 'UTC'")
        yield conn


def run(
    conn: psycopg.Connection[Any], root: Path, tables: list[str], run_id: str, **kw: Any
) -> load.Run:
    return load.load(conn, LocalLake.at(LakePaths.from_root(root)), tables, run_id, **kw)


def select(conn: psycopg.Connection[Any], query: str) -> list[tuple[Any, ...]]:
    return conn.execute(query.encode()).fetchall()


def events(*dates: int) -> list[dict[str, Any]]:
    return [
        {"event_id": f"e{d}-{n}", "event_date_key": d, "event_ts_utc": T1}
        for d in dates
        for n in range(2)
    ]


def test_a_first_load_copies_every_value_and_verifies_it(
    tmp_path: Path, wh: psycopg.Connection[Any]
) -> None:
    channels = [
        {"channel_key": 1, "channel": "", "channel_group": None},
        {"channel_key": -2, "channel": 'a "quoted", line\nbreak', "channel_group": "x"},
    ]
    write_gold(tmp_path, "dim_source_channel", "v1", channels)
    interview = {
        "interview_id": "I1",
        "interviewer_employee_id": "E1",
        "feedback_latency_hours": 0.1,
        "scheduled_start_utc": T1,
        "feedback_within_24h": True,
    }
    write_gold(tmp_path, "fct_interview", "v1", [interview])
    write_gold(tmp_path, BOARD, "v1", events(20250301, 20250302))
    result = run(wh, tmp_path, ["dim_source_channel", "fct_interview", BOARD], "r1")
    assert [(t.table, t.status, t.strategy, t.rows) for t in result.tables] == [
        ("dim_source_channel", "loaded", "merge", 2),
        ("fct_interview", "loaded", "replace", 1),
        (BOARD, "loaded", "partitions", 4),
    ]
    assert select(
        wh, "SELECT channel_key, channel, channel_group FROM gold.dim_source_channel ORDER BY 1"
    ) == [
        (-2, 'a "quoted", line\nbreak', "x"),
        (1, "", None),  # an empty string stays one, and a null stays null
    ]
    assert select(
        wh,
        "SELECT feedback_latency_hours, scheduled_start_utc, feedback_within_24h"
        " FROM gold.fct_interview",
    ) == [(0.1, T1, True)]
    assert select(wh, "SELECT table_name, status FROM ops.load_audit ORDER BY started_at") == [
        ("dim_source_channel", "loaded"),
        ("fct_interview", "loaded"),
        (BOARD, "loaded"),
    ]
    assert select(
        wh, f"SELECT partition_value FROM ops.load_state WHERE table_name = '{BOARD}' ORDER BY 1"
    ) == [
        ("20250301",),
        ("20250302",),
    ]


def test_a_load_with_nothing_new_changes_nothing(
    tmp_path: Path, wh: psycopg.Connection[Any]
) -> None:
    write_gold(tmp_path, BOARD, "v1", events(20250301))
    run(wh, tmp_path, [BOARD], "r1")
    again = run(wh, tmp_path, [BOARD], "r2")
    assert [(t.status, t.rows) for t in again.tables] == [("unchanged", 2)]
    assert select(wh, "SELECT status FROM ops.load_audit WHERE run_id = 'r2'") == [("unchanged",)]


def test_a_new_dimension_version_is_merged(tmp_path: Path, wh: psycopg.Connection[Any]) -> None:
    def rows(*pairs: tuple[int, str]) -> list[dict[str, Any]]:
        return [{"channel_key": k, "channel": c} for k, c in pairs]

    write_gold(tmp_path, "dim_source_channel", "v1", rows((1, "a"), (2, "b"), (3, "c")))
    run(wh, tmp_path, ["dim_source_channel"], "r1")
    before = select(wh, "SELECT xmin::text FROM gold.dim_source_channel WHERE channel_key = 1")
    write_gold(tmp_path, "dim_source_channel", "v2", rows((1, "a"), (2, "B"), (4, "d")))
    run(wh, tmp_path, ["dim_source_channel"], "r2")
    assert select(wh, "SELECT channel_key, channel FROM gold.dim_source_channel ORDER BY 1") == [
        (1, "a"),
        (2, "B"),
        (4, "d"),
    ]
    after = select(wh, "SELECT xmin::text FROM gold.dim_source_channel WHERE channel_key = 1")
    assert before == after  # an unchanged row isn't rewritten


def test_only_the_dates_gold_rewrote_are_reloaded(
    tmp_path: Path, wh: psycopg.Connection[Any]
) -> None:
    write_gold(tmp_path, BOARD, "v1", events(20250301, 20250302, 20250303))
    run(wh, tmp_path, [BOARD], "r1")
    before = select(
        wh, "SELECT xmin::text FROM gold.fct_jobboard_event WHERE event_date_key = 20250301"
    )
    folder = tmp_path / "gold" / BOARD / "_v_v1"
    shutil.rmtree(folder / "event_date_key=20250302")
    shutil.rmtree(folder / "event_date_key=20250303")  # gone from gold
    changed = [{"event_id": "new", "event_date_key": 20250302}, *events(20250304)]
    write_gold(tmp_path, BOARD, "v1", changed, file="part-1")
    result = run(wh, tmp_path, [BOARD], "r2")
    (found,) = result.tables
    assert (found.partitions_loaded, found.partitions_dropped, found.rows_staged, found.rows) == (
        2,
        1,
        3,
        5,
    )
    assert select(
        wh, "SELECT event_date_key, count(*) FROM gold.fct_jobboard_event GROUP BY 1 ORDER BY 1"
    ) == [
        (20250301, 2),
        (20250302, 1),
        (20250304, 2),
    ]
    assert (
        select(wh, "SELECT xmin::text FROM gold.fct_jobboard_event WHERE event_date_key = 20250301")
        == before
    )


def test_a_warehouse_that_drifted_fails_the_load_and_keeps_its_data(
    tmp_path: Path, wh: psycopg.Connection[Any]
) -> None:
    write_gold(tmp_path, BOARD, "v1", events(20250301, 20250302))
    run(wh, tmp_path, [BOARD], "r1")
    wh.execute("DELETE FROM gold.fct_jobboard_event WHERE event_id = 'e20250301-0'")  # drift
    folder = tmp_path / "gold" / BOARD / "_v_v1"
    shutil.rmtree(folder / "event_date_key=20250302")
    write_gold(
        tmp_path, BOARD, "v1", [{"event_id": "fresh", "event_date_key": 20250302}], file="part-1"
    )
    # The load would leave 2 rows (3 after the drift, less date 2's two, plus its one) against 3.
    with pytest.raises(load.LoadError, match="2 rows in the warehouse, 3 in the Parquet"):
        run(wh, tmp_path, [BOARD], "r2")
    # Rolled back: date 2 still holds what the last good load put there.
    assert select(
        wh,
        "SELECT event_id FROM gold.fct_jobboard_event WHERE event_date_key = 20250302 ORDER BY 1",
    ) == [
        ("e20250302-0",),
        ("e20250302-1",),
    ]
    assert select(wh, "SELECT status FROM ops.load_audit WHERE run_id = 'r2'") == [("mismatch",)]
    assert select(wh, "SELECT DISTINCT run_id FROM ops.load_state") == [("r1",)]
    recovered = run(wh, tmp_path, [BOARD], "r3", full=True)  # the way back: RUNBOOK
    assert [(t.status, t.rows) for t in recovered.tables] == [("loaded", 3)]
    assert select(wh, "SELECT event_id FROM gold.fct_jobboard_event ORDER BY 1") == [
        ("e20250301-0",),  # the row the drift took is back
        ("e20250301-1",),
        ("fresh",),
    ]


def test_the_load_command_says_what_it_did(
    tmp_path: Path, fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from hirestream.cli import app
    from hirestream.config import PipelineConfig
    from tests.cli import cli_runner, plain

    write_gold(tmp_path, "dim_source_channel", "v1", [{"channel_key": 1}])
    write_gold(tmp_path, BOARD, "v1", events(20250301, 20250302))
    config = PipelineConfig(env="local", lake_root=str(tmp_path), dq_checks=Path("x"))
    monkeypatch.setattr("hirestream.config.load_pipeline_config", lambda: config)
    monkeypatch.setenv("HIRESTREAM_WAREHOUSE_DSN", fresh_db)
    runner = cli_runner()
    args = ["load", "--tables", f"{BOARD},dim_source_channel", "--run-id"]
    first = runner.invoke(app, [*args, "c1"])
    assert first.exit_code == 0, first.output
    out = plain(first.output)
    assert out.startswith("run_id=c1 target=postgres warehouse=")
    assert "dim_source_channel: merged, 1 row (version v1) · verified" in out
    assert f"{BOARD}: 2 dates loaded, 0 dropped, 4 rows (version v1) · verified" in out
    again = plain(runner.invoke(app, [*args, "c2"]).output)
    assert f"{BOARD}: unchanged, 4 rows (version v1)" in again
    assert out.index("dim_source_channel") < out.index(BOARD)  # gold's order, whatever was asked


def test_the_warehouse_gate_and_its_results_reach_the_warehouse(
    tmp_path: Path, fresh_db: str, monkeypatch: pytest.MonkeyPatch, spark: Any
) -> None:
    """X-04 counts the warehouse against gold's Parquet (ADR-0033), and the gate copies its own
    result into ops.dq_results, a failure included, so the next load has none to bring
    (ADR-0037)."""
    from hirestream.cli import app
    from hirestream.config import PipelineConfig, SparkConfig
    from hirestream.transforms import gold
    from tests.cli import cli_runner, plain

    for name in gold.TABLES:
        write_gold(tmp_path, name, "v1", [])
    write_gold(tmp_path, "dim_date", "v1", [{"date_key": 1}, {"date_key": 2}])
    checks = Path(__file__).parents[2] / "config" / "dq" / "checks.yaml"
    config = PipelineConfig(
        env="local",
        lake_root=str(tmp_path),
        dq_checks=checks,
        spark=SparkConfig(master="local[2]", shuffle_partitions=2),
    )
    monkeypatch.setattr("hirestream.config.load_pipeline_config", lambda: config)
    monkeypatch.setenv("HIRESTREAM_WAREHOUSE_DSN", fresh_db)
    monkeypatch.delenv("HIRESTREAM_SLACK_WEBHOOK", raising=False)
    runner = cli_runner()
    first = runner.invoke(app, ["load", "--run-id", "l1"])
    assert first.exit_code == 0, first.output
    assert "dq results: 0 attempts loaded" in plain(first.output)
    gate = ["dq", "run", "--layer", "warehouse", "--as-of", "2025-03-02T00:00:00Z", "--run-id"]
    passed = runner.invoke(app, [*gate, "w1"])
    assert passed.exit_code == 0, passed.output
    assert "X-04 warehouse.counts: pass 0 (threshold 0)" in plain(passed.output)
    assert "dq results: 1 attempt copied to the warehouse" in plain(passed.output)
    second = runner.invoke(app, ["load", "--run-id", "l2"])
    assert "dq results: 0 attempts loaded" in plain(second.output)
    with psycopg.connect(fresh_db, autocommit=True) as conn:
        found = select(
            conn, "SELECT run_id, layer, check_id, status, observed_value FROM ops.dq_results"
        )
        conn.execute(b"DELETE FROM gold.dim_date WHERE date_key = 1")
    assert found == [("w1", "warehouse", "X-04", "pass", 0.0)]
    failed = runner.invoke(app, [*gate, "w2"])
    assert failed.exit_code == 1
    assert "X-04 warehouse.counts: fail 1 (threshold 0)" in plain(failed.output)
    assert "dq results: 1 attempt copied to the warehouse" in plain(failed.output)
    with psycopg.connect(fresh_db, autocommit=True) as conn:
        statuses = select(conn, "SELECT run_id, status FROM ops.dq_results ORDER BY run_id")
    assert statuses == [("w1", "pass"), ("w2", "fail")]
