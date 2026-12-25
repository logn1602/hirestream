"""The gold side of a load (ADR-0032): live versions, partitions, batches, CSV and checksums."""

import json
import re
import shutil
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from hirestream.transforms.common.lake import LakePaths
from hirestream.warehouse import gold_files
from hirestream.warehouse.gold_files import WHOLE, DqAttempt, LocalLake
from tests.unit.warehouse.gold_lake import write_gold

T1 = datetime(2025, 3, 1, 10, 0, 0, 123456, tzinfo=UTC)


def lake(root: Path) -> LocalLake:
    return LocalLake.at(LakePaths.from_root(root))


def test_a_table_is_read_from_its_live_version(tmp_path: Path) -> None:
    write_gold(tmp_path, "dim_source_channel", "v1", [{"channel_key": 1}, {"channel_key": 2}])
    table = gold_files.live_table(lake(tmp_path), "dim_source_channel")
    assert (table.version, table.partition_by, table.rows, list(table.partitions)) == (
        "v1",
        None,
        2,
        [WHOLE],
    )
    assert table.folder == str(tmp_path / "gold" / "dim_source_channel" / "_v_v1")
    before = table.partitions[WHOLE].fingerprint
    assert (
        gold_files.live_table(lake(tmp_path), "dim_source_channel").partitions[WHOLE].fingerprint
        == before
    )
    old = Path(table.partitions[WHOLE].files[0])
    shutil.move(old, old.with_name("part-1.parquet"))  # gold rewrote it: a new file, same rows
    assert (
        gold_files.live_table(lake(tmp_path), "dim_source_channel").partitions[WHOLE].fingerprint
        != before
    )


def test_a_partitioned_table_has_a_partition_per_date(tmp_path: Path) -> None:
    rows = [
        {"event_id": f"e{n}", "event_date_key": d}
        for n, d in enumerate((20250301, 20250301, 20250302))
    ]
    write_gold(tmp_path, "fct_jobboard_event", "v1", rows)
    table = gold_files.live_table(lake(tmp_path), "fct_jobboard_event")
    assert table.partition_by == "event_date_key"
    assert {v: p.rows for v, p in table.partitions.items()} == {"20250301": 2, "20250302": 1}
    # The files' own columns, in their order: the partition column is in the folder names.
    files = tuple(c for c in table.columns if c != "event_date_key")
    assert {p.columns for p in table.partitions.values()} == {frozenset({files})}
    batch = next(gold_files.batches(table, ["20250302"]))
    assert batch.schema.names == table.columns  # gold's order, the partition column filled in
    assert (
        batch.to_pylist()[0]["event_id"] == "e2"
        and batch.to_pylist()[0]["event_date_key"] == 20250302
    )


def test_without_a_live_version_there_is_nothing_to_load(tmp_path: Path) -> None:
    with pytest.raises(gold_files.GoldFilesError, match=re.escape("gold.dim_date has no live")):
        gold_files.live_table(lake(tmp_path), "dim_date")


def test_only_a_local_lake_is_loaded_from() -> None:
    with pytest.raises(gold_files.GoldFilesError, match="the Postgres load reads a local lake"):
        LocalLake.at(LakePaths.from_root("s3a://bucket/lake"))


def test_csv_keeps_a_null_and_an_empty_string_apart(tmp_path: Path) -> None:
    rows = [
        {"channel_key": 1, "channel": "", "channel_group": None},
        {"channel_key": 2, "channel": 'say "hi",\nthen go', "channel_group": "x"},
    ]
    write_gold(tmp_path, "dim_source_channel", "v1", rows)
    table = gold_files.live_table(lake(tmp_path), "dim_source_channel")
    text = gold_files.csv(next(gold_files.batches(table))).decode()
    assert text == '"1","",\n"2","say ""hi"",\nthen go","x"\n'


def test_a_checksum_sums_what_a_coercion_would_change(tmp_path: Path) -> None:
    rows: list[dict[str, Any]] = [
        {
            "event_id": "ab",
            "event_ts_utc": T1,
            "is_internal": True,
            "requisition_sk": -1,
            "event_date_key": 20250301,
        },
        {
            "event_id": "c",
            "event_ts_utc": None,
            "is_internal": False,
            "requisition_sk": 5,
            "event_date_key": 20250302,
        },
    ]
    write_gold(tmp_path, "fct_jobboard_event", "v1", rows)
    table = gold_files.live_table(lake(tmp_path), "fct_jobboard_event")
    found = gold_files.checksum(table)
    micros = int(T1.timestamp() * 1_000_000)
    assert found["event_id"] == [2, 3]  # characters
    assert found["event_ts_utc"] == [1, micros & gold_files.MICROS_BITS]
    assert found["is_internal"] == [2, 1]  # trues
    assert found["requisition_sk"] == [2, gold_files.BIGINT_BITS + 5]  # -1's low 20 bits, and 5
    assert found["event_date_key"] == [2, 20250301 + 20250302]
    assert found["employee_sk"] == [0, 0]  # all null
    assert gold_files.checksum(table, ["20250302"])["event_id"] == [1, 1]


def test_a_date_sums_its_days(tmp_path: Path) -> None:
    write_gold(tmp_path, "dim_date", "v1", [{"date_key": 19700102, "date": date(1970, 1, 2)}])
    found = gold_files.checksum(gold_files.live_table(lake(tmp_path), "dim_date"))
    assert found["date"] == [1, 1]


def test_an_empty_partitioned_table_has_no_partitions(tmp_path: Path) -> None:
    write_gold(tmp_path, "fct_jobboard_event", "v1", [])  # no rows: no folder at all
    table = gold_files.live_table(lake(tmp_path), "fct_jobboard_event")
    assert (table.partitions, table.rows, list(gold_files.batches(table))) == ({}, 0, [])


def test_a_dq_attempt_reads_as_its_results_and_the_attempt(tmp_path: Path) -> None:
    results = "ops/dq_results/r1/silver/a1"
    (tmp_path / results).mkdir(parents=True)
    rows = pa.table({"run_id": ["r1"], "check_id": ["S-JB-01"], "status": ["pass"]})
    pq.write_table(rows, tmp_path / results / "part-0.parquet")
    for run, layer, attempt, where in (
        ("r1", "silver", "a1", results),
        ("r1", "silver", "a2", "ops/dq_results/r1/silver/a2"),  # recorded, with no results
        ("r0", "gold", "a9", "ops/dq_results/r0/gold/a9"),
    ):
        record = tmp_path / "state" / "dq_runs" / run / layer / f"{attempt}.json"
        record.parent.mkdir(parents=True, exist_ok=True)
        record.write_text(json.dumps({"results": where}))
        (record.parent / f".{attempt}.json.crc").write_text("")  # Hadoop's, beside its files
    first, second = DqAttempt("r1", "silver", "a1"), DqAttempt("r1", "silver", "a2")
    assert gold_files.dq_attempts(lake(tmp_path)) == [DqAttempt("r0", "gold", "a9"), first, second]
    (batch,) = gold_files.dq_results(lake(tmp_path), first)
    assert batch.schema.names == ["run_id", "check_id", "status", "attempt"]
    assert batch.to_pylist() == [
        {"run_id": "r1", "check_id": "S-JB-01", "status": "pass", "attempt": "a1"}
    ]
    assert list(gold_files.dq_results(lake(tmp_path), second)) == []


def test_a_lake_no_gate_ran_on_has_no_dq_attempts(tmp_path: Path) -> None:
    assert gold_files.dq_attempts(lake(tmp_path)) == []


def test_a_lake_on_another_file_system_reads_the_same(tmp_path: Path) -> None:
    """Redshift's load reads gold on S3 through pyarrow (ADR-0062): the same partitions, files,
    fingerprints, rows and checksums as the local lake, from paths under a bucket-like base."""
    import pyarrow.fs as pafs

    rows = [
        {"event_id": f"e{n}", "event_date_key": d, "event_ts_utc": T1}
        for n, d in enumerate((20250301, 20250301, 20250302))
    ]
    write_gold(tmp_path, "fct_jobboard_event", "v1", rows)
    local = gold_files.live_table(lake(tmp_path), "fct_jobboard_event")
    bucket = pafs.SubTreeFileSystem(str(tmp_path.parent), pafs.LocalFileSystem())
    remote_lake = gold_files.FileSystemLake(
        LakePaths.from_root("s3a://bucket-x"), bucket, tmp_path.name
    )
    remote = gold_files.live_table(remote_lake, "fct_jobboard_event")
    assert remote.folder == f"{tmp_path.name}/gold/fct_jobboard_event/_v_v1"
    assert remote.partitions.keys() == local.partitions.keys()
    for value, part in remote.partitions.items():
        same = local.partitions[value]
        assert (part.rows, part.fingerprint) == (same.rows, same.fingerprint)
        assert part.sizes == same.sizes
        assert list(part.files) == [f.removeprefix(f"{tmp_path.parent}/") for f in same.files]
    assert gold_files.checksum(remote) == gold_files.checksum(local)
    assert remote_lake.exists("state/current/gold/fct_jobboard_event.json")
    assert not remote_lake.exists("state/current/gold/dim_date.json")
