"""The load into Redshift (ADR-0062): plan, manifest and COPY, the staged rows' check, and the
publish step's statements, against a fake warehouse that answers from the files COPY was given
(moto's S3 holds the manifest; the lake is local files under a bucket-like folder)."""

import io
import json
import re
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import boto3
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

from hirestream.cloud import redshift_load
from hirestream.cloud.aws import CloudError
from hirestream.cloud.redshift import DataApi, StatementError
from hirestream.cloud.redshift_load import Target
from hirestream.transforms import gold
from hirestream.transforms.common.lake import LakePaths
from hirestream.warehouse import gold_files
from hirestream.warehouse.gold_files import WHOLE
from hirestream.warehouse.load import DQ_HELD, LoadError, Plan
from tests.unit.cloud.conftest import DEPLOYMENT
from tests.unit.warehouse.dq_lake import write_attempt
from tests.unit.warehouse.gold_lake import write_gold

BUCKET = DEPLOYMENT.lake_bucket
ROLE = "arn:aws:iam::000000000000:role/hirestream-redshift-copy"
TARGET = Target(BUCKET, ROLE)
T1 = datetime(2025, 3, 1, 10, 0, 0, 123456, tzinfo=UTC)
NOW = datetime(2025, 3, 3, 0, 0, tzinfo=UTC)
CHANNELS = [
    {"channel_key": 1, "channel": "referral", "channel_group": "referral"},
    {"channel_key": 2, "channel": "jobboard", "channel_group": None},
]
EVENTS = [
    {"event_id": f"e{n}", "event_date_key": d, "event_ts_utc": T1.replace(day=d % 100)}
    for n, d in enumerate((20250301, 20250301, 20250302))
]


class FakeWarehouse:
    """Answers `ops.load_state` from `state`, the DQ attempts held from `dq_held`, and a staging
    table's checksum from the files its last COPY listed, as an honest COPY would load them;
    `stage` can change that answer. A batch holding `fail_on` fails with `error`."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.state: dict[str, list[tuple[str, str, str]]] = {}
        self.dq_held: list[tuple[str, str, str]] = []
        self.batches: list[list[str]] = []
        self.runs: list[str] = []
        self.copied: dict[str, list[str]] = {}
        self.stage: Callable[[tuple[Any, ...]], tuple[Any, ...]] = lambda row: row
        self.fail_on: str | None = None
        self.error = ""

    def batch(self, statements: Sequence[str]) -> None:
        self.batches.append(list(statements))
        if self.fail_on and any(self.fail_on in s for s in statements):
            raise StatementError(self.error)
        for sql in statements:
            if found := re.match(r"DELETE FROM staging\.(\w+)$", sql):
                self.copied[found.group(1)] = []
            if found := re.match(r"COPY staging\.(\w+) FROM 's3://([^/]+)/(\S+)'", sql):
                body = boto3.client("s3").get_object(Bucket=found.group(2), Key=found.group(3))
                entries = json.loads(body["Body"].read())["entries"]
                self.copied[found.group(1)] = [e["url"].removeprefix("s3://") for e in entries]

    def run(self, sql: str) -> None:
        self.runs.append(sql)

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        if found := re.search(r"FROM ops\.load_state WHERE table_name = '(\w+)'", sql):
            return list(self.state.get(found.group(1), []))
        if sql == DQ_HELD:
            return list(self.dq_held)
        found = re.search(r"FROM staging\.(\w+)$", sql)
        assert found, sql
        return [self.stage(self._checksum(found.group(1)))]

    def _checksum(self, name: str) -> tuple[Any, ...]:
        schema = gold_files.arrow_schema(name)
        by = gold.TABLES[name].partition_by
        fields = [f for f in schema if f.name != by]
        files = [str(self.root / path) for path in self.copied.get(name, [])]
        rows = sum(pq.read_metadata(f).num_rows for f in files)
        row: list[Any] = [rows]
        for field in fields:
            columns = [pq.read_table(f, columns=[field.name]).column(0) for f in files]
            count = sum(len(c) - c.null_count for c in columns)
            total = sum(gold_files._sum(c.combine_chunks(), field.type) for c in columns)
            row += [count, total if count else None]
        return tuple(row)

    def loaded_state(self, name: str) -> list[tuple[str, str, str]]:
        """ops.load_state's rows for `name` as the last publish wrote them."""
        inserts = [s for b in self.batches for s in b if s.startswith("INSERT INTO ops.load_state")]
        found = []
        for values in re.findall(r"\(('[^)]*)\)", inserts[-1]):
            parts = [p.strip().strip("'") for p in values.split(", ")]
            if parts[0] == name:
                found.append((parts[1], parts[2], parts[3]))
        return found


@pytest.fixture
def warehouse(tmp_path: Path, fake_aws: None) -> FakeWarehouse:
    return FakeWarehouse(tmp_path)


def lake(root: Path) -> gold_files.FileSystemLake:
    fs = pafs.SubTreeFileSystem(str(root), pafs.LocalFileSystem())
    return gold_files.FileSystemLake(LakePaths.from_root(f"s3a://{BUCKET}"), fs, BUCKET)


def run_load(
    warehouse: FakeWarehouse, tables: Sequence[str], *, full: bool = False, run_id: str = "r1"
) -> Any:
    said: list[str] = []
    result = redshift_load.load(
        cast(DataApi, warehouse),
        boto3.client("s3"),
        lake(warehouse.root),
        tables,
        run_id,
        TARGET,
        full=full,
        echo=said.append,
        clock=lambda: NOW,
    )
    return result


def publishes(warehouse: FakeWarehouse) -> list[list[str]]:
    return [b for b in warehouse.batches if any(s.startswith("CALL ops.require_checks") for s in b)]


def test_a_first_load_stages_copies_checks_and_publishes(warehouse: FakeWarehouse) -> None:
    write_gold(warehouse.root / BUCKET, "dim_source_channel", "v1", CHANNELS)
    write_gold(warehouse.root / BUCKET, "fct_jobboard_event", "v1", EVENTS)
    result = run_load(warehouse, ["dim_source_channel", "fct_jobboard_event"])

    assert [
        (t.table, t.strategy, t.status, t.partitions_loaded, t.rows_staged, t.rows)
        for t in result.tables
    ] == [
        ("dim_source_channel", "merge", "loaded", 1, 2, 2),
        ("fct_jobboard_event", "partitions", "loaded", 2, 3, 3),
    ]
    ddl = warehouse.batches[0]
    assert ddl[0] == "CREATE SCHEMA IF NOT EXISTS gold" and len(ddl) <= 40

    # the manifest lists every file with its size, under loads/<run id>/
    body = boto3.client("s3").get_object(Bucket=BUCKET, Key="loads/r1/fct_jobboard_event.manifest")
    entries = json.loads(body["Body"].read())["entries"]
    table = gold_files.live_table(lake(warehouse.root), "fct_jobboard_event")
    assert entries == [
        {"url": f"s3://{path}", "mandatory": True, "meta": {"content_length": size}}
        for value in ("20250301", "20250302")
        for path, size in zip(
            table.partitions[value].files, table.partitions[value].sizes, strict=True
        )
    ]
    stage = warehouse.batches[3]
    assert stage == [
        "DELETE FROM staging.fct_jobboard_event",
        f"COPY staging.fct_jobboard_event FROM 's3://{BUCKET}/loads/r1/fct_jobboard_event.manifest'"
        f" IAM_ROLE '{ROLE}' FORMAT AS PARQUET MANIFEST",
    ]

    merge, events = publishes(warehouse)
    assert merge[0] == (
        "DELETE FROM ops.load_checks WHERE run_id = 'r1' AND table_name = 'dim_source_channel'"
    )
    assert merge[1] == (
        "MERGE INTO gold.dim_source_channel USING staging.dim_source_channel AS s"
        " ON dim_source_channel.channel_key = s.channel_key"
        " WHEN MATCHED THEN UPDATE SET channel = s.channel, channel_group = s.channel_group"
        " WHEN NOT MATCHED THEN INSERT (channel_key, channel, channel_group)"
        " VALUES (s.channel_key, s.channel, s.channel_group)"
    )
    assert merge[2] == (
        "DELETE FROM gold.dim_source_channel WHERE channel_key NOT IN"
        " (SELECT channel_key FROM staging.dim_source_channel)"
    )
    assert merge[4] == "CALL ops.require_checks('r1', 'dim_source_channel')"
    assert merge[-1] == "DELETE FROM staging.dim_source_channel"
    assert events[1] == "DELETE FROM gold.fct_jobboard_event"  # a first load: the whole table
    assert events[2].startswith("INSERT INTO gold.fct_jobboard_event (event_id, event_ts_utc, ")
    assert events[2].endswith(
        "CAST(TO_CHAR(event_ts_utc AT TIME ZONE 'UTC', 'YYYYMMDD') AS integer)"
        " FROM staging.fct_jobboard_event"
    )
    assert "WHERE" not in events[3]  # checked over the whole table
    assert "CAST('event_date_key' AS varchar(256))" in events[3]
    assert warehouse.loaded_state("fct_jobboard_event") == [
        (v, "v1", table.partitions[v].fingerprint) for v in ("20250301", "20250302")
    ]
    audit = events[-2]
    assert audit.startswith("INSERT INTO ops.load_audit")
    assert "'loaded', 2, 0, 3, 3, 3, " in audit
    assert json.loads(re.search(r"'(\{.*\})'", audit).group(1)) == gold_files.checksum(table)  # type: ignore[union-attr]
    assert warehouse.runs[-2:] == [
        "ANALYZE gold.dim_source_channel",
        "ANALYZE gold.fct_jobboard_event",
    ]


def test_an_unchanged_table_is_only_audited(warehouse: FakeWarehouse) -> None:
    write_gold(warehouse.root / BUCKET, "dim_source_channel", "v1", CHANNELS)
    table = gold_files.live_table(lake(warehouse.root), "dim_source_channel")
    warehouse.state["dim_source_channel"] = [(WHOLE, "v1", table.partitions[WHOLE].fingerprint)]
    result = run_load(warehouse, ["dim_source_channel"])
    assert result.tables[0].status == "unchanged"
    assert len(warehouse.batches) == 1  # the DDL
    assert warehouse.runs[0].startswith("INSERT INTO ops.load_audit")
    assert "'unchanged', 0, 0, 0, 2, 2, NULL, NULL)" in warehouse.runs[0]
    full = run_load(warehouse, ["dim_source_channel"], full=True, run_id="r2")
    assert full.tables[0].status == "loaded"


def test_a_partitioned_table_reloads_only_its_changed_dates(warehouse: FakeWarehouse) -> None:
    write_gold(warehouse.root / BUCKET, "fct_jobboard_event", "v1", EVENTS)
    table = gold_files.live_table(lake(warehouse.root), "fct_jobboard_event")
    warehouse.state["fct_jobboard_event"] = [
        ("20250301", "v1", table.partitions["20250301"].fingerprint),
        ("20250302", "v1", "an older file"),
        ("20250228", "v1", "a date gold no longer has"),
    ]
    result = run_load(warehouse, ["fct_jobboard_event"])
    loaded = result.tables[0]
    assert (loaded.partitions_loaded, loaded.partitions_dropped, loaded.rows_staged) == (1, 1, 1)
    (publish,) = publishes(warehouse)
    assert (
        publish[1]
        == "DELETE FROM gold.fct_jobboard_event WHERE event_date_key IN (20250302, 20250228)"
    )
    checks = publish[3]
    assert checks.count(" WHERE event_date_key IN (20250302)") == len(table.columns)
    assert (
        "CAST('rows' AS varchar(256)), CAST(count(*) AS varchar(256)),"
        " CAST('3' AS varchar(256)) FROM gold.fct_jobboard_event UNION ALL" in checks
    )
    staged = warehouse.copied["fct_jobboard_event"]
    assert staged == []  # emptied by the publish step, after its one file


def test_a_staged_mismatch_leaves_gold_alone_and_is_audited(warehouse: FakeWarehouse) -> None:
    write_gold(warehouse.root / BUCKET, "dim_source_channel", "v1", CHANNELS)
    warehouse.stage = lambda row: (*row[:4], row[4] - 1, *row[5:])  # a string one shorter
    with pytest.raises(LoadError) as raised:
        run_load(warehouse, ["dim_source_channel"])
    assert str(raised.value) == (
        "gold.dim_source_channel: staging.dim_source_channel does not match its Parquet: "
        "channel: 2 values summing to 15 staged, 2 summing to 16 in the Parquet"
    )
    assert publishes(warehouse) == []
    assert (
        ", 'mismatch', 0, 0, 0, 2, NULL, NULL, 'staging.dim_source_channel does not match"
        in warehouse.runs[-1]
    )


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (
            "statement 5 of 9 failed: ERROR: gold.x does not match its Parquet: rows is 1",
            "mismatch",
        ),
        ("statement 2 of 9 failed: ERROR: permission denied for schema gold", "failed"),
    ],
)
def test_a_failed_publish_is_audited_by_why(
    warehouse: FakeWarehouse, error: str, status: str
) -> None:
    write_gold(warehouse.root / BUCKET, "dim_source_channel", "v1", CHANNELS)
    warehouse.fail_on, warehouse.error = "CALL ops.require_checks", error
    with pytest.raises(LoadError, match=re.escape(f"gold.dim_source_channel: {error}")):
        run_load(warehouse, ["dim_source_channel"])
    assert f", '{status}', 0, 0, 0, 2, NULL, NULL, " in warehouse.runs[-1]
    assert not any(r.startswith("ANALYZE") for r in warehouse.runs)


def test_a_failure_the_audit_cant_record_is_still_raised(warehouse: FakeWarehouse) -> None:
    write_gold(warehouse.root / BUCKET, "dim_source_channel", "v1", CHANNELS)
    warehouse.fail_on, warehouse.error = "CALL", "the sign-in expired"

    def refuse(sql: str) -> None:
        raise CloudError("cannot start a statement: expired")

    warehouse.run = refuse  # type: ignore[method-assign]
    with pytest.raises(LoadError, match="the sign-in expired"):
        run_load(warehouse, ["dim_source_channel"])


def test_files_whose_columns_dont_match_staging_are_not_copied(warehouse: FakeWarehouse) -> None:
    write_gold(warehouse.root / BUCKET, "dim_source_channel", "v1", CHANNELS)
    table = gold_files.live_table(lake(warehouse.root), "dim_source_channel")
    (path,) = table.partitions[WHOLE].files
    reordered = pq.read_table(warehouse.root / path).select(
        ["channel", "channel_key", "channel_group"]
    )
    pq.write_table(reordered, warehouse.root / path)
    with pytest.raises(
        LoadError,
        match=r"files have the columns channel, channel_key, channel_group; "
        r"staging\.dim_source_channel takes channel_key, channel, channel_group",
    ):
        run_load(warehouse, ["dim_source_channel"])
    assert len(warehouse.batches) == 1  # the DDL only: no COPY


def test_a_manifest_lists_only_files_in_the_lake_bucket() -> None:
    part = gold_files.Partition(WHOLE, ("other-bucket/gold/x.parquet",), (10,), 1, "fp")
    table = gold_files.GoldTable(
        "dim_date", "v1", "other-bucket/gold", None, {WHOLE: part}, pafs.LocalFileSystem()
    )
    with pytest.raises(LoadError, match="not in the lake bucket"):
        redshift_load.manifest(table, [WHOLE], BUCKET)


def copied_dq(run_id: str = "r1") -> pq.ParquetFile:
    body = boto3.client("s3").get_object(Bucket=BUCKET, Key=f"loads/{run_id}/dq_results.parquet")
    return pq.ParquetFile(io.BytesIO(body["Body"].read()))


def test_a_load_ends_by_copying_the_dq_attempts_the_warehouse_lacks(
    warehouse: FakeWarehouse,
) -> None:
    root = warehouse.root / BUCKET
    write_gold(root, "dim_source_channel", "v1", CHANNELS)
    sample = '[{"title": "a\\"b\\\\c\\n"}]'  # what `literal` refuses, so it goes through a file
    write_attempt(root, "r1", "silver", "a1", [{"check_id": "S-JB-01"}])
    write_attempt(
        root,
        "r1",
        "silver",
        "a2",
        [{"check_id": "S-JB-01", "status": "warn", "violations_sample": sample}],
    )
    write_attempt(root, "r1", "gold", "a3", [{"check_id": "G-01"}, {"check_id": "G-02"}])
    warehouse.dq_held = [("r1", "silver", "a1")]
    result = run_load(warehouse, ["dim_source_channel"])

    assert result.dq_attempts == 2
    assert warehouse.runs[-1] == (
        f"COPY ops.dq_results FROM 's3://{BUCKET}/loads/r1/dq_results.parquet'"
        f" IAM_ROLE '{ROLE}' FORMAT AS PARQUET"
    )
    found = copied_dq()
    assert tuple(found.schema_arrow.names) == redshift_load.DQ_TABLE_COLUMNS  # by position
    assert found.schema_arrow.field("executed_at").type == pa.timestamp("us", tz="UTC")
    rows = found.read().to_pylist()
    assert [(r["layer"], r["attempt"], r["check_id"]) for r in rows] == [
        ("gold", "a3", "G-01"),
        ("gold", "a3", "G-02"),
        ("silver", "a2", "S-JB-01"),
    ]
    assert rows[-1]["violations_sample"] == sample and rows[-1]["status"] == "warn"


def test_no_new_dq_attempt_copies_nothing(warehouse: FakeWarehouse) -> None:
    root = warehouse.root / BUCKET
    write_attempt(root, "r1", "silver", "a1", [{"check_id": "S-JB-01"}])
    warehouse.dq_held = [("r1", "silver", "a1")]
    api, s3 = cast(DataApi, warehouse), boto3.client("s3")
    assert redshift_load.load_dq_results(api, s3, lake(warehouse.root), "r2", TARGET) == 0
    assert warehouse.runs == []
    assert "Contents" not in s3.list_objects_v2(Bucket=BUCKET)


def test_a_long_dq_sample_is_cut_to_what_its_column_holds(warehouse: FakeWarehouse) -> None:
    long = "\N{GRINNING FACE}" * 20_000  # 4 bytes each: 80,000, and varchar(65535) counts bytes
    results = [{"check_id": "S-JB-01", "violations_sample": long}, {"check_id": "S-JB-02"}]
    write_attempt(warehouse.root / BUCKET, "r1", "silver", "a1", results)
    api, s3 = cast(DataApi, warehouse), boto3.client("s3")
    assert redshift_load.load_dq_results(api, s3, lake(warehouse.root), "r1", TARGET) == 1
    cut, none = copied_dq().read().column("violations_sample").to_pylist()
    assert none is None
    assert long.startswith(cut) and 65_000 < len(cut.encode("utf-8")) <= 65_535


def test_every_partitioned_table_has_its_partition_column_made() -> None:
    for name, spec in gold.TABLES.items():
        if spec.partition_by is not None:
            assert spec.partition_by in redshift_load.DERIVED.get(name, {}), name


def test_each_kind_has_a_projection() -> None:
    assert redshift_load.projection("b", "bigint") == "sum(((b % 1048576) + 1048576) % 1048576)"
    assert redshift_load.projection("t", "timestamp") == (
        "sum(((datediff(microsecond, TIMESTAMP '1970-01-01 00:00:00', t AT TIME ZONE 'UTC')"
        " % 1073741824) + 1073741824) % 1073741824)"
    )
    assert redshift_load.projection("f", "boolean") == "count(CASE WHEN f THEN 1 END)"
    kinds = {f.dataType.simpleString() for s in gold.TABLES.values() for f in s.schema.fields}
    assert all(redshift_load.projection("c", k) for k in kinds)


def test_a_double_is_checked_within_the_tolerance() -> None:
    table = SimpleNamespace(
        name="dim_requisition",
        rows=2,
        partition_by=None,
        columns=gold.TABLES["dim_requisition"].schema.fieldNames(),
    )
    expected: dict[str, list[Any]] = {c: [0, 0] for c in table.columns}
    expected["days_open"] = [2, 0.30000000000000004]
    sql = redshift_load.checks(cast(Any, table), Plan("merge", (WHOLE,)), "r1", expected)
    branch = next(b for b in sql.split(" UNION ALL ") if "'days_open' AS" in b)
    assert (
        "abs(coalesce(sum(days_open), 0) - CAST('0.30000000000000004' AS double precision))"
        in branch
    )
    assert "THEN CAST('0.30000000000000004' AS varchar(256))" in branch
    assert branch.endswith(
        "CAST('2 values, sum 0.30000000000000004' AS varchar(256)) FROM gold.dim_requisition"
    )


def test_the_lake_bucket_is_read_with_the_sessions_credentials() -> None:
    frozen = SimpleNamespace(access_key="AK", secret_key="SK", token="TK")
    session = SimpleNamespace(
        get_credentials=lambda: SimpleNamespace(get_frozen_credentials=lambda: frozen)
    )
    found = redshift_load.s3_lake(cast(Any, session), BUCKET)
    assert isinstance(found.filesystem, pafs.S3FileSystem)
    assert found.filesystem.region == "us-east-1"
    assert (found.base, found.location("gold/x")) == (BUCKET, f"{BUCKET}/gold/x")
    nobody = SimpleNamespace(get_credentials=lambda: None)
    with pytest.raises(CloudError, match="no credentials"):
        redshift_load.s3_lake(cast(Any, nobody), BUCKET)
