"""The load into Redshift (SPEC §11, ADR-0062): each gold table from its live Parquet on S3, by the
Postgres load's protocol (ADR-0032), in two steps, since the Data API keeps no transaction open
between calls (`redshift`).

1. Plan from `ops.load_state`, as the Postgres load does (`load.plan`): a table whose files are
   unchanged is skipped, and a partitioned table reloads only the dates whose files changed.
2. Stage, in one batch: empty the staging table and COPY the files to load into it, listed in a
   manifest under `loads/<run id>/` of the lake bucket (the COPY role reads it; the bucket expires
   it after a day). Before it, the files' columns are checked against the staging table's, since
   COPY matches Parquet columns by position; after it, the staged rows are checked against the
   Parquet, column by column. A mismatch stops here, with gold untouched.
3. Publish, in one batch: the upsert by strategy (a MERGE on the grain, then the keys gold no
   longer has deleted; the changed dates deleted and inserted; or the table replaced); a row in
   `ops.load_checks` for the table's rows and for each loaded column's checksum against the
   Parquet's; `CALL ops.require_checks`, which raises on a mismatch and so rolls the whole batch
   back; the table's `ops.load_state`; the audit row; and staging emptied.
4. ANALYZE the table.

A table that fails at either step records an audit row of its own, `mismatch` when it didn't
match its Parquet and `failed` when a statement failed for another reason, and stops the load.

After the tables, as in Postgres, the DQ attempts the warehouse lacks go into `ops.dq_results`
(ADR-0066): their rows are written as one Parquet file under `loads/<run id>/` and copied from
there. Their samples are JSON, whose backslashes `literal` refuses, and COPY takes any text.
"""

from __future__ import annotations

import io
import json
import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from hirestream import resources
from hirestream.cloud.aws import REGION, CloudError
from hirestream.cloud.redshift import BATCH_LIMIT, DataApi, literal, plain
from hirestream.cloud.redshift import statements as split
from hirestream.transforms import fct_jobboard_event, gold
from hirestream.transforms.common.lake import LakePaths
from hirestream.warehouse import gold_files
from hirestream.warehouse.gold_files import BIGINT_BITS, MICROS_BITS, Checksum, GoldTable
from hirestream.warehouse.load import (
    DOUBLE_TOLERANCE,
    DQ_COLUMNS,
    DQ_HELD,
    GRAIN,
    LoadError,
    Plan,
    Run,
    TableLoad,
    plan,
)

if TYPE_CHECKING:
    import boto3
    from mypy_boto3_s3 import S3Client

Echo = Callable[[str], None]
DDL: Final = resources.home() / "sql" / "ddl" / "redshift"
LOADS_PREFIX: Final = "loads/"  # the COPY role reads it; the lake bucket expires it after a day
STATE_ROWS: Final = 100  # ops.load_state rows per INSERT, so a statement stays small
MISMATCH: Final = "does not match its Parquet"  # what ops.require_checks raises
# ops.dq_results' columns in its DDL's order, which COPY fills by position.
DQ_TABLE_COLUMNS: Final = (
    "run_id",
    "layer",
    "attempt",
    "check_id",
    "table_name",
    "partition_value",
    "status",
    "observed_value",
    "threshold",
    "violations_sample",
    "executed_at",
)
# A sample's characters that always fit varchar(65535), which counts bytes, at most 4 a character.
# The lake keeps the whole sample.
SAMPLE_CHARS: Final = 65535 // 4
# A partitioned table's partition column, made from its rows: Spark keeps it in folder names, so
# the files and the staging table lack it. Gold makes event_date_key from event_ts_utc's UTC date.
DERIVED: Final[Mapping[str, Mapping[str, str]]] = {
    fct_jobboard_event.TABLE: {
        fct_jobboard_event.PARTITION: (
            "CAST(TO_CHAR(event_ts_utc AT TIME ZONE 'UTC', 'YYYYMMDD') AS integer)"
        )
    },
}


@dataclass(frozen=True)
class Target:
    """Where the load copies from: the lake bucket, read by the warehouse's COPY role."""

    lake_bucket: str
    copy_role_arn: str


def s3_lake(session: boto3.Session, bucket: str) -> gold_files.FileSystemLake:
    """The lake bucket as pyarrow reads it, with the session's short-lived credentials."""
    credentials = session.get_credentials()
    if credentials is None:
        raise CloudError("the session has no credentials: sign in with `aws login`")
    frozen = credentials.get_frozen_credentials()
    filesystem = pafs.S3FileSystem(
        access_key=frozen.access_key,
        secret_key=frozen.secret_key,
        session_token=frozen.token,
        region=REGION,
    )
    return gold_files.FileSystemLake(LakePaths.from_root(f"s3a://{bucket}"), filesystem, bucket)


def load(
    api: DataApi,
    s3: S3Client,
    lake: gold_files.GoldLake,
    tables: Sequence[str],
    run_id: str,
    target: Target,
    *,
    full: bool = False,
    echo: Echo = lambda _: None,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> Run:
    """Load `tables`, each on its own; stops at the first failure. `full` ignores what the
    warehouse holds and replaces every table from its Parquet: the way back after a mismatch."""
    started = clock()
    apply_ddl(api)
    found = [_load_table(api, s3, lake, name, run_id, target, full, echo, clock) for name in tables]
    return Run(run_id, tuple(found), started, load_dq_results(api, s3, lake, run_id, target))


def load_dq_results(
    api: DataApi, s3: S3Client, lake: gold_files.GoldLake, run_id: str, target: Target
) -> int:
    """Every DQ attempt the lake recorded and the warehouse doesn't have, in one COPY, which
    loads all of them or none; returns the attempts loaded. `run_id` is the run copying them, not
    the one that made them."""
    held = {gold_files.DqAttempt(*(str(v) for v in row)) for row in api.query(DQ_HELD)}
    new = [a for a in gold_files.dq_attempts(lake) if a not in held]
    batches = [b for a in new for b in gold_files.dq_results(lake, a)]
    if not batches:
        return 0
    results = pa.Table.from_batches(batches).rename_columns(list(DQ_COLUMNS))
    at = DQ_COLUMNS.index("violations_sample")
    cut = pc.utf8_slice_codeunits(results.column(at), 0, SAMPLE_CHARS)
    results = results.set_column(at, "violations_sample", cut).select(list(DQ_TABLE_COLUMNS))
    body = io.BytesIO()
    pq.write_table(results, body)
    found = _put(s3, target, f"{run_id}/dq_results.parquet", body.getvalue())
    api.run(
        f"COPY ops.dq_results FROM {literal(found)}"
        f" IAM_ROLE {literal(target.copy_role_arn)} FORMAT AS PARQUET"
    )
    return len(new)


def apply_ddl(api: DataApi, folder: Path = DDL) -> None:
    """Every DDL statement, in file and statement order; each is idempotent. In batches of the
    Data API's most, each one transaction."""
    files = sorted(folder.glob("*.sql"))
    if not files:
        raise LoadError(f"no DDL in {folder}: it ships with the repository")
    found = [s for path in files for s in split(path.read_text(encoding="utf-8"))]
    for start in range(0, len(found), BATCH_LIMIT):
        api.batch(found[start : start + BATCH_LIMIT])


def _load_table(
    api: DataApi,
    s3: S3Client,
    lake: gold_files.GoldLake,
    name: str,
    run_id: str,
    target: Target,
    full: bool,
    echo: Echo,
    clock: Callable[[], datetime],
) -> TableLoad:
    try:
        table = gold_files.live_table(lake, name)
    except gold_files.GoldFilesError as exc:
        raise LoadError(str(exc)) from exc
    started = clock()
    todo = plan(table, {} if full else loaded(api, name))
    if todo.unchanged:
        result = TableLoad(name, table.version, todo.strategy, "unchanged", 0, 0, 0, table.rows)
        api.run(audit(run_id, result, started, clock(), None, None))
        return result
    try:
        expected = gold_files.checksum(table, todo.load)
        staged = _stage(api, s3, table, todo, run_id, target, expected, echo)
        result = TableLoad(
            name,
            table.version,
            todo.strategy,
            "loaded",
            len(todo.load),
            len(todo.drop),
            staged,
            table.rows,
        )
        echo(f"{name}: publishing")
        api.batch(publish(table, todo, run_id, expected, result, started, clock()))
    except (LoadError, CloudError) as exc:  # gold is as it was: record why, on its own
        status = "mismatch" if isinstance(exc, LoadError) or MISMATCH in str(exc) else "failed"
        failed = TableLoad(name, table.version, todo.strategy, "unchanged", 0, 0, 0, table.rows)
        try:
            api.run(audit(run_id, failed, started, clock(), None, str(exc), status=status))
        except CloudError as also:  # a lost sign-in fails both
            echo(f"{name}: could not record the failure in ops.load_audit: {also}")
        raise LoadError(f"gold.{name}: {exc}") from exc
    api.run(f"ANALYZE gold.{name}")
    return result


def loaded(api: DataApi, name: str) -> dict[str, tuple[str, str]]:
    """What the warehouse holds of `name`: partition -> (version, fingerprint)."""
    rows = api.query(
        "SELECT partition_value, gold_version, fingerprint FROM ops.load_state"
        f" WHERE table_name = {literal(name)}"
    )
    return {str(r[0]): (str(r[1]), str(r[2])) for r in rows}


def staged_columns(table: GoldTable) -> tuple[str, ...]:
    """The staging table's columns: the files' columns, so gold's without a partition column."""
    return tuple(c for c in table.columns if c != table.partition_by)


def manifest(table: GoldTable, values: Sequence[str], bucket: str) -> dict[str, Any]:
    """COPY's list of the files of `values`' partitions. A Parquet entry needs its size."""
    entries = []
    for value in values:
        part = table.partitions[value]
        for path, size in zip(part.files, part.sizes, strict=True):
            if not path.startswith(f"{bucket}/"):
                raise LoadError(f"{path} is not in the lake bucket {bucket}")
            entries.append(
                {"url": f"s3://{path}", "mandatory": True, "meta": {"content_length": size}}
            )
    return {"entries": entries}


def _stage(
    api: DataApi,
    s3: S3Client,
    table: GoldTable,
    todo: Plan,
    run_id: str,
    target: Target,
    expected: Checksum,
    echo: Echo,
) -> int:
    columns = staged_columns(table)
    for value in todo.load:
        in_files = table.partitions[value].columns
        if in_files and in_files != frozenset({columns}):
            shown = "; ".join(", ".join(c) for c in sorted(in_files))
            raise LoadError(
                f"partition {value or '(whole table)'}'s files have the columns {shown}; "
                f"staging.{table.name} takes {', '.join(columns)}, in that order"
            )
    listed = manifest(table, todo.load, target.lake_bucket)
    steps = [f"DELETE FROM staging.{table.name}"]
    if listed["entries"]:
        body = json.dumps(listed, indent=1).encode("utf-8")
        listing = _put(s3, target, f"{run_id}/{table.name}.manifest", body)
        steps.append(
            f"COPY staging.{table.name} FROM {literal(listing)}"
            f" IAM_ROLE {literal(target.copy_role_arn)} FORMAT AS PARQUET MANIFEST"
        )
    files = len(listed["entries"])
    echo(f"{table.name}: staging {files:,} file{'' if files == 1 else 's'}")
    api.batch(steps)
    rows, found = staged_checksum(api, table)
    want = sum(table.partitions[v].rows for v in todo.load)
    problems = [] if rows == want else [f"{rows:,} rows staged, {want:,} in the Parquet"]
    for column in columns:
        count, total = expected[column]
        got_count, got_total = found[column]
        if got_count != count or not same(got_total, total):
            problems.append(
                f"{column}: {got_count:,} values summing to {got_total} staged, "
                f"{count:,} summing to {total} in the Parquet"
            )
    if problems:
        raise LoadError(f"staging.{table.name} {MISMATCH}: {'; '.join(problems)}")
    return rows


def _put(s3: S3Client, target: Target, name: str, body: bytes) -> str:
    """Write a file for COPY to read under `loads/`; returns its URL."""
    key = f"{LOADS_PREFIX}{name}"
    url = f"s3://{target.lake_bucket}/{key}"
    try:
        s3.put_object(Bucket=target.lake_bucket, Key=key, Body=body)
    except Exception as exc:  # botocore's errors, or no credentials
        raise CloudError(f"cannot write {url}: {exc}") from exc
    return url


def staged_checksum(api: DataApi, table: GoldTable) -> tuple[int, Checksum]:
    kinds = _kinds(table, staged_columns(table))
    parts = ["count(*)"]
    for column, kind in kinds.items():
        parts += [f"count({column})", projection(column, kind)]
    row = api.query(f"SELECT {', '.join(parts)} FROM staging.{table.name}")[0]
    found: Checksum = {}
    for i, (column, kind) in enumerate(kinds.items()):
        count, total = row[1 + 2 * i], row[2 + 2 * i]
        found[column] = [int(count), _number(total, kind)]
    return int(row[0]), found


def publish(
    table: GoldTable,
    todo: Plan,
    run_id: str,
    expected: Checksum,
    result: TableLoad,
    started: datetime,
    finished: datetime,
) -> list[str]:
    """The publish step's statements, one transaction: the upsert, the checks, the records."""
    name = table.name
    run, table_name = literal(run_id), literal(name)
    steps = [f"DELETE FROM ops.load_checks WHERE run_id = {run} AND table_name = {table_name}"]
    steps += upsert(table, todo)
    steps.append(checks(table, todo, run_id, expected))
    steps.append(f"CALL ops.require_checks({run}, {table_name})")
    steps.append(f"DELETE FROM ops.load_state WHERE table_name = {table_name}")
    rows = [
        "("
        + ", ".join(
            literal(v)
            for v in (name, p.value, table.version, p.fingerprint, p.rows, run_id, finished)
        )
        + ")"
        for p in table.partitions.values()
    ]
    for start in range(0, len(rows), STATE_ROWS):
        steps.append(
            "INSERT INTO ops.load_state (table_name, partition_value, gold_version, fingerprint,"
            " parquet_rows, run_id, loaded_at) VALUES "
            + ", ".join(rows[start : start + STATE_ROWS])
        )
    steps.append(audit(run_id, result, started, finished, expected, None))
    steps.append(f"DELETE FROM staging.{name}")
    return steps


def upsert(table: GoldTable, todo: Plan) -> list[str]:
    name, columns = table.name, table.columns
    names = ", ".join(columns)
    if todo.strategy == "merge":
        (key,) = GRAIN[name]  # every merged table has a one-column grain
        other = [c for c in columns if c != key]
        # Redshift's MERGE has no `WHEN MATCHED AND`: every matched row is rewritten. The target
        # takes no alias, and the source's hides staging's table name, so `{name}.` is gold's.
        return [
            f"MERGE INTO gold.{name} USING staging.{name} AS s ON {name}.{key} = s.{key}"
            f" WHEN MATCHED THEN UPDATE SET {', '.join(f'{c} = s.{c}' for c in other)}"
            f" WHEN NOT MATCHED THEN INSERT ({names})"
            f" VALUES ({', '.join(f's.{c}' for c in columns)})",
            f"DELETE FROM gold.{name} WHERE {key} NOT IN (SELECT {key} FROM staging.{name})",
        ]
    if todo.full:
        delete = f"DELETE FROM gold.{name}"
    else:
        assert table.partition_by is not None
        dates = ", ".join(str(int(v)) for v in (*todo.load, *todo.drop))
        delete = f"DELETE FROM gold.{name} WHERE {table.partition_by} IN ({dates})"
    made = DERIVED.get(name, {})
    values = ", ".join(made.get(c, c) for c in columns)
    return [delete, f"INSERT INTO gold.{name} ({names}) SELECT {values} FROM staging.{name}"]


def checks(table: GoldTable, todo: Plan, run_id: str, expected: Checksum) -> str:
    """One INSERT into ops.load_checks: the table's rows, then each column's values and sum over
    what was loaded, each found by Redshift beside what the Parquet holds. A double's sum
    matches within the Postgres load's tolerance, since the order of additions differs."""
    name = table.name
    head = f"SELECT {literal(run_id)}, {literal(name)}"
    branches = [
        f"{head}, {_text('rows')}, CAST(count(*) AS varchar(256)), {_text(str(table.rows))}"
        f" FROM gold.{name}"
    ]
    scope = ""
    if not todo.full:
        assert table.partition_by is not None
        if not todo.load:  # dates dropped only: nothing was loaded to check
            return f"INSERT INTO ops.load_checks {branches[0]}"
        dates = ", ".join(str(int(v)) for v in todo.load)
        scope = f" WHERE {table.partition_by} IN ({dates})"
    for column, kind in _kinds(table, table.columns).items():
        count, total = expected[column]
        summed = f"coalesce({projection(column, kind)}, 0)"
        if kind == "double":
            want = float(total)
            e, tolerance = literal(want), literal(DOUBLE_TOLERANCE)
            near = (
                f"abs({summed} - {e}) <= greatest({tolerance} * greatest(abs({summed}),"
                f" abs({e})), {tolerance})"
            )
            got = (
                f"CASE WHEN {near} THEN {_text(repr(want))} ELSE CAST({summed} AS varchar(256)) END"
            )
            shown = repr(want)
        else:
            got, shown = f"CAST({summed} AS varchar(256))", str(int(total))
        found = f"CAST(count({column}) AS varchar(256)) || ' values, sum ' || {got}"
        branches.append(
            f"{head}, {_text(column)}, {found}, {_text(f'{count} values, sum {shown}')}"
            f" FROM gold.{name}{scope}"
        )
    return "INSERT INTO ops.load_checks " + " UNION ALL ".join(branches)


def projection(column: str, kind: str) -> str:
    """The same sum as `gold_files.checksum`, in Redshift: `%` made non-negative takes the low
    bits (Redshift documents no `&`), and a timestamp's microseconds are counted in UTC."""
    m, t = BIGINT_BITS + 1, MICROS_BITS + 1
    micros = f"datediff(microsecond, TIMESTAMP '1970-01-01 00:00:00', {column} AT TIME ZONE 'UTC')"
    return {
        "string": f"sum(len({column}))",
        "bigint": f"sum((({column} % {m}) + {m}) % {m})",
        "int": f"sum({column})",
        "boolean": f"count(CASE WHEN {column} THEN 1 END)",
        "date": f"sum(datediff(day, DATE '1970-01-01', {column}))",
        "double": f"sum({column})",
        "timestamp": f"sum((({micros} % {t}) + {t}) % {t})",
    }[kind]


def audit(
    run_id: str,
    result: TableLoad,
    started: datetime,
    finished: datetime,
    check: Checksum | None,
    detail: str | None,
    status: str | None = None,
) -> str:
    values = (
        run_id,
        result.table,
        started,
        finished,
        result.version,
        result.strategy,
        status or result.status,
        result.partitions_loaded,
        result.partitions_dropped,
        result.rows_staged,
        result.rows,
        None if status else result.rows,
        None if check is None else json.dumps(check),
        None if detail is None else plain(detail),
    )
    return (
        "INSERT INTO ops.load_audit (run_id, table_name, started_at, finished_at, gold_version,"
        " mode, status, partitions_loaded, partitions_dropped, rows_staged, parquet_rows,"
        " warehouse_rows, checksum, detail) VALUES (" + ", ".join(literal(v) for v in values) + ")"
    )


def same(a: Any, b: Any) -> bool:
    if isinstance(a, float) or isinstance(b, float):
        return math.isclose(float(a), float(b), rel_tol=DOUBLE_TOLERANCE, abs_tol=DOUBLE_TOLERANCE)
    return bool(a == b)


def _kinds(table: GoldTable, columns: Sequence[str]) -> dict[str, str]:
    kinds = {f.name: f.dataType.simpleString() for f in gold.TABLES[table.name].schema.fields}
    return {c: kinds[c] for c in columns}


def _text(value: str) -> str:
    return f"CAST({literal(value)} AS varchar(256))"


def _number(value: Any, kind: str) -> Any:
    if value is None:
        return 0
    return float(value) if kind == "double" else int(value)
