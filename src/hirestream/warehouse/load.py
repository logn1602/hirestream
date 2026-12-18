"""The load protocol (SPEC §11, ADR-0032): each gold table into Postgres, in one transaction.

1. Plan from `ops.load_state`, which holds the version and file fingerprint of every partition
   the warehouse has: a table whose files are unchanged is skipped, and a partitioned table
   reloads only the partitions whose files changed (and drops the ones gold no longer has).
2. Stage: `COPY staging.<table> FROM STDIN` the rows to load, from pyarrow's CSV batches.
3. Upsert by strategy: `merge` on the grain key (the dimensions and `fct_application_pipeline`,
   deleting keys gold no longer has); `partitions` delete + insert over the changed dates
   (`fct_jobboard_event`); `replace` for the facts gold rebuilds in full.
4. Verify: the table's rows, and the checksum of what was loaded, against the Parquet. A
   mismatch rolls the load back, so the warehouse keeps the last good data, and fails the run.
5. Record the partitions in `ops.load_state` and the attempt in `ops.load_audit`; after the
   commit, `ANALYZE` the table.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final, Literal

import psycopg
from psycopg import sql

from hirestream import resources
from hirestream.transforms import fct_application_pipeline, gold
from hirestream.warehouse import gold_files
from hirestream.warehouse.gold_files import WHOLE, Checksum, GoldTable, LocalLake

DDL: Final = resources.home() / "sql" / "ddl" / "postgres"
Strategy = Literal["merge", "partitions", "replace"]
Status = Literal["loaded", "unchanged"]
GRAIN: Final[Mapping[str, tuple[str, ...]]] = {  # the merge key of each merged table
    **{t: (spec.key,) for t, spec in gold.TABLES.items() if spec.key is not None},
    fct_application_pipeline.TABLE: (fct_application_pipeline.KEY,),
}
DOUBLE_TOLERANCE: Final = 1e-9


class LoadError(RuntimeError):
    """A load that can't run, or ran and didn't match its Parquet (X-04): nothing it did stays."""


@dataclass(frozen=True)
class Plan:
    strategy: Strategy
    load: tuple[str, ...]  # partitions to (re)load
    drop: tuple[str, ...] = ()  # partitions gold no longer has
    full: bool = True  # the whole table is replaced: merged or replaced, or a new version

    @property
    def unchanged(self) -> bool:
        return not self.load and not self.drop


@dataclass(frozen=True)
class TableLoad:
    table: str
    version: str
    strategy: Strategy
    status: Status
    partitions_loaded: int
    partitions_dropped: int
    rows_staged: int
    rows: int  # the warehouse table's rows afterwards, equal to the Parquet's


@dataclass(frozen=True)
class Run:
    run_id: str
    tables: tuple[TableLoad, ...]
    started_at: datetime
    dq_attempts: int = 0  # the DQ attempts loaded into ops.dq_results


def chosen(tables: str | None) -> list[str]:
    """`--tables`: comma-separated gold tables, in gold's order, each once; all by default."""
    if tables is None:
        return list(gold.TABLES)
    names = [t.strip() for t in tables.split(",") if t.strip()]
    if unknown := [n for n in names if n not in gold.TABLES]:
        raise ValueError(
            f"no such gold table: {', '.join(unknown)}; choose from {', '.join(gold.TABLES)}"
        )
    return [n for n in gold.TABLES if n in names]


def describe(t: TableLoad) -> str:
    """A table's line in a load's report."""
    rows = f"{t.rows:,} row{'' if t.rows == 1 else 's'}"
    if t.status == "unchanged":
        return f"{t.table}: unchanged, {rows} (version {t.version})"
    if t.strategy == "partitions":
        loaded, dropped = t.partitions_loaded, t.partitions_dropped
        how = f"{loaded:,} date{'' if loaded == 1 else 's'} loaded, {dropped:,} dropped"
    else:
        how = "merged" if t.strategy == "merge" else "replaced"
    return f"{t.table}: {how}, {rows} (version {t.version}) · verified"


def strategy(name: str) -> Strategy:
    if name in GRAIN:
        return "merge"
    return "partitions" if gold.TABLES[name].partition_by else "replace"


def plan(table: GoldTable, loaded: Mapping[str, tuple[str, str]]) -> Plan:
    """What to load, given what the warehouse has: partition -> (version, fingerprint)."""
    kind = strategy(table.name)
    live = {v: (table.version, p.fingerprint) for v, p in table.partitions.items()}
    if kind != "partitions":
        same = loaded == live
        return Plan(kind, () if same else (WHOLE,), drop=(), full=True)
    if not loaded or any(version != table.version for version, _ in loaded.values()):
        # the first load, or a new version: every partition, into an emptied table
        return Plan(kind, tuple(sorted(live)), tuple(sorted(set(loaded) - set(live))), full=True)
    changed = tuple(sorted(v for v in live if loaded.get(v) != live[v]))
    gone = tuple(sorted(set(loaded) - set(live)))
    return Plan(kind, changed, gone, full=False)


def load(
    conn: psycopg.Connection[Any],
    lake: LocalLake,
    tables: Sequence[str],
    run_id: str,
    *,
    full: bool = False,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> Run:
    """Load `tables`, each in its own transaction; stops at the first failure. `conn` is in
    autocommit mode, so each table's transaction commits when it ends. `full` ignores what the
    warehouse holds and replaces every table from its Parquet: the way back after a mismatch."""
    started = clock()
    apply_ddl(conn)
    found = [_load_table(conn, lake, name, run_id, full, clock) for name in tables]
    return Run(run_id, tuple(found), started, load_dq_results(conn, lake))


def table_counts(conn: psycopg.Connection[Any], names: Iterable[str]) -> dict[str, int | None]:
    """Each gold table's rows in the warehouse; None for a table it doesn't have (X-04)."""
    found: dict[str, int | None] = {}
    for name in names:
        exists = conn.execute("SELECT to_regclass(%s)", (f"gold.{name}",)).fetchone()
        if exists is None or exists[0] is None:
            found[name] = None
            continue
        row = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(_gold(name))).fetchone()
        found[name] = int(row[0]) if row else 0
    return found


DQ_RUNS: Final = "state/dq_runs"
DQ_COLUMNS: Final = (  # ops.dq_results' columns, in the lake's results' order, then the attempt
    "run_id",
    "check_id",
    "layer",
    "table_name",
    "partition_value",
    "status",
    "observed_value",
    "threshold",
    "violations_sample",
    "executed_at",
    "attempt",
)


def load_dq_results(conn: psycopg.Connection[Any], lake: LocalLake) -> int:
    """Every DQ attempt the lake recorded and the warehouse doesn't have, each in a transaction
    of its own; returns the attempts loaded. An attempt is complete once its record exists
    (ADR-0030), so only recorded attempts load, and each loads once."""
    folder = lake.path(DQ_RUNS)
    records = sorted(folder.glob("*/*/*.json")) if folder.is_dir() else []
    held = {
        tuple(r) for r in conn.execute("SELECT DISTINCT run_id, layer, attempt FROM ops.dq_results")
    }
    loaded = 0
    for path in records:
        record = json.loads(path.read_text(encoding="utf-8"))
        key = (record["run_id"], record["layer"], record["attempt"])
        if key in held:
            continue
        results = gold_files.dq_results(lake.path(record["results"]), record["attempt"])
        columns = sql.SQL(", ").join(sql.Identifier(c) for c in DQ_COLUMNS)
        copy = sql.SQL("COPY ops.dq_results ({}) FROM STDIN WITH (FORMAT csv)").format(columns)
        with conn.transaction(), conn.cursor() as cur, cur.copy(copy) as out:
            for batch in results:
                out.write(gold_files.csv(batch))
        loaded += 1
    return loaded


def apply_ddl(conn: psycopg.Connection[Any], folder: Path = DDL) -> None:
    """Every DDL file, in name order. Each statement is idempotent."""
    files = sorted(folder.glob("*.sql"))
    if not files:
        raise LoadError(f"no DDL in {folder}: it ships with the repository")
    with conn.transaction():
        for path in files:
            conn.execute(path.read_bytes())  # each file's statements, unparameterized


def _load_table(
    conn: psycopg.Connection[Any], lake: LocalLake, name: str, run_id: str, full: bool, clock: Any
) -> TableLoad:
    try:
        table = gold_files.live_table(lake, name)
    except gold_files.GoldFilesError as exc:
        raise LoadError(str(exc)) from exc
    started = clock()
    try:
        with conn.transaction():
            loaded = _loaded(conn, name)
            todo = plan(table, {} if full else loaded)
            if todo.unchanged:
                result = TableLoad(
                    name, table.version, todo.strategy, "unchanged", 0, 0, 0, table.rows
                )
                _audit(conn, run_id, result, started, clock(), None, None)
                return result
            staged = _stage(conn, table, todo.load)
            _upsert(conn, table, todo)
            rows, check = _verify(conn, table, todo)
            _save_state(conn, table, run_id, clock())
            result = TableLoad(
                name,
                table.version,
                todo.strategy,
                "loaded",
                len(todo.load),
                len(todo.drop),
                staged,
                rows,
            )
            _audit(conn, run_id, result, started, clock(), check, None)
    except LoadError as exc:  # rolled back: record the failure on its own
        with conn.transaction():
            failed = TableLoad(
                name, table.version, strategy(name), "unchanged", 0, 0, 0, table.rows
            )
            _audit(conn, run_id, failed, started, clock(), None, str(exc), status="mismatch")
        raise
    with conn.transaction():
        conn.execute(sql.SQL("ANALYZE {}").format(_gold(name)))
    return result


def _loaded(conn: psycopg.Connection[Any], name: str) -> dict[str, tuple[str, str]]:
    rows = conn.execute(
        "SELECT partition_value, gold_version, fingerprint FROM ops.load_state"
        " WHERE table_name = %s FOR UPDATE",
        (name,),
    ).fetchall()
    return {r[0]: (r[1], r[2]) for r in rows}


def _stage(conn: psycopg.Connection[Any], table: GoldTable, values: Iterable[str]) -> int:
    staging = sql.Identifier("staging", table.name)
    conn.execute(sql.SQL("TRUNCATE {}").format(staging))
    columns = sql.SQL(", ").join(sql.Identifier(c) for c in table.columns)
    copy = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv)").format(staging, columns)
    staged = 0
    with conn.cursor() as cur, cur.copy(copy) as out:
        for batch in gold_files.batches(table, values):
            out.write(gold_files.csv(batch))
            staged += batch.num_rows
    return staged


def _upsert(conn: psycopg.Connection[Any], table: GoldTable, todo: Plan) -> None:
    target, source = _gold(table.name), sql.Identifier("staging", table.name)
    columns = table.columns
    if todo.strategy == "merge":
        keys = GRAIN[table.name]
        on = sql.SQL(" AND ").join(
            sql.SQL("g.{k} = s.{k}").format(k=sql.Identifier(k)) for k in keys
        )
        other = [c for c in columns if c not in keys]
        changed = sql.SQL("({}) IS DISTINCT FROM ({})").format(
            sql.SQL(", ").join(sql.SQL("g.{}").format(sql.Identifier(c)) for c in other),
            sql.SQL(", ").join(sql.SQL("s.{}").format(sql.Identifier(c)) for c in other),
        )
        sets = sql.SQL(", ").join(sql.SQL("{c} = s.{c}").format(c=sql.Identifier(c)) for c in other)
        names = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
        values = sql.SQL(", ").join(sql.SQL("s.{}").format(sql.Identifier(c)) for c in columns)
        conn.execute(
            sql.SQL(
                "MERGE INTO {t} AS g USING {s} AS s ON {on} "
                "WHEN MATCHED AND {changed} THEN UPDATE SET {sets} "
                "WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
            ).format(
                t=target, s=source, on=on, changed=changed, sets=sets, names=names, values=values
            )
        )
        conn.execute(
            sql.SQL(
                "DELETE FROM {t} AS g WHERE NOT EXISTS (SELECT 1 FROM {s} AS s WHERE {on})"
            ).format(t=target, s=source, on=on)
        )
        return
    if todo.full:
        conn.execute(sql.SQL("DELETE FROM {}").format(target))
    else:
        assert table.partition_by is not None
        dates = [int(v) for v in (*todo.load, *todo.drop)]
        conn.execute(
            sql.SQL("DELETE FROM {} WHERE {} = ANY(%s)").format(
                target, sql.Identifier(table.partition_by)
            ),
            (dates,),
        )
    conn.execute(sql.SQL("INSERT INTO {} SELECT * FROM {}").format(target, source))


def _verify(conn: psycopg.Connection[Any], table: GoldTable, todo: Plan) -> tuple[int, Checksum]:
    """The table's rows and the loaded rows' checksum, against the Parquet's; raises LoadError."""
    total = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(_gold(table.name))).fetchone()
    rows = int(total[0]) if total else 0
    scope = None if todo.full else todo.load
    expected = gold_files.checksum(table, scope)
    found = _warehouse_checksum(conn, table, scope)
    problems = []
    if rows != table.rows:
        problems.append(f"{rows:,} rows in the warehouse, {table.rows:,} in the Parquet")
    for column, (count, total_) in expected.items():
        got_count, got_total = found[column]
        if got_count != count or not _same(got_total, total_):
            problems.append(
                f"{column}: {got_count:,} values summing to {got_total} in the warehouse, "
                f"{count:,} summing to {total_} in the Parquet"
            )
    if problems:
        raise LoadError(f"gold.{table.name} doesn't match its Parquet: {'; '.join(problems)}")
    return rows, expected


def _warehouse_checksum(
    conn: psycopg.Connection[Any], table: GoldTable, scope: Sequence[str] | None
) -> Checksum:
    kinds = {f.name: f.dataType.simpleString() for f in gold.TABLES[table.name].schema.fields}
    parts: list[sql.Composable] = []
    for column, kind in kinds.items():
        c = sql.Identifier(column)
        parts.append(sql.SQL("count({})").format(c))
        parts.append(_projection(c, kind))
    query = sql.SQL("SELECT {} FROM {}").format(sql.SQL(", ").join(parts), _gold(table.name))
    args: tuple[Any, ...] = ()
    if scope is not None:
        assert table.partition_by is not None
        query = sql.SQL("{} WHERE {} = ANY(%s)").format(query, sql.Identifier(table.partition_by))
        args = ([int(v) for v in scope],)
    row = conn.execute(query, args).fetchone()
    assert row is not None  # an aggregate always has a row
    found: Checksum = {}
    for i, column in enumerate(kinds):
        count, total = row[2 * i], row[2 * i + 1]
        found[column] = [int(count), _number(total, kinds[column])]
    return found


def _projection(c: sql.Identifier, kind: str) -> sql.Composable:
    """The same sum as `gold_files.checksum`, in Postgres."""
    return {
        "string": sql.SQL("sum(length({}))"),
        "bigint": sql.SQL(f"sum({{}} & {gold_files.BIGINT_BITS})"),
        "int": sql.SQL("sum({})"),
        "boolean": sql.SQL("count(*) FILTER (WHERE {})"),
        "date": sql.SQL("sum({} - DATE '1970-01-01')"),
        "double": sql.SQL("sum({})"),
        "timestamp": sql.SQL(
            f"sum((extract(epoch FROM {{}}) * 1000000)::bigint & {gold_files.MICROS_BITS})"
        ),
    }[kind].format(c)


def _number(value: Any, kind: str) -> Any:
    if value is None:
        return 0
    return float(value) if kind == "double" else int(value)


def _same(a: Any, b: Any) -> bool:
    if isinstance(a, float) or isinstance(b, float):
        return math.isclose(float(a), float(b), rel_tol=DOUBLE_TOLERANCE, abs_tol=DOUBLE_TOLERANCE)
    return bool(a == b)


def _save_state(conn: psycopg.Connection[Any], table: GoldTable, run_id: str, at: datetime) -> None:
    conn.execute("DELETE FROM ops.load_state WHERE table_name = %s", (table.name,))
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO ops.load_state (table_name, partition_value, gold_version, fingerprint,"
            " parquet_rows, run_id, loaded_at) VALUES (%s, %s, %s, %s, %s, %s, %s)",
            [
                (table.name, p.value, table.version, p.fingerprint, p.rows, run_id, at)
                for p in table.partitions.values()
            ],
        )


def _audit(
    conn: psycopg.Connection[Any],
    run_id: str,
    result: TableLoad,
    started: datetime,
    finished: datetime,
    check: Checksum | None,
    detail: str | None,
    status: str | None = None,
) -> None:
    conn.execute(
        "INSERT INTO ops.load_audit (run_id, table_name, started_at, finished_at, gold_version,"
        " mode, status, partitions_loaded, partitions_dropped, rows_staged, parquet_rows,"
        " warehouse_rows, checksum, detail)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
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
            detail,
        ),
    )


def _gold(name: str) -> sql.Identifier:
    return sql.Identifier("gold", name)
