"""Building gold tables (SPEC §10, ADR-0025).

Each gold table is versioned on its own (ADR-0024): `gold/<table>/_v_<run_id>/`, published by
the pointer `state/current/gold/<table>.json`, so `--tables` can build any subset. A run, in order:
1. If its record exists, it already finished: stop.
2. For each table: build it into a new version, check its keys, publish it, and prune all but
   the version it replaced. A table this run already published (a crash after its publish) is
   kept as it is.
3. Write the run's record: per table, its version and rows, and the inputs read.

The static dimensions come from definitions and the simulation window; the SCD1 ones are rebuilt
in full from the live ATS silver version each run, which takes seconds and equals what an
incremental update would give, since SCD1 keeps no history. Before publishing, a dimension must
have unique surrogate keys, and the unknown key must belong to its unknown member alone, the one
row with no natural key: a real row keyed -1 would otherwise merge with it.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any, Final, Literal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from hirestream.transforms import (
    dim_candidate,
    dim_date,
    dim_requisition,
    dim_source_channel,
    silver_ats,
)
from hirestream.transforms.common import keys, versions
from hirestream.transforms.common.ats import EXTRACT_TS_FORMAT, ExtractRecord
from hirestream.transforms.common.ats import record_key as extract_record_key
from hirestream.transforms.common.lake import Lake
from hirestream.transforms.common.lineage import RunContext
from hirestream.transforms.common.manifest import manifest_root

GoldMode = Literal["incremental", "full"]
MODES: Final = ("incremental", "full")
RECORD_VERSION: Final = 1
RUNS: Final = "_runs"  # the generator's run folders at the lake's root (ADR-0015)


class GoldInputError(RuntimeError):
    """What a table is built from is missing: the generator's window or ATS silver."""


class GoldKeyError(RuntimeError):
    """A built dimension has null or shared surrogate keys, a real row with the unknown key, or
    not exactly one unknown member. It is not published."""


@dataclass(frozen=True)
class Window:
    """The simulated period, from the generator's run manifest."""

    sim_start: date
    sim_end: date


@dataclass(frozen=True)
class AtsInputs:
    """The ATS silver version the SCD1 dimensions read, the latest extract it holds, and the
    newest change that extract saw, which `days_open` counts to."""

    version: versions.Version
    extract: str  # the latest extract's id, `YYYYMMDDTHHMMSSZ`
    data_as_of: datetime  # its largest time watermark across the tables


@dataclass
class _Inputs:
    """What tables are built from, resolved the first time a table needs it."""

    lake: Lake
    given_window: Window | None
    _window: Window | None = None
    _ats: AtsInputs | None = None

    @property
    def window(self) -> Window:
        if self._window is None:
            self._window = self.given_window or generator_window(self.lake)
        return self._window

    @property
    def ats(self) -> AtsInputs:
        if self._ats is None:
            self._ats = ats_inputs(self.lake)
        return self._ats

    def ats_table(self, table: str) -> DataFrame:
        name = silver_ats.SILVER_TABLES[table]
        key = self.ats.version.key(self.lake.paths.silver(name))
        return self.lake.read_parquet(key, silver_ats.SCHEMAS[table])


@dataclass(frozen=True)
class GoldTable:
    name: str
    key: str  # the surrogate key column
    natural: str  # the natural key column: null in the unknown member alone
    schema: StructType
    build: Callable[[_Inputs], DataFrame]
    reads: tuple[str, ...]  # what it is built from: "window", "ats"


TABLES: Final[Mapping[str, GoldTable]] = {
    t.name: t
    for t in (
        GoldTable(
            dim_date.TABLE,
            dim_date.KEY,
            dim_date.NATURAL,
            dim_date.SCHEMA,
            lambda i: dim_date.build(i.lake.spark, i.window.sim_start, i.window.sim_end),
            ("window",),
        ),
        GoldTable(
            dim_source_channel.TABLE,
            dim_source_channel.KEY,
            dim_source_channel.NATURAL,
            dim_source_channel.SCHEMA,
            lambda i: dim_source_channel.build(i.lake.spark),
            (),
        ),
        GoldTable(
            dim_requisition.TABLE,
            dim_requisition.KEY,
            dim_requisition.NATURAL,
            dim_requisition.SCHEMA,
            lambda i: dim_requisition.build(i.ats_table("requisitions"), i.ats.data_as_of),
            ("ats",),
        ),
        GoldTable(
            dim_candidate.TABLE,
            dim_candidate.KEY,
            dim_candidate.NATURAL,
            dim_candidate.SCHEMA,
            lambda i: dim_candidate.build(i.ats_table("candidates"), i.ats_table("applications")),
            ("ats",),
        ),
    )
}


@dataclass(frozen=True)
class TableResult:
    version: str
    rows: int
    published: bool  # by this call; False when an earlier attempt of the run published it


@dataclass(frozen=True)
class GoldRun:
    run_id: str
    skipped: bool  # the run had already finished: nothing was done
    tables: Mapping[str, TableResult] = field(default_factory=dict)
    record: Mapping[str, Any] = field(default_factory=dict)


def run(
    lake: Lake,
    run_context: RunContext,
    *,
    tables: Sequence[str] | None = None,
    mode: GoldMode = "incremental",
    as_of: datetime,
    reprocess_days: int,
    window: Window | None = None,
) -> GoldRun:
    """Build `tables` (default: all of TABLES). `window` overrides the generator's, for tests.
    `reprocess_days` and `mode` are recorded; the dimensions built so far rebuild in full either
    way, and the facts (T2.8 on) will use them."""
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, got {mode!r}")
    if reprocess_days < 0:
        raise ValueError(f"reprocess_days must be >= 0, got {reprocess_days}")
    names = list(TABLES) if tables is None else list(dict.fromkeys(tables))
    if unknown := [n for n in names if n not in TABLES]:
        raise ValueError(
            f"no such gold table: {', '.join(unknown)}; choose from {', '.join(TABLES)}"
        )
    committed = record_key(lake, run_context.run_id)
    if lake.exists(committed):
        record = lake.read_json(committed)
        recorded = record["tables"]
        done = {
            n: TableResult(recorded[n]["version"], recorded[n]["rows"], published=False)
            for n in TABLES
            if n in recorded
        }
        return GoldRun(run_context.run_id, skipped=True, tables=done, record=record)
    inputs = _Inputs(lake, window)
    results = {name: _build(lake, TABLES[name], inputs, run_context.run_id) for name in names}
    reads = {r for name in names for r in TABLES[name].reads}
    record = {
        "version": RECORD_VERSION,
        "run_id": run_context.run_id,
        "mode": mode,
        "as_of": as_of.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "reprocess_days": reprocess_days,
        "tables": {
            name: {"version": r.version, "rows": r.rows, "published": r.published}
            for name, r in results.items()
        },
        "inputs": {
            "window": None
            if "window" not in reads
            else {
                "sim_start": inputs.window.sim_start.isoformat(),
                "sim_end": inputs.window.sim_end.isoformat(),
            },
            "ats": None
            if "ats" not in reads
            else {
                "version": inputs.ats.version.name,
                "extract": inputs.ats.extract,
                "data_as_of": inputs.ats.data_as_of.isoformat().replace("+00:00", "Z"),
            },
        },
    }
    lake.write_new_json(committed, record)  # what the run built, once every table is published
    return GoldRun(run_context.run_id, skipped=False, tables=results, record=record)


def record_key(lake: Lake, run_id: str) -> str:
    return lake.paths.state("gold_runs", f"{run_id}.json")


def pointer(table: str) -> str:
    """The name a gold table's versions are published under: state/current/gold/<table>.json."""
    return f"gold/{table}"


def _build(lake: Lake, table: GoldTable, inputs: _Inputs, run_id: str) -> TableResult:
    root = lake.paths.gold(table.name)
    live = versions.live(lake, pointer(table.name))
    mine = versions.Version(run_id)
    if live == mine:  # published by an attempt of this run that crashed before its record
        rows = lake.read_parquet(mine.key(root), table.schema).count()
        return TableResult(mine.name, rows, published=False)
    version = versions.target(lake, [root], run_id, live, new=True)
    key = version.key(root)
    rows = lake.write_table(table.build(inputs), key, sort_by=[table.key])
    check_keys(lake.read_parquet(key, table.schema), table.name, table.key, table.natural)
    versions.publish(lake, pointer(table.name), version, replacing=live)
    versions.prune(lake, [root], keep=(version, live))
    return TableResult(version.name, rows, published=True)


def check_keys(df: DataFrame, table: str, key: str, natural: str) -> None:
    """A dimension's keys, before it is published (SPEC §10.1): every row has a surrogate key, no
    two rows share one, and the unknown key belongs to the unknown member alone, the one row with
    no natural key. A real row keyed -1 would join its facts to the unknown member."""
    minus_one = F.col(key) == keys.UNKNOWN
    unnamed = F.col(natural).isNull()
    stats = df.agg(
        F.count(F.lit(1)).alias("rows"),
        F.count(F.col(key)).alias("keyed"),
        F.countDistinct(F.col(key)).alias("distinct"),
        F.count_if(minus_one & ~unnamed).alias("real_minus_one"),
        F.count_if(unnamed).alias("unnamed"),
        F.count_if(minus_one & unnamed).alias("members"),
    ).first()
    assert stats is not None  # an aggregate always has one row
    if stats["keyed"] != stats["rows"]:
        raise GoldKeyError(f"{table}: {stats['rows'] - stats['keyed']} row(s) have no {key}")
    if stats["real_minus_one"]:
        raise GoldKeyError(
            f"{table}: {stats['real_minus_one']} row(s) with a {natural} have {key} "
            f"{keys.UNKNOWN}, the unknown member's key"
        )
    if stats["distinct"] != stats["rows"]:
        raise GoldKeyError(
            f"{table}: {stats['rows'] - stats['distinct']} row(s) share a {key} with another row"
        )
    if stats["unnamed"] != 1 or stats["members"] != 1:
        raise GoldKeyError(
            f"{table}: expected one unknown member, the only row with no {natural}, keyed "
            f"{keys.UNKNOWN}; found {stats['unnamed']} row(s) with no {natural}, "
            f"{stats['members']} of them keyed {keys.UNKNOWN}"
        )


def generator_window(lake: Lake) -> Window:
    """The simulation window of the lake's backfill, from `_runs/<run_id>/manifest.json`."""
    runs = [n for n in lake.children(RUNS) if lake.exists(f"{RUNS}/{n}/manifest.json")]
    if len(runs) != 1:
        found = ", ".join(runs) if runs else "none"
        raise GoldInputError(
            f"dim_date needs the simulation window from exactly one generator run in {RUNS}/, "
            f"found {found}"
        )
    data = lake.read_json(f"{RUNS}/{runs[0]}/manifest.json")["window"]
    return Window(date.fromisoformat(data["sim_start"]), date.fromisoformat(data["sim_end"]))


def ats_inputs(lake: Lake) -> AtsInputs:
    """The live ATS silver version, the latest extract its tables hold, and the newest change in
    the data: that extract's largest time watermark across the tables (ADR-0025). Watermarks
    come from the data, never the clock, so extracting the same data again gives the same time."""
    live = versions.live(lake, silver_ats.SOURCE)
    if live is None:
        raise GoldInputError("no ATS silver yet: run `hirestream run silver --source ats` first")
    found = silver_ats.records(lake, live.key(manifest_root(lake, silver_ats.SOURCE)))
    if not found:
        raise GoldInputError(f"ATS silver's live version {live.name!r} holds no run record")
    # Across every record, since run ids need not sort by time. Extract ids are fixed-width UTC
    # times, so their text order is time order.
    latest = max(extract for record in found for extract in record.extracts)
    started = datetime.strptime(latest, EXTRACT_TS_FORMAT).replace(tzinfo=UTC)
    extract = ExtractRecord.from_json(lake.read_json(extract_record_key(started)))
    # Stage changes' watermark is a change_id, not a time.
    times = [t.watermark for t in extract.tables.values() if isinstance(t.watermark, datetime)]
    if not times:
        raise GoldInputError(f"extract {latest} saw no rows with an updated_at: the ATS is empty")
    return AtsInputs(live, latest, max(times))
