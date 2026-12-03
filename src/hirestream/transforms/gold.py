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
incremental update would give, since SCD1 keeps no history. dim_employee (SCD2) keeps history, so
an incremental run reprocesses it from the earliest snapshot date HRIS silver rebuilt since its
last build, or the trailing `reprocess_days`, whichever is earlier (SPEC §10.5, ADR-0026).
fct_employee_movement is rebuilt from the live dim_employee each run. fct_application_pipeline
recomputes the applications that silver's touched dates name since its last build, or every
one after a full extract, and merges them into its previous version (ADR-0027).

Before publishing, a dimension must have unique surrogate keys, and the unknown key must belong to
its unknown member alone, the one row with no natural key: a real row keyed -1 would otherwise
merge with it. A fact has its own check.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any, Final, Literal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from hirestream.transforms import (
    agg_jobboard_req_daily,
    dim_candidate,
    dim_date,
    dim_employee,
    dim_requisition,
    dim_source_channel,
    fct_application_pipeline,
    fct_employee_movement,
    fct_interview,
    fct_jobboard_event,
    silver_ats,
    silver_hris,
    silver_jobboard,
    silver_scheduling,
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
TOUCHED: Final = "touched_partitions"  # silver's per-run records of what it rebuilt (SPEC §9.1)


class GoldInputError(RuntimeError):
    """What a table is built from is missing: the generator's window, silver, or a dimension."""


class GoldCheckError(RuntimeError):
    """A built fact breaks a rule its rows must keep (such as G-INT-02, no negative
    latency). It is not published."""


class GoldKeyError(RuntimeError):
    """A built dimension has null or shared surrogate keys, a real row with the unknown key, or
    not exactly one unknown member; or a fact has a row without its dimension key. It is not
    published."""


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


@dataclass(frozen=True)
class HrisInputs:
    """The HRIS silver version dim_employee reads, and the snapshot dates each silver run
    rebuilt: what tells an incremental build where to start (SPEC §10.5)."""

    version: versions.Version
    touched: Mapping[str, tuple[date, ...]]  # silver run id -> the snapshot dates it rebuilt

    @property
    def latest(self) -> date | None:
        """The newest snapshot date silver holds: every date was rebuilt by some run."""
        return max((d for days in self.touched.values() for d in days), default=None)


@dataclass(frozen=True)
class JobboardInputs:
    """The job board silver version the fact reads, and the event dates each silver run
    rebuilt."""

    version: versions.Version
    touched: Mapping[str, tuple[date, ...]]  # silver run id -> the event dates it rebuilt


@dataclass(frozen=True)
class SchedulingInputs:
    """The scheduling silver version the pipeline reads, and the event dates each silver run
    rebuilt."""

    version: versions.Version
    touched: Mapping[str, tuple[date, ...]]  # silver run id -> the event dates it rebuilt


@dataclass(frozen=True)
class AtsTouched:
    """One ATS silver run's touched file (ADR-0022 §4): per source table, the UTC dates of
    the rows from new extracts, and whether the baseline changed."""

    dates: Mapping[str, tuple[date, ...]]  # source table, e.g. offers -> dates
    baseline_changed: bool


@dataclass
class _Inputs:
    """What tables are built from, resolved the first time a table needs it."""

    lake: Lake
    given_window: Window | None
    mode: GoldMode = "incremental"
    reprocess_days: int = 0
    run_id: str = ""  # stamped on the rows a fact's merge changes
    interviewer_soft_cap: int = 4  # fct_interview's is_overloaded (config/pipeline)
    # Run on a table's written version, for the record: what a build learns only once it is
    # written (an observed count, or a count of the rows it wrote).
    after_write: dict[str, Callable[[DataFrame], Mapping[str, Any]]] = field(default_factory=dict)
    _window: Window | None = None
    _ats: AtsInputs | None = None
    _hris: HrisInputs | None = None
    _scheduling: SchedulingInputs | None = None
    _jobboard: JobboardInputs | None = None
    # A partitioned table's dates to rewrite in its live version; absent: a new version.
    in_place: dict[str, Sequence[date]] = field(default_factory=dict)
    # A partitioned table's write tasks, about one per partition (ADR-0023, ADR-0029).
    write_tasks: dict[str, int] = field(default_factory=dict)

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

    @property
    def hris(self) -> HrisInputs:
        if self._hris is None:
            self._hris = hris_inputs(self.lake)
        return self._hris

    @property
    def scheduling(self) -> SchedulingInputs:
        if self._scheduling is None:
            self._scheduling = scheduling_inputs(self.lake)
        return self._scheduling

    def events(self) -> DataFrame:
        root = self.lake.paths.silver(silver_scheduling.TABLE)
        key = self.scheduling.version.key(root)
        return self.lake.read_parquet(key, silver_scheduling.SCHEDULING_EVENTS_SCHEMA)

    @property
    def jobboard(self) -> JobboardInputs:
        if self._jobboard is None:
            self._jobboard = stream_inputs(self.lake, silver_jobboard.BRONZE)
        return self._jobboard

    def ats_table(self, table: str) -> DataFrame:
        name = silver_ats.SILVER_TABLES[table]
        key = self.ats.version.key(self.lake.paths.silver(name))
        return self.lake.read_parquet(key, silver_ats.SCHEMAS[table])


@dataclass(frozen=True)
class GoldTable:
    name: str
    schema: StructType
    build: Callable[[_Inputs], DataFrame]
    reads: tuple[str, ...]  # what it is built from: "window", "ats", "hris", "scheduling"
    sort_by: tuple[str, ...]  # the written rows' order, so a rebuild writes the same file
    # Run on the written version before it is published; what it returns goes into the record.
    check: Callable[[DataFrame], Mapping[str, Any] | None]
    key: str | None = None  # a dimension's surrogate key column
    natural: str | None = None  # a dimension's natural key column: null in the unknown member
    partition_by: str | None = None  # a large fact's partition column


def _dimension(
    module: Any, build: Callable[[_Inputs], DataFrame], reads: tuple[str, ...]
) -> GoldTable:
    """A dimension: sorted by its surrogate key, which `check_keys` checks before publishing."""
    table, key, natural = module.TABLE, module.KEY, module.NATURAL
    return GoldTable(
        name=table,
        schema=module.SCHEMA,
        build=build,
        reads=reads,
        sort_by=(key,),
        check=lambda df: check_keys(df, table, key, natural),
        key=key,
        natural=natural,
    )


def _employees(i: _Inputs) -> DataFrame:
    """dim_employee, built incrementally where its last build allows (ADR-0026)."""
    root = i.lake.paths.silver(silver_hris.TABLE)
    snapshots = i.lake.read_parquet(i.hris.version.key(root), silver_hris.SCHEMA)
    previous, since = _employee_baseline(i)
    tasks = max(1, len(snapshots.inputFiles()))  # about one per snapshot date (ADR-0039)
    built = dim_employee.build(snapshots, previous=previous, since=since, tasks=tasks)
    i.after_write[dim_employee.TABLE] = lambda _written: {
        "since": None if since is None else since.isoformat(),
        "clamped_effective_dates": int(built.clamped.get["clamped"]),
    }
    return built.table


def _employee_baseline(i: _Inputs) -> tuple[DataFrame | None, date | None]:
    """Where an incremental dim_employee build starts: the live version, and the earliest
    snapshot date a silver run rebuilt since that version was built, or the first day of the
    trailing `reprocess_days`, whichever is earlier. (None, None) means a full build: asked
    for, the first one, a live version whose run left no record of what it read, or one
    written before `role_start_date` existed, which can't seed the fold (ADR-0038)."""
    lake = i.lake
    live = versions.live(lake, pointer(dim_employee.TABLE))
    if i.mode == "full" or live is None or not lake.exists(record_key(lake, live.name)):
        return None, None
    key = live.key(lake.paths.gold(dim_employee.TABLE))
    if not _has_column(lake, key, dim_employee.ROLE_START):
        return None, None
    before = lake.read_json(record_key(lake, live.name))["inputs"].get("hris")
    latest = i.hris.latest
    if before is None or latest is None:
        return None, None
    seen = set(before["runs"])
    starts = [d for run, days in i.hris.touched.items() if run not in seen for d in days]
    if i.reprocess_days:
        starts.append(latest - timedelta(days=i.reprocess_days - 1))
    since = min(starts, default=latest + timedelta(days=1))  # nothing new: nothing to fold
    previous = lake.read_parquet(key, dim_employee.SCHEMA)
    return previous, since


def _has_column(lake: Lake, key: str, column: str) -> bool:
    """Whether the Parquet under `key` has `column`, from its footers."""
    return lake.exists(key) and column in lake.spark.read.parquet(lake.paths.uri(key)).columns


def _movements(i: _Inputs) -> DataFrame:
    """fct_employee_movement, from the live dim_employee and ATS silver's internal hires."""
    live = versions.live(i.lake, pointer(dim_employee.TABLE))
    if live is None:
        raise GoldInputError(
            "no dim_employee yet: build it first (`hirestream run gold --tables dim_employee`)"
        )
    employees = i.lake.read_parquet(
        live.key(i.lake.paths.gold(dim_employee.TABLE)), dim_employee.SCHEMA
    )
    hires = fct_employee_movement.internal_hires(
        i.ats_table("applications"), i.ats_table("offers"), i.ats_table("candidates")
    )
    i.after_write[fct_employee_movement.TABLE] = lambda _written: {"dim_employee": live.name}
    return fct_employee_movement.build(employees, hires, i.window.sim_start)


def _pipeline(i: _Inputs) -> DataFrame:
    """fct_application_pipeline: the touched applications recomputed and merged into the
    previous version, or every application (ADR-0027)."""
    lake, table = i.lake, fct_application_pipeline.TABLE
    apps = i.ats_table("applications")
    changes = i.ats_table("application_stage_changes")
    offers = i.ats_table("offers")
    candidates, requisitions = i.ats_table("candidates"), i.ats_table("requisitions")
    events = i.events()
    channels = [name for name, _ in dim_source_channel.CHANNELS]
    live = versions.live(lake, pointer(table))
    previous = (
        None
        if live is None
        else lake.read_parquet(live.key(lake.paths.gold(table)), fct_application_pipeline.SCHEMA)
    )
    ats = ats_touched(lake)
    plan = _pipeline_plan(i, live, ats)
    touched = None
    if plan is not None:
        touched = fct_application_pipeline.touched_applications(
            apps, changes, offers, candidates, requisitions, events, *plan
        )
        key = fct_application_pipeline.KEY
        apps, changes, offers = (
            df.join(touched, key, "left_semi") for df in (apps, changes, offers)
        )
    rows = fct_application_pipeline.build(
        apps, changes, offers, candidates, requisitions, events, channels
    )
    seen = {"ats": sorted(ats), "scheduling": sorted(i.scheduling.touched)}
    stamp = F.col(fct_application_pipeline.UPDATED_RUN) == F.lit(i.run_id)
    # Counted from what was written, not observed during the build: Spark prunes the plan of
    # an empty build, and an observation on it then holds no row at all.
    i.after_write[table] = lambda written: {
        "full": touched is None,
        "recomputed": (written if touched is None else touched).count(),
        "updated": written.where(stamp).count(),
        "runs": seen,  # the silver runs this build has seen: the next one starts after them
    }
    return fct_application_pipeline.merge(rows, previous, touched, i.run_id)


def _pipeline_plan(
    i: _Inputs, live: versions.Version | None, ats: Mapping[str, AtsTouched]
) -> tuple[Mapping[str, Sequence[date]], Sequence[date]] | None:
    """What an incremental pipeline build recomputes: per ATS source table, and for scheduling,
    the dates touched by silver runs the live version's build hasn't seen, plus each source's
    trailing `reprocess_days`. None means every application: asked for, a first build, a live
    version whose run left no record of what it saw, or a new ATS baseline (rows may be gone)."""
    lake = i.lake
    if i.mode == "full" or live is None or not lake.exists(record_key(lake, live.name)):
        return None
    entry = lake.read_json(record_key(lake, live.name))["tables"].get(
        fct_application_pipeline.TABLE
    )
    if entry is None or "runs" not in entry:
        return None
    seen_ats, seen_events = set(entry["runs"]["ats"]), set(entry["runs"]["scheduling"])
    new = [t for run, t in ats.items() if run not in seen_ats]
    if any(t.baseline_changed for t in new):
        return None
    tables: dict[str, set[date]] = {name: set() for name in silver_ats.SILVER_TABLES}
    for touched in new:
        for name, days in touched.dates.items():
            tables[name].update(days)
    touched_events = i.scheduling.touched
    event_dates = {
        d for run, days in touched_events.items() if run not in seen_events for d in days
    }
    if i.reprocess_days:
        span = range(i.reprocess_days)
        newest = max(
            (d for t in ats.values() for days in t.dates.values() for d in days), default=None
        )
        if newest is not None:
            for wanted in tables.values():
                wanted.update(newest - timedelta(days=k) for k in span)
        latest = max((d for days in touched_events.values() for d in days), default=None)
        if latest is not None:
            event_dates.update(latest - timedelta(days=k) for k in span)
    return {name: sorted(days) for name, days in tables.items()}, sorted(event_dates)


def _jobboard_events(i: _Inputs) -> DataFrame:
    """fct_jobboard_event: every date's partition for a full build, or only the dates silver
    touched since the last build and the trailing window, rewritten in the live version
    (ADR-0029)."""
    lake, table = i.lake, fct_jobboard_event.TABLE
    employees = _live_employees(i)
    root = lake.paths.silver(silver_jobboard.TABLE)
    events = lake.read_parquet(i.jobboard.version.key(root), silver_jobboard.JOBBOARD_EVENTS_SCHEMA)
    dates = _jobboard_plan(i, versions.live(lake, pointer(table)))
    every = {d for days in i.jobboard.touched.values() for d in days}  # silver's dates
    tasks = max(1, len(every if dates is None else dates))
    i.write_tasks[table] = tasks
    if dates is not None:
        events = events.where(F.col(silver_jobboard.PARTITION).isin(list(dates)))
        i.in_place[table] = dates
    seen = sorted(i.jobboard.touched)
    i.after_write[table] = lambda _written: {
        "full": dates is None,
        "dates_rewritten": None if dates is None else len(dates),
        "runs": {"jobboard": seen},  # the silver runs this build has seen
        "silver_version": i.jobboard.version.name,
    }
    return fct_jobboard_event.build(events, employees, i.ats_table("requisitions"), tasks)


def _jobboard_plan(i: _Inputs, live: versions.Version | None) -> list[date] | None:
    """The event dates an incremental build rewrites: those of silver runs the live version's
    build hasn't seen, and the trailing `reprocess_days` before silver's newest date. None means
    a full build into a new version: asked for, a first build, a live version whose run left no
    record of what it saw, or a new silver version (a bulk rebuild may change any date)."""
    lake = i.lake
    if i.mode == "full" or live is None or not lake.exists(record_key(lake, live.name)):
        return None
    entry = lake.read_json(record_key(lake, live.name))["tables"].get(fct_jobboard_event.TABLE)
    if entry is None or "runs" not in entry:
        return None
    if entry.get("silver_version") != i.jobboard.version.name:
        return None
    seen = set(entry["runs"]["jobboard"])
    touched = i.jobboard.touched
    dates = {d for run, days in touched.items() if run not in seen for d in days}
    latest = max((d for days in touched.values() for d in days), default=None)
    if latest is not None and i.reprocess_days:
        dates.update(latest - timedelta(days=k) for k in range(i.reprocess_days))
    return sorted(dates)


def _jobboard_daily(i: _Inputs) -> DataFrame:
    """agg_jobboard_req_daily, rebuilt from the live fct_jobboard_event."""
    table = fct_jobboard_event.TABLE
    live = versions.live(i.lake, pointer(table))
    if live is None:
        raise GoldInputError(
            f"no {table} yet: build it first (`hirestream run gold --tables {table}`)"
        )
    events = i.lake.read_parquet(live.key(i.lake.paths.gold(table)), fct_jobboard_event.SCHEMA)
    i.after_write[agg_jobboard_req_daily.TABLE] = lambda _written: {table: live.name}
    return agg_jobboard_req_daily.build(events)


def _live_employees(i: _Inputs) -> DataFrame:
    live = versions.live(i.lake, pointer(dim_employee.TABLE))
    if live is None:
        raise GoldInputError(
            "no dim_employee yet: build it first (`hirestream run gold --tables dim_employee`)"
        )
    return i.lake.read_parquet(live.key(i.lake.paths.gold(dim_employee.TABLE)), dim_employee.SCHEMA)


def _interview_rows(i: _Inputs) -> DataFrame:
    """fct_interview, from scheduling silver, the live dim_employee and ATS silver (ADR-0028)."""
    live = versions.live(i.lake, pointer(dim_employee.TABLE))
    if live is None:
        raise GoldInputError(
            "no dim_employee yet: build it first (`hirestream run gold --tables dim_employee`)"
        )
    employees = i.lake.read_parquet(
        live.key(i.lake.paths.gold(dim_employee.TABLE)), dim_employee.SCHEMA
    )
    i.after_write[fct_interview.TABLE] = lambda _written: {"dim_employee": live.name}
    return fct_interview.build(
        i.events(),
        employees,
        i.ats_table("applications"),
        i.ats_table("candidates"),
        i.ats_table("requisitions"),
        i.interviewer_soft_cap,
    )


TABLES: Final[Mapping[str, GoldTable]] = {
    t.name: t
    for t in (
        _dimension(
            dim_date,
            lambda i: dim_date.build(i.lake.spark, i.window.sim_start, i.window.sim_end),
            ("window",),
        ),
        _dimension(dim_source_channel, lambda i: dim_source_channel.build(i.lake.spark), ()),
        _dimension(
            dim_requisition,
            lambda i: dim_requisition.build(i.ats_table("requisitions"), i.ats.data_as_of),
            ("ats",),
        ),
        _dimension(
            dim_candidate,
            lambda i: dim_candidate.build(i.ats_table("candidates"), i.ats_table("applications")),
            ("ats",),
        ),
        _dimension(dim_employee, _employees, ("hris",)),
        GoldTable(
            name=fct_employee_movement.TABLE,
            schema=fct_employee_movement.SCHEMA,
            build=_movements,
            reads=("window", "ats"),
            sort_by=("employee_id", "movement_date_key", "movement_type"),
            check=lambda df: check_movements(df),
        ),
        GoldTable(
            name=fct_application_pipeline.TABLE,
            schema=fct_application_pipeline.SCHEMA,
            build=_pipeline,
            reads=("ats", "scheduling"),
            sort_by=(fct_application_pipeline.KEY,),
            check=lambda df: check_pipeline(df),
        ),
        GoldTable(
            name=fct_interview.TABLE,
            schema=fct_interview.SCHEMA,
            build=_interview_rows,
            reads=("scheduling", "ats"),
            sort_by=("interview_id", "interviewer_employee_id"),
            check=lambda df: check_interviews(df),
        ),
        GoldTable(
            name=fct_jobboard_event.TABLE,
            schema=fct_jobboard_event.SCHEMA,
            build=_jobboard_events,
            reads=("jobboard", "ats"),
            sort_by=("event_ts_utc", "event_id"),
            check=lambda df: check_jobboard(df),
            partition_by=fct_jobboard_event.PARTITION,
        ),
        GoldTable(
            name=agg_jobboard_req_daily.TABLE,
            schema=agg_jobboard_req_daily.SCHEMA,
            build=_jobboard_daily,
            reads=(),
            sort_by=("event_date_key", "requisition_sk"),
            check=lambda df: None,
        ),
    )
}


@dataclass(frozen=True)
class TableResult:
    version: str
    rows: int
    published: bool  # by this call; False when an earlier attempt of the run published it
    notes: Mapping[str, Any] = field(default_factory=dict)  # what the build and check found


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
    interviewer_soft_cap: int = 4,
) -> GoldRun:
    """Build `tables` (default: all of TABLES). `window` overrides the generator's, for tests.
    `mode` and `reprocess_days` decide where an incremental dim_employee build starts; the other
    tables rebuild in full either way."""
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
    inputs = _Inputs(lake, window, mode, reprocess_days, run_context.run_id, interviewer_soft_cap)
    results = {name: _build(lake, TABLES[name], inputs, run_context.run_id) for name in names}
    reads = {r for name in names for r in TABLES[name].reads}
    record = {
        "version": RECORD_VERSION,
        "run_id": run_context.run_id,
        "mode": mode,
        "as_of": as_of.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "reprocess_days": reprocess_days,
        "tables": {
            name: {"version": r.version, "rows": r.rows, "published": r.published, **r.notes}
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
            # The silver runs dim_employee has now seen: the next build starts after them.
            "hris": None
            if "hris" not in reads
            else {"version": inputs.hris.version.name, "runs": sorted(inputs.hris.touched)},
            "scheduling": None
            if "scheduling" not in reads
            else {"version": inputs.scheduling.version.name},
            "jobboard": None
            if "jobboard" not in reads
            else {"version": inputs.jobboard.version.name},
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
    frame = table.build(inputs)
    dates = inputs.in_place.pop(table.name, None)
    if dates is not None and live is not None and table.partition_by is not None:
        return _rewrite_in_place(lake, table, inputs, frame, live)
    version = versions.target(lake, [root], run_id, live, new=True)
    key = version.key(root)
    partitions = [table.partition_by] if table.partition_by else []
    tasks = inputs.write_tasks.pop(table.name, None)
    rows = lake.write_table(
        frame, key, partition_by=partitions, sort_by=list(table.sort_by), tasks=tasks
    )
    written = lake.read_parquet(key, table.schema)
    notes = dict(inputs.after_write.pop(table.name, _no_notes)(written))
    notes.update(table.check(written) or {})
    versions.publish(lake, pointer(table.name), version, replacing=live)
    versions.prune(lake, [root], keep=(version, live))
    return TableResult(version.name, rows, published=True, notes=notes)


def _rewrite_in_place(
    lake: Lake, table: GoldTable, inputs: _Inputs, frame: DataFrame, live: versions.Version
) -> TableResult:
    """An incremental run of a partitioned fact: replace the partitions `frame` holds in the
    live version and leave the others, as silver's incremental runs do (ADR-0024). Each
    partition is a function of its date's silver and the dimensions, so a retry after a crash
    writes the same files. Nothing is published: the live version stays live."""
    assert table.partition_by is not None
    key = live.key(lake.paths.gold(table.name))
    tasks = inputs.write_tasks.pop(table.name, None)
    lake.write_partitioned(
        frame, key, [table.partition_by], sort_by=list(table.sort_by), tasks=tasks
    )
    written = lake.read_parquet(key, table.schema)
    notes = dict(inputs.after_write.pop(table.name, _no_notes)(written))
    notes.update(table.check(written) or {})
    return TableResult(live.name, written.count(), published=False, notes=notes)


def _no_notes(_written: DataFrame) -> Mapping[str, Any]:
    return {}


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


def check_movements(df: DataFrame) -> Mapping[str, Any]:
    """fct_employee_movement before it is published: every row keys the version it moved to.
    Returns its rows per movement type, `other` included, for the record (ADR-0026)."""
    stats = df.groupBy("movement_type").agg(
        F.count(F.lit(1)).alias("rows"), F.count_if(F.col("to_employee_sk").isNull()).alias("bad")
    )
    found = {r["movement_type"]: (r["rows"], r["bad"]) for r in stats.collect()}
    if bad := sum(b for _, b in found.values()):
        raise GoldKeyError(f"{fct_employee_movement.TABLE}: {bad} row(s) have no to_employee_sk")
    return {"movement_types": {t: found[t][0] for t in fct_employee_movement.TYPES if t in found}}


def check_jobboard(df: DataFrame) -> Mapping[str, Any]:
    """fct_jobboard_event's counts for the record: suspected bots by rule (G-JB-02 warns above
    15%), and keys left unresolved (G-JB-01 warns above 0.1%). Nothing here stops a publish."""
    stats = df.agg(
        F.count(F.lit(1)).alias("rows"),
        F.count_if(F.col("is_suspected_bot")).alias("bots"),
        F.count_if(F.col("requisition_sk") == keys.UNKNOWN).alias("requisitions"),
        F.count_if(F.col("employee_sk") == keys.UNKNOWN).alias("employees"),
    ).first()
    assert stats is not None  # an aggregate always has one row
    rules = {r["bot_rule"]: r["count"] for r in df.groupBy("bot_rule").count().collect()}
    return {
        "suspected_bot_events": stats["bots"],
        "bot_rules": {rule: rules[rule] for rule in fct_jobboard_event.RULES if rule in rules},
        "unresolved_requisitions": stats["requisitions"],
        "unresolved_employees": stats["employees"],
    }


def check_interviews(df: DataFrame) -> Mapping[str, Any]:
    """fct_interview before it is published: one row per (interview, interviewer) (G-INT-01) and
    no negative latency (G-INT-02). Returns, for the record, the rows per final status, the
    interviewer keys left unresolved (G-INT-03 warns above 0.1%), and the median latency of
    overloaded and other interviewers' feedback, whose ratio is HT1."""
    pair = ("interview_id", "interviewer_employee_id")
    stats = df.agg(
        F.count(F.lit(1)).alias("rows"),
        F.count_distinct(*(F.col(c) for c in pair)).alias("pairs"),
        F.count_distinct("interview_id").alias("interviews"),
        F.count_if(F.col("feedback_latency_hours") < 0).alias("negative"),
        F.count_if(F.col("interviewer_employee_sk") == keys.UNKNOWN).alias("unresolved"),
        F.median(F.when(F.col("is_overloaded"), F.col("feedback_latency_hours"))).alias("over"),
        F.median(F.when(~F.col("is_overloaded"), F.col("feedback_latency_hours"))).alias("normal"),
    ).first()
    assert stats is not None  # an aggregate always has one row
    if stats["rows"] != stats["pairs"]:
        raise GoldKeyError(
            f"{fct_interview.TABLE}: {stats['rows'] - stats['pairs']} row(s) share an "
            "(interview_id, interviewer) with another row"
        )
    if stats["negative"]:
        raise GoldCheckError(
            f"{fct_interview.TABLE}: {stats['negative']} row(s) have feedback before the end"
        )
    found = {r["final_status"]: r["count"] for r in df.groupBy("final_status").count().collect()}
    return {
        "interviews": stats["interviews"],
        "unresolved_interviewers": stats["unresolved"],
        "final_status": {s: found[s] for s in fct_interview.STATUSES if s in found},
        "median_latency_hours": {"normal": stats["normal"], "overloaded": stats["over"]},
    }


def check_pipeline(df: DataFrame) -> Mapping[str, Any]:
    """fct_application_pipeline before it is published (G-APP-01): one row per application.
    Returns its rows per outcome, for the record."""
    key = fct_application_pipeline.KEY
    stats = df.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct(key).alias("apps")).first()
    assert stats is not None  # an aggregate always has one row
    if stats["rows"] != stats["apps"]:
        raise GoldKeyError(
            f"{fct_application_pipeline.TABLE}: {stats['rows'] - stats['apps']} row(s) share an "
            f"{key} with another row"
        )
    found = {r["outcome"]: r["count"] for r in df.groupBy("outcome").count().collect()}
    order = fct_application_pipeline.OUTCOMES.values()
    return {"outcomes": {o: found[o] for o in order if o in found}}


def ats_touched(lake: Lake) -> dict[str, AtsTouched]:
    """Every ATS silver run's touched file, by run id (ADR-0022 §4)."""
    tables = {lake.paths.silver(name): table for table, name in silver_ats.SILVER_TABLES.items()}
    out = {}
    for r in lake.read_json_files(lake.paths.state(TOUCHED)):
        if r.get("source") != silver_ats.SOURCE:
            continue
        dates = {}
        for path, entry in r["tables"].items():
            if path in tables:
                [days] = entry.values()  # updated_dates, or change_dates for stage changes
                dates[tables[path]] = tuple(sorted(date.fromisoformat(d) for d in days))
        out[r["run_id"]] = AtsTouched(dates, bool(r["baseline_changed"]))
    return out


def stream_inputs(lake: Lake, source: str) -> JobboardInputs:
    """A stream source's live silver version, and the event dates each of its runs rebuilt."""
    live = versions.live(lake, source)
    if live is None:
        raise GoldInputError(
            f"no {source} silver yet: run `hirestream run silver --source {source}` first"
        )
    touched = {
        r["run_id"]: tuple(sorted(date.fromisoformat(d) for d in r["event_dates"]))
        for r in lake.read_json_files(lake.paths.state(TOUCHED))
        if r.get("source") == source
    }
    return JobboardInputs(live, touched)


def scheduling_inputs(lake: Lake) -> SchedulingInputs:
    """The live scheduling silver version, and the event dates each of its runs rebuilt."""
    source = silver_scheduling.BRONZE
    live = versions.live(lake, source)
    if live is None:
        raise GoldInputError(
            "no scheduling silver yet: run `hirestream run silver --source scheduling` first"
        )
    touched = {
        r["run_id"]: tuple(sorted(date.fromisoformat(d) for d in r["event_dates"]))
        for r in lake.read_json_files(lake.paths.state(TOUCHED))
        if r.get("source") == source
    }
    return SchedulingInputs(live, touched)


def hris_inputs(lake: Lake) -> HrisInputs:
    """The live HRIS silver version, and the snapshot dates each silver HRIS run rebuilt, from
    `state/touched_partitions/<run_id>/hris.json` (ADR-0019 §9)."""
    live = versions.live(lake, silver_hris.SOURCE)
    if live is None:
        raise GoldInputError("no HRIS silver yet: run `hirestream run silver --source hris` first")
    touched = {
        r["run_id"]: tuple(sorted(date.fromisoformat(d) for d in r["snapshot_dates"]))
        for r in lake.read_json_files(lake.paths.state(TOUCHED))
        if r.get("source") == silver_hris.SOURCE
    }
    return HrisInputs(live, touched)


def generator_window(lake: Lake) -> Window:
    """The simulation window of the lake's backfill, from `_runs/<run_id>/manifest.json`."""
    runs = [n for n in lake.children(RUNS) if lake.exists(f"{RUNS}/{n}/manifest.json")]
    if len(runs) != 1:
        found = ", ".join(runs) if runs else "none"
        raise GoldInputError(
            f"gold needs the simulation window from exactly one generator run in {RUNS}/, "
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
