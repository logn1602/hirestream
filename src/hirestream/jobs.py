"""The pipeline's Spark jobs, run the same way on a laptop and on EMR Serverless (ADR-0060).

`hirestream run silver`, `run gold` and `dq run` load the config, read the salt and check their
options, then call these. On EMR Serverless, `hirestream.emr_main` calls them from a job spec that
`hirestream cloud submit` resolved on the laptop. So the code that reads and writes the lake, and
every line a job prints, is one code path in both modes. Standard library, pyspark and the
package's Spark code only (ADR-0018): EMR Serverless has nothing else.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any, Final, cast

from hirestream import alerts

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from hirestream.dq.runner import DqRun
    from hirestream.dq.spec import CheckSpec, Layer
    from hirestream.transforms.common.lake import Lake
    from hirestream.transforms.common.lineage import RunContext
    from hirestream.transforms.common.manifest import Mode
    from hirestream.transforms.common.pii import PiiKey

Echo = Callable[[str], None]
SILVER_SOURCES: Final = ("scheduling", "jobboard", "ats", "hris")  # SPEC §9.2
HASHED_SOURCES: Final = ("ats", "hris")  # silver hashes their emails: they need the PII salt
SILVER_MODES: Final = ("incremental", "bulk")
DQ_LAYERS: Final = ("silver", "gold", "warehouse")


class JobError(RuntimeError):
    """A job stopped on an error it expects (bad input, a version conflict); the message says
    which command and why, and is meant for the person who ran it."""


def silver(
    lake: Lake,
    source: str,
    context: RunContext,
    *,
    mode: Mode,
    as_of: datetime,
    window_hours: int,
    key: PiiKey | None,
    echo: Echo,
    arrived_by: datetime | None = None,
) -> None:
    """Build one source's silver tables (SPEC §9); `key` for the sources that hash emails.
    `arrived_by` ends a stream source's listing window at another time than `as_of` (ADR-0065)."""
    if source in HASHED_SOURCES:
        if key is None:
            raise JobError(f"run silver --source {source}: the PII salt is required")
        hashed = _silver_ats if source == "ats" else _silver_hris
        hashed(lake, key, context, mode, as_of, echo)
        return
    from hirestream.transforms import silver_jobboard, silver_scheduling
    from hirestream.transforms.common import stream_silver
    from hirestream.transforms.common.manifest import BronzeChangedError
    from hirestream.transforms.common.versions import VersionConflictError

    sources = {
        "scheduling": silver_scheduling.stream_source,
        "jobboard": silver_jobboard.stream_source,
    }
    if source not in sources:
        raise JobError(f"run silver: no source {source!r}; choose from {SILVER_SOURCES}")
    try:
        result = stream_silver.run(
            lake,
            sources[source](lake.spark),
            context,
            mode=mode,
            as_of=as_of,
            window=window_hours,
            arrived_by=arrived_by,
        )
    except (BronzeChangedError, VersionConflictError, ValueError) as exc:
        raise JobError(f"run silver --source {source}: {exc}") from exc
    record = result.record
    note = " (already finished: nothing to do)" if result.skipped else ""
    head = f"run_id={record.run_id} source={source} mode={record.mode}"
    listed = "" if arrived_by is None else f" arrived_by={iso(arrived_by)}"
    echo(f"{head} as_of={iso(record.as_of)}{listed}{note}")
    echo(counts_line(record.counts))
    if result.partitions is not None:
        bronze = sum(f.size for f in record.objects) / 2**20
        echo(f"dedup: {result.partitions:,} partitions for {bronze:,.1f} MiB of bronze")
    touched = record.touched
    span = f" ({touched[0]} .. {touched[-1]})" if touched else ""
    echo(f"touched: {len(touched)} event_date partition{'' if len(touched) == 1 else 's'}{span}")
    _version_line(result.version, result.published, echo)


def _silver_ats(
    lake: Lake, key: PiiKey, context: RunContext, mode: Mode, moment: datetime, echo: Echo
) -> None:
    """ATS silver: the five tables rebuilt from the current baseline (ADR-0022)."""
    from hirestream.transforms import silver_ats
    from hirestream.transforms.common.pii import PiiKeyError
    from hirestream.transforms.common.versions import VersionConflictError

    try:
        result = silver_ats.run(lake, key, context, mode=mode, as_of=moment)
    except (silver_ats.AtsSilverError, PiiKeyError, VersionConflictError, ValueError) as exc:
        raise JobError(f"run silver --source ats: {exc}") from exc
    record = result.record
    note = " (already finished: nothing to do)" if result.skipped else ""
    head = f"run_id={record.run_id} source=ats mode={record.mode}"
    echo(f"{head} as_of={iso(record.as_of)}{note}")
    count = len(record.extracts)
    what = "rebuilt" if record.rebuilt else "nothing new: tables unchanged"
    fresh = ", a new baseline" if record.baseline_changed else ""
    echo(
        f"baseline {record.baseline}: {count} extract{'' if count == 1 else 's'} "
        f"({len(record.new_extracts)} new{fresh}); {what}"
    )
    for table, c in record.counts.items():
        rows = f"{c['written']:,} row{'' if c['written'] == 1 else 's'}"
        echo(f"{table}: {rows} ({c['read']:,} read, {c['superseded']:,} superseded)")
    days = sorted({d for dates in record.touched.values() for d in dates})
    span = f" ({days[0]} .. {days[-1]})" if days else ""
    echo(f"touched: {len(days)} date{'' if len(days) == 1 else 's'}{span}")
    _version_line(result.version, result.published, echo)


def _silver_hris(
    lake: Lake, key: PiiKey, context: RunContext, mode: Mode, moment: datetime, echo: Echo
) -> None:
    """HRIS silver: each new snapshot date rebuilt from its latest revision (ADR-0023)."""
    from hirestream.transforms import silver_hris
    from hirestream.transforms.common.manifest import BronzeChangedError
    from hirestream.transforms.common.pii import PiiKeyError
    from hirestream.transforms.common.versions import VersionConflictError

    errors = (silver_hris.HrisSilverError, BronzeChangedError, PiiKeyError, VersionConflictError)
    try:
        result = silver_hris.run(lake, key, context, mode=mode, as_of=moment)
    except (*errors, ValueError) as exc:
        raise JobError(f"run silver --source hris: {exc}") from exc
    record = result.record
    c = record.counts
    note = " (already finished: nothing to do)" if result.skipped else ""
    echo(f"run_id={record.run_id} source=hris mode={record.mode} as_of={iso(record.as_of)}{note}")
    quarantined = c["quarantined"]
    reasons = ", ".join(f"{code} {n:,}" for code, n in quarantined.items())
    echo(
        f"files: {c['files']:,} new, {c['files_read']:,} read, {len(result.superseded):,} "
        f"superseded · lines: {c['lines']:,} · written: {c['written']:,} · collapsed: "
        f"{c['collapsed']:,} · quarantined: {sum(quarantined.values()):,}"
        f"{f' ({reasons})' if reasons else ''}"
    )
    days = record.touched
    span = f" ({days[0]} .. {days[-1]})" if days else ""
    echo(f"touched: {len(days)} snapshot_date partition{'' if len(days) == 1 else 's'}{span}")
    _version_line(result.version, result.published, echo)


def gold(
    lake: Lake,
    context: RunContext,
    *,
    tables: Sequence[str] | None,
    mode: str,
    as_of: datetime,
    reprocess_days: int,
    interviewer_soft_cap: int,
    echo: Echo,
) -> None:
    """Build gold tables from silver (SPEC §10, ADR-0025 to ADR-0029, ADR-0038)."""
    from hirestream.transforms import gold as gold_tables
    from hirestream.transforms.common.versions import VersionConflictError

    if mode not in gold_tables.MODES:
        raise JobError(f"run gold: no mode {mode!r}; choose from {gold_tables.MODES}")
    errors = (
        gold_tables.GoldInputError,
        gold_tables.GoldKeyError,
        gold_tables.GoldCheckError,
        VersionConflictError,
    )
    try:
        result = gold_tables.run(
            lake,
            context,
            tables=None if tables is None else list(tables),
            mode=cast("gold_tables.GoldMode", mode),  # checked against MODES above
            as_of=as_of,
            reprocess_days=reprocess_days,
            interviewer_soft_cap=interviewer_soft_cap,
        )
    except (*errors, ValueError) as exc:
        raise JobError(f"run gold: {exc}") from exc
    _gold_report(result, echo)


def _gold_report(result: Any, echo: Echo) -> None:
    record = result.record
    note = " (already finished: nothing to do)" if result.skipped else ""
    echo(f"run_id={result.run_id} mode={record['mode']} as_of={record['as_of']}{note}")
    for name, built in result.tables.items():
        published = " (published)" if built.published else ""
        rows = f"{built.rows:,} row{'' if built.rows == 1 else 's'}"
        echo(f"{name}: {rows} · version {built.version}{published}")
    window, ats = record["inputs"]["window"], record["inputs"]["ats"]
    if window is not None:
        echo(f"window: {window['sim_start']} .. {window['sim_end']}")
    if ats is not None:
        echo(
            f"ats silver: version {ats['version']}, extract {ats['extract']}, "
            f"data as of {ats['data_as_of']}"
        )
    hris = record["inputs"].get("hris")
    if hris is not None:
        runs = len(hris["runs"])
        echo(f"hris silver: version {hris['version']}, {runs} run{'' if runs == 1 else 's'}")
    employees = record["tables"].get("dim_employee", {})
    if "since" in employees:
        start = "a full build" if employees["since"] is None else f"from {employees['since']}"
        clamped = employees["clamped_effective_dates"]
        dates = f"{clamped} clamped effective date{'' if clamped == 1 else 's'}"
        echo(f"employee versions: {start}; {dates}")
    movements = record["tables"].get("fct_employee_movement", {}).get("movement_types")
    if movements is not None:
        counts = ", ".join(f"{kind} {n:,}" for kind, n in movements.items())
        echo(f"movements: {counts or 'none'}")
    scheduling = record["inputs"].get("scheduling")
    if scheduling is not None:
        echo(f"scheduling silver: version {scheduling['version']}")
    pipeline = record["tables"].get("fct_application_pipeline", {})
    if "recomputed" in pipeline:
        how = "every application" if pipeline["full"] else "the touched ones"
        echo(
            f"applications: {pipeline['recomputed']:,} recomputed ({how}), "
            f"{pipeline['updated']:,} updated"
        )
        outcomes = ", ".join(f"{kind} {n:,}" for kind, n in pipeline["outcomes"].items())
        echo(f"outcomes: {outcomes or 'none'}")
    interviews = record["tables"].get("fct_interview", {})
    if "interviews" in interviews:
        echo(
            f"interviews: {interviews['interviews']:,}, "
            f"{interviews['unresolved_interviewers']:,} unresolved interviewer keys"
        )
        statuses = ", ".join(f"{s} {n:,}" for s, n in interviews["final_status"].items())
        echo(f"final status: {statuses or 'none'}")
        medians = interviews["median_latency_hours"]
        if medians["normal"] is not None and medians["overloaded"] is not None:
            normal, overloaded = medians["normal"], medians["overloaded"]
            echo(
                f"feedback latency p50: {normal:.2f} h, overloaded {overloaded:.2f} h "
                f"(ratio {overloaded / normal:.2f})"
            )
    jobboard = record["tables"].get("fct_jobboard_event", {})
    if "suspected_bot_events" in jobboard:
        rewritten = jobboard["dates_rewritten"]
        how = "every date, a new version" if jobboard["full"] else f"{rewritten:,} dates rewritten"
        echo(f"job board: {how}; {jobboard['suspected_bot_events']:,} suspected bot events")
        rules = ", ".join(f"{rule} {n:,}" for rule, n in jobboard["bot_rules"].items())
        requisitions, unresolved = (
            jobboard["unresolved_requisitions"],
            jobboard["unresolved_employees"],
        )
        echo(
            f"bot rules: {rules or 'none'}; unresolved requisition keys {requisitions:,}, "
            f"employee keys {unresolved:,}"
        )


def dq(
    lake: Lake,
    specs: Sequence[CheckSpec],
    *,
    layer: Layer,
    run_id: str,
    as_of: datetime,
    provided: Mapping[str, DataFrame],
    echo: Echo,
) -> DqRun:
    """Run a gate's checks and report each result (SPEC §12, ADR-0030). The caller sends the
    alerts (`dq_alerts`) and stops what follows a gate that `blocked_message` names."""
    from hirestream.dq import runner, tables
    from hirestream.transforms import gold as gold_tables

    def window() -> tuple[date, date]:
        found = gold_tables.generator_window(lake)
        return found.sim_start, found.sim_end

    try:
        result = runner.run(
            lake, specs, layer=layer, run_id=run_id, as_of=as_of, window=window, provided=provided
        )
    except (tables.DqInputError, gold_tables.GoldInputError) as exc:
        raise JobError(f"dq run: {exc}") from exc
    _dq_report(result, echo)
    return result


def dq_alerts(result: DqRun) -> list[alerts.Alert]:
    """An alert for every check that didn't pass."""
    return [
        alerts.Alert(
            r.spec.id,
            r.spec.table,
            r.status,
            r.spec.blocking,
            r.observed,
            r.threshold,
            result.run_id,
            r.spec.description,
        )
        for r in result.results
        if r.status != "pass"
    ]


def send_dq_alerts(result: DqRun, warn: Echo) -> None:
    """Send the run's alerts to the console (`warn`) and Slack, when configured; a sink's
    problem is reported, not raised, so it can't silence the gate."""
    to, problems = alerts.sinks(warn)
    for problem in [*problems, *alerts.send(dq_alerts(result), to)]:
        warn(f"dq run: {problem}")


def blocked_message(result: DqRun) -> str | None:
    """Why what runs after this gate must not, or None if no blocking check failed."""
    if not (blocked := result.blocked):
        return None
    names = ", ".join(f"{r.spec.id} ({r.spec.table})" for r in blocked)
    return (
        f"dq run: {len(blocked)} blocking check{'' if len(blocked) == 1 else 's'} failed: "
        f"{names}; what runs after the {result.layer} gate must not"
    )


def _dq_report(result: DqRun, echo: Echo) -> None:
    record = result.record
    echo(
        f"run_id={result.run_id} layer={result.layer} as_of={record['as_of']} "
        f"logical_date={record['logical_date']} attempt={result.attempt}"
    )
    for r in result.results:
        observed = "-" if r.observed is None else f"{r.observed:,.4g}"
        threshold = "" if r.threshold is None else f" (threshold {r.threshold:,.4g})"
        partition = "" if r.partition is None else f" [{r.partition}]"
        echo(f"{r.spec.id} {r.spec.table}{partition}: {r.status} {observed}{threshold}")
    counts = record["status"]
    echo(
        f"checks: {record['checks']} · pass {counts['pass']} · warn {counts['warn']} · "
        f"fail {counts['fail']} · results: {record['results']}"
    )


def _version_line(version: str | None, published: bool, echo: Echo) -> None:
    """Which version of the source's tables the run wrote, and whether it published it."""
    if version is not None:
        echo(f"version: {version}{' (published)' if published else ''}")


def storage_check(lake: Lake, run_id: str, echo: Echo) -> list[str]:
    """Check what publishing relies on in the lake's store (ADR-0061): a second create of a key
    is refused, and on S3 a replace of an object that changed since it was read is refused too.
    Writes only under state/checks/<run_id>/, deleted afterwards. Returns what failed."""
    from hirestream.transforms.common.lake import PreconditionFailed

    folder = lake.paths.state("checks", run_id)
    key = f"{folder}/probe.json"
    failures: list[str] = []
    echo(f"storage check: {lake.paths.root}; {lake.store(key)}")

    def expect(ok: bool, what: str) -> None:
        echo(f"{'ok' if ok else 'FAILED'}: {what}")
        if not ok:
            failures.append(what)

    def refused(write: Callable[[], None], *errors: type[Exception]) -> bool:
        try:
            write()
        except errors:
            return True
        return False

    try:
        lake.write_new_json(key, {"n": 1})
        second = refused(lambda: lake.write_new_json(key, {"n": 2}), FileExistsError)
        expect(second and lake.read_json(key) == {"n": 1}, "a second create of a key is refused")
        first = lake.read_json_tagged(key)
        lake.swap_json(key, {"n": 3}, expected=first)
        expect(lake.read_json(key) == {"n": 3}, "a replace of what was read goes through")
        if lake.paths.root.startswith("s3a:"):
            stale = refused(
                lambda: lake.swap_json(key, {"n": 4}, expected=first), PreconditionFailed
            )
            expect(
                stale and lake.read_json(key) == {"n": 3},
                "a replace of what changed since it was read is refused",
            )
            taken = refused(
                lambda: lake.swap_json(key, {"n": 5}, expected=None), PreconditionFailed
            )
            expect(taken, "a first publish onto an existing pointer is refused")
        else:
            echo("skipped: conditional replaces; a local lake has one writer (ADR-0061)")
    finally:
        lake.delete_tree(folder)
    echo(f"storage check: {'passed' if not failures else f'{len(failures)} failed'}")
    return failures


def parse_as_of(text: str | None) -> datetime:
    """A run's as-of time from ISO-8601, UTC when it names no zone; now, to the hour, for None.
    Raises ValueError on anything else."""
    if text is None:
        return datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"not an ISO-8601 time: {text!r}") from exc
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def counts_line(counts: Mapping[str, Any]) -> str:
    quarantined = counts["quarantined"]
    reasons = ", ".join(f"{code} {n:,}" for code, n in quarantined.items())
    return (
        f"objects: {counts['objects']:,} · lines: {counts['lines']:,} · written: "
        f"{counts['written']:,} · duplicates: {counts['duplicates']:,} · quarantined: "
        f"{sum(quarantined.values()):,}{f' ({reasons})' if reasons else ''}"
    )
