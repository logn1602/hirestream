"""`hirestream` command line (SPEC §5.3). Commands stay thin; logic lives in the package."""

from __future__ import annotations

import os
import secrets
from collections.abc import Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, cast

import typer

from hirestream.generator import calibration, report
from hirestream.generator.ats_db import AtsDbError, describe, resolve_ats_dsn
from hirestream.generator.config import INCIDENT_NAMES, load_config, preset_names
from hirestream.generator.errors import OutputExistsError
from hirestream.generator.run import (
    BackfillResult,
    GeneratedRun,
    SeedChecks,
    held_back_until,
    hold_back_backfill,
    run_backfill,
    run_calibration,
)
from hirestream.generator.workforce import EventKind
from hirestream.generator.world import WorldBuildError

if TYPE_CHECKING:  # Spark modules are imported inside the commands that use them
    from hirestream.dq.runner import DqRun
    from hirestream.dq.spec import Layer
    from hirestream.pipeline import Step, StepResult
    from hirestream.transforms.common.lake import Lake, LakePaths
    from hirestream.transforms.common.lineage import RunContext
    from hirestream.transforms.common.manifest import Mode
    from hirestream.transforms.common.pii import PiiKey

DEFAULT_CONFIG = Path("config/generator/base.yaml")
DEFAULT_LAKE_ROOT = Path("data/lake")

app = typer.Typer(no_args_is_help=True, help="HireStream data platform.")
generate_app = typer.Typer(no_args_is_help=True, help="Simulate Halcyon's source systems.")
app.add_typer(generate_app, name="generate")
run_app = typer.Typer(no_args_is_help=True, help="Run pipeline jobs.")
app.add_typer(run_app, name="run")
ingest_app = typer.Typer(no_args_is_help=True, help="Land source data in bronze.")
app.add_typer(ingest_app, name="ingest")
dq_app = typer.Typer(no_args_is_help=True, help="Check data quality.")
app.add_typer(dq_app, name="dq")
metrics_app = typer.Typer(no_args_is_help=True, help="The warehouse's metrics (SPEC §13).")
app.add_typer(metrics_app, name="metrics")
dashboards_app = typer.Typer(no_args_is_help=True, help="The Metabase dashboards (SPEC §14).")
app.add_typer(dashboards_app, name="dashboards")
SILVER_SOURCES = ("scheduling", "jobboard", "ats", "hris")  # SPEC §9.2
HASHED_SOURCES = ("ats", "hris")  # silver hashes their emails: they need the PII salt
SILVER_MODES = ("incremental", "bulk")
DQ_LAYERS = ("silver", "gold", "warehouse")


@app.callback()
def main() -> None:
    """HireStream data platform."""


def resolve_lake_root(option: Path | None) -> Path:
    if option is not None:
        return option
    return Path(os.environ.get("HIRESTREAM_LAKE_ROOT", DEFAULT_LAKE_ROOT))


@generate_app.command("backfill")
def backfill(
    preset: Annotated[str, typer.Option(help="Preset from the config: tiny, dev, or full.")],
    seed: Annotated[int | None, typer.Option(min=0, help="Overrides meta.seed.")] = None,
    incident: Annotated[
        list[str] | None,
        typer.Option(help=f"Enable an incident (repeatable): {', '.join(INCIDENT_NAMES)}."),
    ] = None,
    config: Annotated[
        Path, typer.Option(exists=True, dir_okay=False, help="Generator config.")
    ] = DEFAULT_CONFIG,
    lake_root: Annotated[
        Path | None, typer.Option(help="Defaults to $HIRESTREAM_LAKE_ROOT, then ./data/lake.")
    ] = None,
    run_id: Annotated[str | None, typer.Option(help="Override the generated run id.")] = None,
    overwrite: Annotated[
        bool, typer.Option("--overwrite", help="Replace generated source data already in the lake.")
    ] = False,
    skip_ats_db: Annotated[
        bool, typer.Option("--skip-ats-db", help="Don't load the ATS into Postgres (ats-db).")
    ] = False,
    hold_back_days: Annotated[
        int,
        typer.Option(
            min=0,
            help="Land the window only up to this many days before its end, for "
            "`generate live-tail` to land the rest (ADR-0052).",
        ),
    ] = 0,
) -> None:
    """Generate the whole simulation window in one pass (or all but its last days)."""
    if preset not in (names := preset_names(config)):
        raise typer.BadParameter(f"choose from {names}", param_hint="--preset")
    incidents = incident or []
    if unknown := sorted(set(incidents) - set(INCIDENT_NAMES)):
        raise typer.BadParameter(
            f"unknown {unknown}; choose from {list(INCIDENT_NAMES)}", param_hint="--incident"
        )

    ats_dsn = None if skip_ats_db else resolve_ats_dsn()
    if not skip_ats_db and ats_dsn is None:
        raise typer.BadParameter(
            "no ats-db configured: set ATS_DB_* in .env (cp .env.example .env) and run `make up`,"
            " or pass --skip-ats-db",
            param_hint="--skip-ats-db",
        )
    resolved = load_config(config, preset)
    if hold_back_days:
        try:
            held_back_until(resolved, hold_back_days)
        except ValueError as exc:
            raise typer.BadParameter(str(exc), param_hint="--hold-back-days") from exc
    root = resolve_lake_root(lake_root)
    try:
        result: GeneratedRun
        if hold_back_days:
            result = hold_back_backfill(
                resolved, root, hold_back_days, seed=seed, incidents=incidents, run_id=run_id,
                overwrite=overwrite, ats_dsn=ats_dsn,
            )  # fmt: skip
        else:
            result = run_backfill(
                resolved, root, seed=seed, incidents=incidents, run_id=run_id,
                overwrite=overwrite, ats_dsn=ats_dsn,
            )  # fmt: skip
    except WorldBuildError as exc:
        raise typer.BadParameter(str(exc), param_hint="--config") from exc
    except OutputExistsError as exc:
        raise typer.BadParameter(str(exc), param_hint="--overwrite") from exc
    except AtsDbError as exc:
        raise typer.BadParameter(str(exc), param_hint="--skip-ats-db") from exc
    manifest, sim = result.manifest, result.simulation
    typer.echo(f"run_id={manifest.run_id} preset={manifest.preset} seed={manifest.seed}")
    typer.echo(f"world: {result.world_summary}")
    typer.echo(f"workforce: {_counts(sim.event_counts)}")
    r = sim.req_summary
    typer.echo(
        f"requisitions: {r['go_live']:,} open at go-live, {r['opened']:,} opened "
        f"({r['backfill']:,} backfill, {r['growth']:,} growth), {r['filled']:,} filled, "
        f"{r['cancelled']:,} cancelled, {r['expired']:,} expired, {r['open_at_end']:,} open at end"
    )
    j = sim.jobboard_summary
    bot_share = j["bot_events"] / j["events"] if j["events"] else 0.0
    typer.echo(
        f"jobboard: {j['events']:,} events ({bot_share:.1%} bots) in {j['sessions']:,} sessions; "
        f"{j['career_site'] + j['internal']:,} applications "
        f"({j['career_site']:,} career site, {j['internal']:,} internal)"
    )
    a = sim.ats_summary
    typer.echo(
        f"ats: {a['applications']:,} applications ({a['career_site']:,} career site, "
        f"{a['internal']:,} internal, {a['direct']:,} referral/sourced/agency); "
        f"{a['offers']:,} offers; {a['hires']:,} hires ({a['hires_internal']:,} internal); "
        f"{a['no_starts']:,} no-starts"
    )
    sc = sim.scheduling_summary
    typer.echo(
        f"scheduling: {int(sc['interviews']):,} interviews ({int(sc['panels']):,} panels), "
        f"{int(sc['completed']):,} completed, "
        f"{int(sc['cancelled']):,} cancelled, {int(sc['no_shows']):,} no-shows, "
        f"{int(sc['reschedules']):,} reschedules; {int(sc['feedback']):,} feedback "
        f"({sc['within_48h']:.0%} of completed within 48 h; HT1 ratio {sc['ht1_ratio']:.2f} "
        f"from {int(sc['overloaded_feedback']):,} overloaded); timezone bug: "
        f"{int(sc['naive_starts']):,} naive starts, {int(sc['unresolvable_timezone']):,} "
        "without a timezone"
    )
    c = sim.chaos_summary
    incident_note = (
        f"; incidents: {c['storm_duplicates']:,} storm duplicates, {c['renamed']:,} renamed, "
        f"{c['late_burst']:,} held back"
        if c["storm_duplicates"] or c["renamed"] or c["late_burst"]
        else ""
    )
    typer.echo(
        f"bronze: {len(sim.stream_files):,} stream files, {c['lines']:,} lines from "
        f"{c['events']:,} events ({c['duplicates']:,} duplicates, {c['malformed']:,} malformed, "
        f"{c['late']:,} over an hour late){incident_note}"
    )
    rows = sum(entry.records or 0 for entry in sim.files)
    if ats_dsn is None:
        typer.echo("ats-db: skipped (--skip-ats-db)")
    else:
        t = {name: entry.rows for name, entry in manifest.ats_tables.items()}
        typer.echo(
            f"ats-db: {len(t)} tables loaded into {describe(ats_dsn)} ({t['candidates']:,} "
            f"candidates, {t['requisitions']:,} requisitions, {t['applications']:,} applications, "
            f"{t['offers']:,} offers, {t['application_stage_changes']:,} stage changes)"
        )
    typer.echo(f"hris: {len(sim.files)} files, {rows:,} rows")
    if not isinstance(result, BackfillResult):
        typer.echo(
            f"held back: landed through {manifest.last_landed}; `hirestream generate live-tail` "
            f"lands the {hold_back_days} days to {manifest.window.sim_end}, then writes the "
            "ground truth and the report"
        )
        typer.echo(f"manifest={result.manifest_path}")
        return
    typer.echo(f"calibration: {calibration.summary(result.checks)}")
    typer.echo(f"manifest={result.manifest_path}")
    typer.echo(f"ground_truth={result.ground_truth_path}")
    typer.echo(f"report={result.report_path}")


@generate_app.command("live-tail")
def live_tail(
    days: Annotated[int | None, typer.Option(min=1, help="Simulated days to land.")] = None,
    through: Annotated[
        str | None,
        typer.Option(
            help="Land the days up to this one, YYYY-MM-DD, instead of a number of days; "
            "nothing if they have landed (ADR-0053)."
        ),
    ] = None,
    seconds_per_day: Annotated[
        float | None,
        typer.Option(
            min=0,
            help="Wall-clock seconds per simulated day. Default: the config's "
            "live_tail.sim_days_per_wall_minute (one a minute); 0 lands them back to back.",
        ),
    ] = None,
    trigger_dag: Annotated[
        str | None,
        typer.Option(
            help="Trigger a run of this Airflow DAG for each landed day, through Airflow's REST "
            "API (HIRESTREAM_AIRFLOW_URL, AIRFLOW_ADMIN_USER, AIRFLOW_ADMIN_PASSWORD; ADR-0053).",
        ),
    ] = None,
    config: Annotated[
        Path, typer.Option(exists=True, dir_okay=False, help="Generator config.")
    ] = DEFAULT_CONFIG,
    lake_root: Annotated[
        Path | None, typer.Option(help="Defaults to $HIRESTREAM_LAKE_ROOT, then ./data/lake.")
    ] = None,
) -> None:
    """Land the next days of the lake's run as they happen: a backfill made with
    --hold-back-days, continued (ADR-0052). Streams into bronze, the HRIS snapshot, the ATS's
    changes into the ats-db, a day at a time; the ground truth once the window is complete. With
    --trigger-dag, each landed day triggers that DAG's run for it, and the window's last day one
    for each later day its late lines arrive on (ADR-0053)."""
    from hirestream import airflow_api
    from hirestream.generator.errors import LiveTailError
    from hirestream.generator.live_tail import LandedDay, exit_on_sigterm, run_live_tail, the_run

    if (days is None) == (through is None):
        raise typer.BadParameter("give --days or --through, one of them", param_hint="--days")
    try:
        target = None if through is None else date.fromisoformat(through)
    except ValueError as exc:
        bad = f"not a YYYY-MM-DD date: {through!r}"
        raise typer.BadParameter(bad, param_hint="--through") from exc
    root = resolve_lake_root(lake_root)
    try:
        run = the_run(root)[1]
        resolved = load_config(config, run.preset)
    except LiveTailError as exc:
        raise typer.BadParameter(str(exc), param_hint="--lake-root") from exc
    pace = (
        60.0 / resolved.live_tail.sim_days_per_wall_minute
        if seconds_per_day is None
        else seconds_per_day
    )
    airflow = None
    if trigger_dag is not None:
        try:  # before anything lands: a paused DAG or a wrong password stops the tail here
            airflow = airflow_api.Airflow(airflow_api.Settings.from_env())
            airflow.check_runnable(trigger_dag)
            airflow_api.run_id(run.window.sim_end, run.run_id)
        except airflow_api.AirflowError as exc:
            typer.echo(f"live tail: {exc}", err=True)
            raise typer.Exit(1) from exc

    def landed(day: LandedDay) -> None:
        hris = "no hris file" if day.hris_rows is None else f"hris {day.hris_rows:,} rows"
        typer.echo(
            f"landed {day.day}: {day.stream_lines:,} stream lines in {day.stream_files:,} "
            f"files, {hris}, ats {day.ats_rows:,} rows ({day.seconds:.1f} s)"
        )
        if airflow is None or trigger_dag is None:
            return
        note = f"Triggered by the live tail of generator run {run.run_id}, landing {day.day}"
        for each in day.arrival_days:
            done = airflow.trigger(trigger_dag, each, airflow_api.run_id(each, run.run_id), note)
            how = "triggered" if done.created else "already triggered"
            typer.echo(f"{how} {trigger_dag} for {each}: {done.run_id}")

    try:
        with exit_on_sigterm():
            result = run_live_tail(
                resolved, root, days, through=target, ats_dsn=resolve_ats_dsn(),
                seconds_per_day=pace, on_landed=landed,
            )  # fmt: skip
    except (LiveTailError, AtsDbError, airflow_api.AirflowError) as exc:
        typer.echo(f"live tail: {exc}", err=True)
        raise typer.Exit(1) from exc
    if not result.landed:
        typer.echo(
            f"run_id={result.run_id}: landed through {result.landed_through} already, so "
            "nothing to land"
        )
        return
    typer.echo(
        f"run_id={result.run_id}: replayed in {result.replay_s:.1f} s, landed "
        f"{len(result.landed)} days through {result.landed_through}"
    )
    if result.complete:
        typer.echo(f"complete: ground_truth={result.ground_truth_path}")


SWEEP_SEEDS = 5  # ADR-0016: meta.seed and the next four, unless --seed is given


@generate_app.command("calibrate")
def calibrate(
    preset: Annotated[str, typer.Option(help="Preset from the config: tiny, dev, or full.")],
    seed: Annotated[
        list[int] | None,
        typer.Option(
            min=0,
            help=f"Seed to run (repeatable). Default: meta.seed and the next {SWEEP_SEEDS - 1}.",
        ),
    ] = None,
    config: Annotated[
        Path, typer.Option(exists=True, dir_okay=False, help="Generator config.")
    ] = DEFAULT_CONFIG,
) -> None:
    """Check calibration over several seeds. Each backfill goes to a throwaway lake, so this
    never touches data/lake or the ATS database."""
    if preset not in (names := preset_names(config)):
        raise typer.BadParameter(f"choose from {names}", param_hint="--preset")
    resolved = load_config(config, preset)
    seeds = (
        list(dict.fromkeys(seed)) if seed else [resolved.meta.seed + i for i in range(SWEEP_SEEDS)]
    )

    def progress(result: SeedChecks) -> None:
        line = calibration.summary(result.checks)
        typer.echo(f"seed {result.seed}: {line} ({result.runtime_s:,.0f} s)")

    try:
        results = run_calibration(resolved, seeds, on_seed=progress)
    except WorldBuildError as exc:
        raise typer.BadParameter(str(exc), param_hint="--config") from exc
    typer.echo("")
    typer.echo(report.render_sweep(preset, results))


def _counts(counts: Mapping[EventKind, int]) -> str:
    """{"leave_start": 2, "promotion": 1} -> "2 leave starts, 1 promotion"."""
    parts = [f"{n} {kind.replace('_', ' ')}{'' if n == 1 else 's'}" for kind, n in counts.items()]
    return ", ".join(parts) or "no changes"


@ingest_app.command("ats")
def ingest_ats(
    full: Annotated[
        bool,
        typer.Option("--full", help="Ignore the watermarks and pull everything: a new baseline."),
    ] = False,
    run_id: Annotated[
        str | None, typer.Option(help="Default: <UTC time>-ingest-ats-<4 hex>.")
    ] = None,
) -> None:
    """Extract the ATS database into bronze by watermark (SPEC §8). Needs the ats-db (`make up`)."""
    dsn = resolve_ats_dsn()
    if dsn is None:
        raise typer.BadParameter(
            "no ats-db configured: set ATS_DB_* in .env (cp .env.example .env) and run `make up`",
            param_hint="HIRESTREAM_ATS_DSN",
        )
    # Spark is imported here, not at the top, so `generate` never pays for it.
    from hirestream.config import PipelineConfigError, load_pipeline_config
    from hirestream.ingest.ats_extract import AtsExtractError, extract
    from hirestream.transforms.common.ats import OVERLAP_HOURS
    from hirestream.transforms.common.lake import Lake
    from hirestream.transforms.common.session import build_spark_session

    try:
        config = load_pipeline_config()
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    started = datetime.now(UTC)
    rid = run_id or f"{started:%Y%m%dT%H%M%SZ}-ingest-ats-{secrets.token_hex(2)}"
    spark = build_spark_session(config.spark_settings(app_name="ingest-ats"))
    try:
        result = extract(
            Lake(spark, config.lake_paths()), dsn, rid, mode="full" if full else "incremental"
        )
    except (AtsDbError, AtsExtractError, ValueError) as exc:
        typer.echo(f"ingest ats: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    record = result.record
    typer.echo(
        f"run_id={record.run_id} mode={record.mode} extract_ts={_iso(record.extract_ts)} "
        f"from {describe(dsn)}"
    )
    for name, entry in record.tables.items():
        if entry.watermark_from is None:
            since = "everything"
        elif isinstance(entry.watermark_from, datetime):
            since = f"updated after {_wm(entry.watermark_from)} - {OVERLAP_HOURS} h overlap"
        else:
            since = f"change_id after {entry.watermark_from}"
        rows = f"{entry.rows:,} row{'' if entry.rows == 1 else 's'}"
        typer.echo(f"{name}: {rows} ({since}); watermark {_wm(entry.watermark)}")
    typer.echo(f"record={result.key}")


def _wm(value: object) -> str:
    return _iso(value) if isinstance(value, datetime) else str(value)


@ingest_app.command("hris")
def ingest_hris(
    day: Annotated[str, typer.Option("--date", help="The snapshot date to land, YYYY-MM-DD.")],
) -> None:
    """Check that the day's HRIS export can be read before silver does (SPEC §8, ADR-0047).
    Exits 1 when it can't; a day with no file passes, and S-HR-01 warns at the silver gate."""
    from hirestream.config import PipelineConfigError, load_pipeline_config
    from hirestream.ingest.hris_land import HrisLandingError, check

    try:
        when = date.fromisoformat(day)
    except ValueError as exc:
        raise typer.BadParameter(f"not a YYYY-MM-DD date: {day!r}", param_hint="--date") from exc
    try:
        paths = load_pipeline_config().lake_paths()
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    try:
        landing = check(paths, when)
    except HrisLandingError as exc:
        typer.echo(f"ingest hris: {exc} (RUNBOOK: HRIS landing)", err=True)
        raise typer.Exit(code=1) from exc
    if landing.file is None:
        typer.echo(
            f"ingest hris: nothing filed under {landing.folder}/ for {when}; silver has no "
            "snapshot for the day, and S-HR-01 warns at the silver gate"
        )
        return
    landed = landing.file
    lines = f"{landed.lines:,} row{'' if landed.lines == 1 else 's'}"
    typer.echo(f"ingest hris: {landed.key}: {lines}, readable")
    if landed.renamed:
        names = ", ".join(f"{a} -> {b}" for a, b in sorted(landed.renamed.items()))
        typer.echo(f"header renames {names} (the alias map)")
    for key in landing.superseded:
        typer.echo(f"supersedes {key}")


@run_app.command("silver")
def run_silver(
    source: Annotated[str, typer.Option(help="scheduling, jobboard, ats or hris.")],
    mode: Annotated[
        str,
        typer.Option(help="incremental: what is new since the last run; bulk: rebuild all."),
    ] = "incremental",
    as_of: Annotated[
        str | None,
        typer.Option(help="The UTC time the run is for, ISO-8601. Default: now, to the hour."),
    ] = None,
    run_id: Annotated[
        str | None, typer.Option(help="Default: <UTC time>-silver-<source>-<4 hex>.")
    ] = None,
) -> None:
    """Build a silver table from bronze (SPEC §9). Settings come from config/pipeline/."""
    if source not in SILVER_SOURCES:
        raise typer.BadParameter(f"choose from {', '.join(SILVER_SOURCES)}", param_hint="--source")
    if mode not in SILVER_MODES:
        raise typer.BadParameter(f"choose from {', '.join(SILVER_MODES)}", param_hint="--mode")
    moment = _as_of(as_of)
    # Spark is imported here, not at the top, so `generate` never pays for it.
    from hirestream.config import PipelineConfigError, load_pii_key, load_pipeline_config
    from hirestream.transforms import silver_jobboard, silver_scheduling
    from hirestream.transforms.common import stream_silver
    from hirestream.transforms.common.lake import Lake
    from hirestream.transforms.common.lineage import RunContext
    from hirestream.transforms.common.manifest import BronzeChangedError
    from hirestream.transforms.common.session import build_spark_session
    from hirestream.transforms.common.versions import VersionConflictError

    try:
        config = load_pipeline_config()
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    try:
        key = load_pii_key() if source in HASHED_SOURCES else None  # before Spark: fail fast
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="the environment") from exc
    started = datetime.now(UTC)
    context = RunContext(
        run_id or f"{started:%Y%m%dT%H%M%SZ}-silver-{source}-{secrets.token_hex(2)}", started
    )
    spark = build_spark_session(config.spark_settings(app_name=f"silver-{source}"))
    lake = Lake(spark, config.lake_paths())
    if key is not None:
        hashed = _run_silver_ats if source == "ats" else _run_silver_hris
        hashed(lake, key, context, cast("Mode", mode), moment)
        return
    sources = {
        "scheduling": silver_scheduling.stream_source,
        "jobboard": silver_jobboard.stream_source,
    }
    try:
        result = stream_silver.run(
            lake,
            sources[source](spark),
            context,
            mode=cast("Mode", mode),  # checked against SILVER_MODES above
            as_of=moment,
            window=config.listing_window_hours,
        )
    except (BronzeChangedError, VersionConflictError, ValueError) as exc:
        typer.echo(f"run silver --source {source}: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    record = result.record
    note = " (already finished: nothing to do)" if result.skipped else ""
    head = f"run_id={record.run_id} source={source} mode={record.mode}"
    typer.echo(f"{head} as_of={_iso(record.as_of)}{note}")
    typer.echo(_counts_line(record.counts))
    if result.partitions is not None:
        bronze = sum(f.size for f in record.objects) / 2**20
        typer.echo(f"dedup: {result.partitions:,} partitions for {bronze:,.1f} MiB of bronze")
    touched = record.touched
    span = f" ({touched[0]} .. {touched[-1]})" if touched else ""
    typer.echo(
        f"touched: {len(touched)} event_date partition{'' if len(touched) == 1 else 's'}{span}"
    )
    _version_line(result.version, result.published)


@run_app.command("gold")
def run_gold(
    tables: Annotated[
        str | None, typer.Option(help="Comma-separated gold tables, e.g. dim_date. Default: all.")
    ] = None,
    mode: Annotated[
        str,
        typer.Option(
            help="incremental or full. Incremental reprocesses what silver touched since each "
            "table's last build: dim_employee from the earliest snapshot date HRIS rebuilt, the "
            "touched applications, the touched job board dates; the rest rebuild in full."
        ),
    ] = "incremental",
    reprocess_days: Annotated[
        int | None,
        typer.Option(
            min=0,
            help="Trailing days an incremental run always reprocesses (SPEC §10.5): "
            "dim_employee's snapshots, the pipeline's applications, the job board's dates. "
            "Default: config/pipeline/.",
        ),
    ] = None,
    as_of: Annotated[
        str | None,
        typer.Option(help="The UTC time the run is for, ISO-8601. Default: now, to the hour."),
    ] = None,
    run_id: Annotated[str | None, typer.Option(help="Default: <UTC time>-gold-<4 hex>.")] = None,
) -> None:
    """Build gold tables from silver (SPEC §10, ADR-0025 to ADR-0029, ADR-0038). Settings come
    from config/pipeline/."""
    moment = _as_of(as_of)
    # Spark is imported here, not at the top, so `generate` never pays for it.
    from hirestream.config import PipelineConfigError, load_pipeline_config
    from hirestream.transforms import gold
    from hirestream.transforms.common.lake import Lake
    from hirestream.transforms.common.lineage import RunContext
    from hirestream.transforms.common.session import build_spark_session
    from hirestream.transforms.common.versions import VersionConflictError

    if mode not in gold.MODES:
        raise typer.BadParameter(f"choose from {', '.join(gold.MODES)}", param_hint="--mode")
    names = None if tables is None else [t.strip() for t in tables.split(",") if t.strip()]
    if names is not None and (unknown := [n for n in names if n not in gold.TABLES]):
        raise typer.BadParameter(
            f"no such gold table: {', '.join(unknown)}; choose from {', '.join(gold.TABLES)}",
            param_hint="--tables",
        )
    try:
        config = load_pipeline_config()
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    days = config.reprocess_days if reprocess_days is None else reprocess_days
    started = datetime.now(UTC)
    context = RunContext(run_id or f"{started:%Y%m%dT%H%M%SZ}-gold-{secrets.token_hex(2)}", started)
    spark = build_spark_session(config.spark_settings(app_name="gold"))
    lake = Lake(spark, config.lake_paths())
    errors = (gold.GoldInputError, gold.GoldKeyError, gold.GoldCheckError, VersionConflictError)
    try:
        result = gold.run(
            lake,
            context,
            tables=names,
            mode=cast("gold.GoldMode", mode),
            as_of=moment,
            reprocess_days=days,
            interviewer_soft_cap=config.interviewer_weekly_soft_cap,
        )
    except (*errors, ValueError) as exc:
        typer.echo(f"run gold: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    record = result.record
    note = " (already finished: nothing to do)" if result.skipped else ""
    typer.echo(f"run_id={result.run_id} mode={record['mode']} as_of={record['as_of']}{note}")
    for name, built in result.tables.items():
        published = " (published)" if built.published else ""
        rows = f"{built.rows:,} row{'' if built.rows == 1 else 's'}"
        typer.echo(f"{name}: {rows} · version {built.version}{published}")
    window, ats = record["inputs"]["window"], record["inputs"]["ats"]
    if window is not None:
        typer.echo(f"window: {window['sim_start']} .. {window['sim_end']}")
    if ats is not None:
        typer.echo(
            f"ats silver: version {ats['version']}, extract {ats['extract']}, "
            f"data as of {ats['data_as_of']}"
        )
    hris = record["inputs"].get("hris")
    if hris is not None:
        runs = len(hris["runs"])
        typer.echo(f"hris silver: version {hris['version']}, {runs} run{'' if runs == 1 else 's'}")
    employees = record["tables"].get("dim_employee", {})
    if "since" in employees:
        start = "a full build" if employees["since"] is None else f"from {employees['since']}"
        clamped = employees["clamped_effective_dates"]
        dates = f"{clamped} clamped effective date{'' if clamped == 1 else 's'}"
        typer.echo(f"employee versions: {start}; {dates}")
    movements = record["tables"].get("fct_employee_movement", {}).get("movement_types")
    if movements is not None:
        counts = ", ".join(f"{kind} {n:,}" for kind, n in movements.items())
        typer.echo(f"movements: {counts or 'none'}")
    scheduling = record["inputs"].get("scheduling")
    if scheduling is not None:
        typer.echo(f"scheduling silver: version {scheduling['version']}")
    pipeline = record["tables"].get("fct_application_pipeline", {})
    if "recomputed" in pipeline:
        how = "every application" if pipeline["full"] else "the touched ones"
        typer.echo(
            f"applications: {pipeline['recomputed']:,} recomputed ({how}), "
            f"{pipeline['updated']:,} updated"
        )
        outcomes = ", ".join(f"{kind} {n:,}" for kind, n in pipeline["outcomes"].items())
        typer.echo(f"outcomes: {outcomes or 'none'}")
    interviews = record["tables"].get("fct_interview", {})
    if "interviews" in interviews:
        typer.echo(
            f"interviews: {interviews['interviews']:,}, "
            f"{interviews['unresolved_interviewers']:,} unresolved interviewer keys"
        )
        statuses = ", ".join(f"{s} {n:,}" for s, n in interviews["final_status"].items())
        typer.echo(f"final status: {statuses or 'none'}")
        medians = interviews["median_latency_hours"]
        if medians["normal"] is not None and medians["overloaded"] is not None:
            normal, overloaded = medians["normal"], medians["overloaded"]
            typer.echo(
                f"feedback latency p50: {normal:.2f} h, overloaded {overloaded:.2f} h "
                f"(ratio {overloaded / normal:.2f})"
            )
    jobboard = record["tables"].get("fct_jobboard_event", {})
    if "suspected_bot_events" in jobboard:
        rewritten = jobboard["dates_rewritten"]
        how = "every date, a new version" if jobboard["full"] else f"{rewritten:,} dates rewritten"
        typer.echo(f"job board: {how}; {jobboard['suspected_bot_events']:,} suspected bot events")
        rules = ", ".join(f"{rule} {n:,}" for rule, n in jobboard["bot_rules"].items())
        requisitions, employees = (
            jobboard["unresolved_requisitions"],
            jobboard["unresolved_employees"],
        )
        typer.echo(
            f"bot rules: {rules or 'none'}; unresolved requisition keys {requisitions:,}, "
            f"employee keys {employees:,}"
        )


@run_app.command("pipeline")
def run_pipeline(
    day: Annotated[
        str | None,
        typer.Option(
            "--date",
            help="The day to run for, YYYY-MM-DD: the gates' logical date. Default: the last "
            "day of the lake's generator run.",
        ),
    ] = None,
    mode: Annotated[
        str,
        typer.Option(
            help="incremental: what is new since the last run; bulk: rebuild everything, for a "
            "freshly backfilled lake's first run."
        ),
    ] = "incremental",
    run_id: Annotated[
        str | None, typer.Option(help="Every step's run id. Default: <UTC time>-pipeline-<4 hex>.")
    ] = None,
    step: Annotated[
        str | None,
        typer.Option(
            help="Run only this step of the chain, as an Airflow task does (ADR-0046). Needs "
            "--run-id: the gates judge the silver runs that share it."
        ),
    ] = None,
) -> None:
    """Run the daily chain (SPEC §5.3, §15; ADR-0037), each step in a process of its own: the
    ATS extract, the HRIS landing check, silver for every source, the silver gate, gold, the gold
    gate, the load, the warehouse gate and the metrics views. Stops at the first step that fails,
    so a blocking DQ failure stops what comes after its gate, then publishes the run's summary
    (`run summary`, ADR-0048) whatever happened. Refuses, before anything is written, a rerun of
    a run that is no longer the latest and a new run for a day before the latest (ADR-0054).
    Needs the stack's databases and the PII salt (`uv run --env-file .env`)."""
    from hirestream import chain_runs, pipeline
    from hirestream.config import PipelineConfigError, load_pipeline_config

    if mode not in pipeline.MODES:
        raise typer.BadParameter(f"choose from {', '.join(pipeline.MODES)}", param_hint="--mode")
    if step is not None and run_id is None:
        raise typer.BadParameter(
            "a single step needs the run's id: the gates judge the silver runs that share it",
            param_hint="--run-id",
        )
    if day is not None:
        try:
            when = date.fromisoformat(day)
        except ValueError as exc:
            raise typer.BadParameter(
                f"not a YYYY-MM-DD date: {day!r}", param_hint="--date"
            ) from exc
    try:
        root = load_pipeline_config().lake_paths().root
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    if day is None:
        if not root.startswith("file:"):
            raise typer.BadParameter(
                f"the lake {root} isn't local: pass a date", param_hint="--date"
            )
        try:
            when = pipeline.window_end(Path(root.removeprefix("file:")))
        except pipeline.PipelineError as exc:
            raise typer.BadParameter(str(exc), param_hint="--date") from exc
    started = datetime.now(UTC)
    rid = run_id or f"{started:%Y%m%dT%H%M%SZ}-pipeline-{secrets.token_hex(2)}"
    chain = pipeline.steps(when, cast("pipeline.Mode", mode), rid)
    if step is not None:
        try:
            chain = [pipeline.select(chain, step)]
        except pipeline.PipelineError as exc:
            raise typer.BadParameter(str(exc), param_hint="--step") from exc
    only = f" step={step}" if step is not None else ""
    typer.echo(f"run_id={rid} date={when} as_of={_iso(pipeline.as_of(when))} mode={mode}{only}")
    try:
        admitted = chain_runs.admit(root, rid, when, mode)
    except chain_runs.RegisterError as exc:
        typer.echo(f"run pipeline: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    except chain_runs.RefusedError as exc:
        typer.echo(
            f"run pipeline: refused: {exc}. Nothing was written. The next run reads what has "
            "changed; to publish sooner, run the latest day again under a new run id "
            f"({chain_runs.RUNBOOK})",
            err=True,
        )
        raise typer.Exit(code=1) from exc
    typer.echo(admitted.line())
    results = pipeline.run(
        chain, os.environ, execute=_execute, on_start=_step_started, on_end=_step_ended
    )
    closing: list[StepResult] = []
    if step is None:  # a whole run publishes its summary, failed or not (ADR-0048)
        states = pipeline.states(chain, results)
        last = pipeline.summary(when, cast("pipeline.Mode", mode), rid, states, started)
        closing = pipeline.run(
            [last], os.environ, execute=_execute, on_start=_step_started, on_end=_step_ended
        )
    typer.echo("")
    for line in pipeline.table([*results, *closing]):
        typer.echo(line)
    if failed := [r for r in results if not r.ok]:
        skipped = [s.name for s in chain[len(results) :]]
        after = f"; not run: {', '.join(skipped)}" if skipped else ""
        typer.echo(f"run pipeline: {failed[0].step.name} failed{after}", err=True)
        raise typer.Exit(code=1)
    if not all(r.ok for r in closing):
        typer.echo("run pipeline: the run's summary wasn't published", err=True)
        raise typer.Exit(code=1)


@run_app.command("summary")
def run_summary(
    day: Annotated[str, typer.Option("--date", help="The run's day, YYYY-MM-DD.")],
    run_id: Annotated[str, typer.Option(help="The run's id, every step's.")],
    states: Annotated[
        str,
        typer.Option(
            help='Each step\'s state, as JSON: {"ingest-ats": "success", ...}. A step left out '
            "has none (not_run)."
        ),
    ],
    mode: Annotated[str, typer.Option(help="The run's mode: incremental or bulk.")] = "incremental",
    started_at: Annotated[
        str | None, typer.Option(help="When the run started, ISO-8601 (default: unknown).")
    ] = None,
) -> None:
    """Publish a run's summary into the warehouse's ops tables (SPEC §15, ADR-0048): each step's
    state, what its silver runs read and quarantined by reason, and its gates' latest results,
    after copying the DQ attempts the warehouse lacks. Alerts once when the run failed. Exits 0
    once published, whatever the run's status. A run the chain refuses (ADR-0054) publishes
    nothing, so the warehouse keeps the summary of what the run did write: it alerts once and
    exits 0. Needs the warehouse (`uv run --env-file .env`)."""
    import json

    import psycopg

    from hirestream import alerts, chain_runs, pipeline
    from hirestream.config import PipelineConfigError, load_pipeline_config
    from hirestream.warehouse import connect, gold_files, load
    from hirestream.warehouse import run_summary as summaries

    if mode not in pipeline.MODES:
        raise typer.BadParameter(f"choose from {', '.join(pipeline.MODES)}", param_hint="--mode")
    try:
        when = date.fromisoformat(day)
    except ValueError as exc:
        raise typer.BadParameter(f"not a YYYY-MM-DD date: {day!r}", param_hint="--date") from exc
    started = None if started_at is None else _as_of(started_at)
    try:
        given = json.loads(states)
    except json.JSONDecodeError as exc:
        raise typer.BadParameter(f"not JSON: {exc}", param_hint="--states") from exc
    if not isinstance(given, dict) or not all(isinstance(v, str | None) for v in given.values()):
        raise typer.BadParameter("want an object of step names to states", param_hint="--states")
    chain = [s.name for s in pipeline.steps(when, cast("pipeline.Mode", mode), run_id)]
    try:
        steps = summaries.steps_of(chain, given)
        lake = gold_files.LocalLake.at(load_pipeline_config().lake_paths())
    except summaries.SummaryError as exc:
        raise typer.BadParameter(str(exc), param_hint="--states") from exc
    except (PipelineConfigError, gold_files.GoldFilesError) as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    dsn = connect.resolve_dsn()
    if dsn is None:
        typer.echo(
            "run summary: no warehouse configured: set HIRESTREAM_WAREHOUSE_DSN, or the "
            "WAREHOUSE_DB_* keys in .env and run with `uv run --env-file .env`",
            err=True,
        )
        raise typer.Exit(code=1)
    try:
        chain_runs.verify(lake.paths.root, run_id, when)
    except chain_runs.RegisterError as exc:
        typer.echo(f"run summary: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    except chain_runs.RefusedError as exc:
        typer.echo(f"run summary: refused: {exc}; nothing published", err=True)
        to, problems = alerts.sinks(lambda line: typer.echo(line, err=True))
        refused = chain_runs.RefusedAlert(run_id, when, mode, str(exc))
        for line in [*problems, *alerts.send([refused], to)]:
            typer.echo(line, err=True)
        return
    silver, quarantine = summaries.silver_counts(lake, run_id)
    summary = summaries.Summary(
        run_id, when, mode, steps, started, datetime.now(UTC), silver, quarantine
    )
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET TIME ZONE 'UTC'")
            load.apply_ddl(conn)
            attempts = load.load_dq_results(conn, lake)
            published = summaries.publish(conn, summary)
    except (load.LoadError, psycopg.Error) as exc:
        typer.echo(f"run summary: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    stopped = f" failed_step={summary.failed_step}" if summary.failed_step else ""
    typer.echo(
        f"run_id={run_id} date={when} mode={mode} status={summary.status}{stopped} "
        f"warehouse={connect.describe(dsn)}"
    )
    typer.echo(f"steps: {summary.succeeded} of {len(steps)} succeeded")
    if summary.not_run:
        typer.echo(f"not run: {', '.join(summary.not_run)}")
    for c in silver:
        reasons = ", ".join(
            f"{q.reason} {q.lines:,}"
            for q in quarantine
            if (q.source, q.table) == (c.source, c.table)
        )
        typer.echo(
            f"silver {c.table}: {c.lines:,} lines, {c.written:,} written, {c.duplicates:,} "
            f"duplicates, {c.quarantined:,} quarantined{f' ({reasons})' if reasons else ''}"
        )
    w, f = published.dq_warnings, published.dq_failures
    typer.echo(
        f"dq: {w} warning{'' if w == 1 else 's'}, {f} failure{'' if f == 1 else 's'} (the latest "
        f"attempt per gate); {attempts} attempt{'' if attempts == 1 else 's'} copied"
    )
    typer.echo("published: ops.pipeline_runs")
    if summary.status != summaries.SUCCESS:
        to, problems = alerts.sinks(lambda line: typer.echo(line, err=True))
        for line in [*problems, *alerts.send([summaries.RunAlert(published)], to)]:
            typer.echo(line, err=True)


@run_app.command("smoke")
def run_smoke(
    preset: Annotated[str, typer.Option(help="Preset from the config: tiny, dev, or full.")],
    seed: Annotated[int | None, typer.Option(min=0, help="Overrides meta.seed.")] = None,
    work_dir: Annotated[
        Path, typer.Option(help="Each smoke run's folder goes here: its lake, GC logs, report.")
    ] = Path("data/smoke"),
    keep_lake: Annotated[
        bool, typer.Option("--keep-lake", help="Keep the lake afterwards (full: several GB).")
    ] = False,
    config: Annotated[
        Path, typer.Option(exists=True, dir_okay=False, help="Generator config.")
    ] = DEFAULT_CONFIG,
) -> None:
    """Run the whole pipeline on a preset in a lake and databases of its own, every Spark job on
    the default 1 GB heap, and report each step's time, peak RSS and heap (ADR-0037). Creates
    two throwaway databases, on the ATS's server and the warehouse's (`uv run --env-file .env`),
    and drops them afterwards; the stack's own databases aren't touched."""
    from hirestream import pipeline, smoke
    from hirestream.config import PipelineConfigError, load_pipeline_config
    from hirestream.transforms import gold
    from hirestream.warehouse import connect

    if preset not in (names := preset_names(config)):
        raise typer.BadParameter(f"choose from {names}", param_hint="--preset")
    try:
        memory = load_pipeline_config().spark.driver_memory
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    if memory is not None:
        raise typer.BadParameter(
            f"the smoke measures Spark's default 1 GB heap, but config/pipeline sets "
            f"spark.driver_memory: {memory}; unset it",
            param_hint="config/pipeline",
        )
    ats_server, warehouse_server = resolve_ats_dsn(), connect.resolve_dsn()
    if ats_server is None or warehouse_server is None:
        typer.echo(
            "run smoke: needs the ATS and warehouse servers: set the ATS_DB_* and WAREHOUSE_DB_* "
            "keys in .env and run with `uv run --env-file .env`",
            err=True,
        )
        raise typer.Exit(code=1)
    day = load_config(config, preset).window.sim_end
    typer.echo(f"smoke: preset={preset} date={day}, gold split by table, measured")
    done = smoke.run_smoke(
        preset,
        day,
        list(gold.TABLES),
        config=config,
        seed=seed,
        work_dir=work_dir,
        keep=keep_lake,
        ats_server=ats_server,
        warehouse_server=warehouse_server,
        environ=os.environ,
        on_start=_step_started,
        on_end=_step_ended,
        execute=_execute,
    )
    typer.echo("")
    for line in pipeline.table(done.results, measured=True):
        typer.echo(line)
    typer.echo(f"report={done.folder / 'report.md'}")
    if done.lake is not None:
        typer.echo(f"lake={done.lake}")
    if not done.ok:
        typer.echo(f"run smoke: {done.results[-1].step.name} failed", err=True)
        raise typer.Exit(code=1)


def _execute(step: Step, env: Mapping[str, str]) -> tuple[int, float | None]:
    """The pipeline's step runner, looked up when called, so tests can replace it."""
    from hirestream import pipeline

    return pipeline.execute(step, env)


def _step_started(step: Step) -> None:
    typer.echo(f"== {step.name}: {step.shown()}")


def _step_ended(result: StepResult) -> None:
    outcome = "ok" if result.ok else f"failed (exit {result.exit_code})"
    typer.echo(f"== {result.step.name}: {outcome} in {result.seconds:.1f} s")


@app.command("load")
def load_warehouse(
    target: Annotated[
        str, typer.Option(help="postgres, the local warehouse; Redshift comes with Phase 4.")
    ] = "postgres",
    tables: Annotated[
        str | None, typer.Option(help="Comma-separated gold tables, e.g. dim_date. Default: all.")
    ] = None,
    run_id: Annotated[str | None, typer.Option(help="Default: <UTC time>-load-<4 hex>.")] = None,
    full: Annotated[
        bool,
        typer.Option(
            "--full", help="Replace every table from its Parquet, whatever the warehouse holds."
        ),
    ] = False,
) -> None:
    """Load gold into the warehouse (SPEC §11, ADR-0032). Each table's live version, in its own
    transaction: only what changed since the last load, then verified against its Parquet. The
    warehouse comes from HIRESTREAM_WAREHOUSE_DSN or the WAREHOUSE_DB_* keys (`uv run --env-file
    .env`)."""
    if target != "postgres":
        raise typer.BadParameter(
            "choose postgres; Redshift comes with Phase 4", param_hint="--target"
        )
    # Spark's types come with the gold schemas, but no session starts.
    from hirestream.config import PipelineConfigError, load_pipeline_config
    from hirestream.transforms import gold
    from hirestream.warehouse import connect, gold_files, load

    names = list(gold.TABLES)
    if tables is not None:
        names = [t.strip() for t in tables.split(",") if t.strip()]
        if unknown := [n for n in names if n not in gold.TABLES]:
            raise typer.BadParameter(
                f"no such gold table: {', '.join(unknown)}; choose from {', '.join(gold.TABLES)}",
                param_hint="--tables",
            )
        names = [n for n in gold.TABLES if n in names]  # gold's order, each once
    try:
        lake = gold_files.LocalLake.at(load_pipeline_config().lake_paths())
    except (PipelineConfigError, gold_files.GoldFilesError) as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    dsn = connect.resolve_dsn()
    if dsn is None:
        typer.echo(
            "load: no warehouse configured: set HIRESTREAM_WAREHOUSE_DSN, or the WAREHOUSE_DB_* "
            "keys in .env and run with `uv run --env-file .env`",
            err=True,
        )
        raise typer.Exit(code=1)
    started = datetime.now(UTC)
    rid = run_id or f"{started:%Y%m%dT%H%M%SZ}-load-{secrets.token_hex(2)}"
    import psycopg

    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET TIME ZONE 'UTC'")
            result = load.load(conn, lake, names, rid, full=full)
    except (load.LoadError, psycopg.Error) as exc:
        typer.echo(f"load: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(f"run_id={rid} target=postgres warehouse={connect.describe(dsn)}")
    for t in result.tables:
        rows = f"{t.rows:,} row{'' if t.rows == 1 else 's'}"
        if t.status == "unchanged":
            typer.echo(f"{t.table}: unchanged, {rows} (version {t.version})")
            continue
        if t.strategy == "partitions":
            loaded, dropped = t.partitions_loaded, t.partitions_dropped
            how = f"{loaded:,} date{'' if loaded == 1 else 's'} loaded, {dropped:,} dropped"
        else:
            how = "merged" if t.strategy == "merge" else "replaced"
        typer.echo(f"{t.table}: {how}, {rows} (version {t.version}) · verified")
    attempts = result.dq_attempts
    typer.echo(f"dq results: {attempts:,} attempt{'' if attempts == 1 else 's'} loaded")


@metrics_app.command("refresh")
def metrics_refresh() -> None:
    """Create or replace the metrics views from sql/metrics/ (docs/METRICS.md), in one
    transaction. The warehouse comes from HIRESTREAM_WAREHOUSE_DSN or the WAREHOUSE_DB_* keys
    (`uv run --env-file .env`)."""
    import psycopg

    from hirestream.warehouse import connect, load, metrics

    dsn = connect.resolve_dsn()
    if dsn is None:
        typer.echo(
            "metrics refresh: no warehouse configured: set HIRESTREAM_WAREHOUSE_DSN, or the "
            "WAREHOUSE_DB_* keys in .env and run with `uv run --env-file .env`",
            err=True,
        )
        raise typer.Exit(code=1)
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            views = metrics.refresh(conn)
    except (load.LoadError, psycopg.Error) as exc:
        typer.echo(f"metrics refresh: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(f"warehouse={connect.describe(dsn)} views: {len(views)}")
    for name in views:
        typer.echo(name)


@metrics_app.command("check-ground-truth")
def metrics_check_ground_truth(
    run_id: Annotated[
        str | None,
        typer.Option(help="The generator run whose truth to check. Default: the lake's only run."),
    ] = None,
    config: Annotated[
        Path, typer.Option(help="The generator config holding the hidden-truth bands.")
    ] = DEFAULT_CONFIG,
) -> None:
    """Check the warehouse against the generator's ground truth (SPEC §13.2, ADR-0035): ATS
    counts exactly, stream counts within the injected loss, hidden truths within their bands.
    Exits 1 if any check fails."""
    import json

    import psycopg

    from hirestream.config import PipelineConfigError, load_pipeline_config
    from hirestream.warehouse import connect, ground_truth
    from hirestream.warehouse.gold_files import GoldFilesError, LocalLake

    try:
        lake = LocalLake.at(load_pipeline_config().lake_paths())
    except (PipelineConfigError, GoldFilesError) as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    runs = lake.path("_runs")
    found = sorted(p.parent.name for p in runs.glob("*/ground_truth.json")) if runs.is_dir() else []
    for held in sorted(runs.glob("*/manifest.json")) if runs.is_dir() else []:
        name = held.parent.name
        if name in found or run_id not in (None, name):
            continue
        manifest = json.loads(held.read_text(encoding="utf-8"))
        landed, end = manifest.get("landed_through"), manifest.get("window", {}).get("sim_end")
        if landed and end and landed < end:  # ISO dates: text order is date order
            typer.echo(
                f"metrics check-ground-truth: run {name} has landed through {landed} "
                f"of a window that ends {end}; `hirestream generate live-tail` writes its ground "
                "truth when it lands the last day (ADR-0052)",
                err=True,
            )
            raise typer.Exit(code=1)
    if run_id is None:
        if len(found) != 1:
            typer.echo(
                f"metrics check-ground-truth: name the run with --run-id; _runs/ holds "
                f"{', '.join(found) or 'none'}",
                err=True,
            )
            raise typer.Exit(code=1)
        run_id = found[0]
    if run_id not in found:
        typer.echo(f"metrics check-ground-truth: no ground truth for run {run_id}", err=True)
        raise typer.Exit(code=1)
    truth = json.loads((runs / run_id / "ground_truth.json").read_text(encoding="utf-8"))
    preset = json.loads((runs / run_id / "manifest.json").read_text(encoding="utf-8"))["preset"]
    generator = load_config(config, preset)
    targets = generator.calibration_targets.hidden_truth_bands
    bands = {name: tuple(getattr(targets, name)) for name in ("ht1", "ht2", "ht3")}
    long_in_role = generator.workforce.mobility_propensity.tenure_in_role_threshold_days
    dsn = connect.resolve_dsn()
    if dsn is None:
        typer.echo(
            "metrics check-ground-truth: no warehouse configured: set HIRESTREAM_WAREHOUSE_DSN, "
            "or the WAREHOUSE_DB_* keys in .env and run with `uv run --env-file .env`",
            err=True,
        )
        raise typer.Exit(code=1)
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            checks = ground_truth.check(conn, truth, bands, long_in_role)
    except psycopg.Error as exc:
        typer.echo(f"metrics check-ground-truth: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(f"run_id={run_id} preset={preset} warehouse={connect.describe(dsn)}")
    for c in checks:
        typer.echo(f"{c.name}: {c.status}: {c.detail}")
    failed = [c.name for c in checks if c.status == "fail"]
    counts = {s: sum(c.status == s for c in checks) for s in ("pass", "warn", "not checked")}
    typer.echo(
        f"checks: {len(checks)} · pass {counts['pass']} · warn {counts['warn']} · "
        f"fail {len(failed)} · not checked {counts['not checked']}"
    )
    if failed:
        typer.echo(f"metrics check-ground-truth: failed: {', '.join(failed)}", err=True)
        raise typer.Exit(code=1)


@dashboards_app.command("bootstrap")
def dashboards_bootstrap(
    public_links: Annotated[
        bool,
        typer.Option(
            "--public-links",
            help="Turn on public sharing and print a no-login link per dashboard, for "
            "screenshots of the local instance (RUNBOOK). Off unless asked for.",
        ),
    ] = False,
) -> None:
    """Set up Metabase and build the WBR and Pipeline Health dashboards over the metrics views
    (SPEC §14, ADR-0036). Idempotent: objects are matched by name and updated in place. Needs
    METABASE_ADMIN_EMAIL, METABASE_ADMIN_PASSWORD and the WAREHOUSE_DB_* keys
    (`uv run --env-file .env`)."""
    from hirestream.dashboards import metabase

    try:
        settings = metabase.Settings.from_env()
        result = metabase.bootstrap(settings, public_links=public_links)
    except metabase.MetabaseError as exc:
        typer.echo(f"dashboards bootstrap: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(
        f"metabase={settings.url} created {len(result.created)} · updated "
        f"{len(result.updated)} · archived {len(result.archived)}"
    )
    for what, names in (("created", result.created), ("archived", result.archived)):
        for name in names:
            typer.echo(f"{what}: {name}")
    for name, link in result.public_links.items():
        typer.echo(f"public link: {name}: {link}")


@dq_app.command("run")
def dq_run(
    layer: Annotated[str, typer.Option(help=f"The gate to check: {', '.join(DQ_LAYERS)}.")],
    checks: Annotated[
        str | None,
        typer.Option(help="Comma-separated check ids, e.g. S-JB-01. Default: the layer's all."),
    ] = None,
    as_of: Annotated[
        str | None,
        typer.Option(
            help="The UTC time the run is for, ISO-8601; the logical date is the day before. "
            "Default: now, to the hour."
        ),
    ] = None,
    run_id: Annotated[
        str | None, typer.Option(help="The pipeline run's id. Default: <UTC time>-dq-<4 hex>.")
    ] = None,
) -> None:
    """Run a gate's data quality checks against the live tables (SPEC §12, ADR-0030). Exits 1
    when a blocking check fails, so what runs after the gate doesn't."""
    if layer not in DQ_LAYERS:
        raise typer.BadParameter(f"choose from {', '.join(DQ_LAYERS)}", param_hint="--layer")
    moment = _as_of(as_of)
    # Spark is imported here, not at the top, so `generate` never pays for it.
    from hirestream import alerts
    from hirestream.config import PipelineConfigError, load_dq_checks, load_pipeline_config
    from hirestream.dq import runner, tables
    from hirestream.transforms import gold
    from hirestream.transforms.common.lake import Lake
    from hirestream.transforms.common.session import build_spark_session

    try:
        config = load_pipeline_config()
        specs = load_dq_checks(config.dq_checks)
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="config/") from exc
    if checks is not None:
        wanted = [c.strip() for c in checks.split(",") if c.strip()]
        known = {s.id for s in specs if s.layer == layer}
        if unknown := [c for c in wanted if c not in known]:
            raise typer.BadParameter(
                f"no {layer} check {', '.join(unknown)}; choose from {', '.join(sorted(known))}",
                param_hint="--checks",
            )
        specs = tuple(s for s in specs if s.id in wanted)
    started = datetime.now(UTC)
    rid = run_id or f"{started:%Y%m%dT%H%M%SZ}-dq-{secrets.token_hex(2)}"
    dsn = _warehouse_dsn() if layer == "warehouse" else None
    counts = None if dsn is None else _warehouse_counts(dsn)
    spark = build_spark_session(config.spark_settings(app_name=f"dq-{layer}"))
    lake = Lake(spark, config.lake_paths())
    provided = {}
    if counts is not None:  # the warehouse gate's input, counted where Spark can't reach
        frame = spark.createDataFrame(list(counts.items()), tables.PROVIDED["warehouse.counts"])
        provided["warehouse.counts"] = frame

    def window() -> tuple[date, date]:
        found = gold.generator_window(lake)
        return found.sim_start, found.sim_end

    try:
        result = runner.run(
            lake,
            specs,
            layer=cast("Layer", layer),
            run_id=rid,
            as_of=moment,
            window=window,
            provided=provided,
        )
    except (tables.DqInputError, gold.GoldInputError) as exc:
        typer.echo(f"dq run: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    _dq_report(result)
    to, problems = alerts.sinks(lambda line: typer.echo(line, err=True))
    found = [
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
    for problem in [*problems, *alerts.send(found, to)]:
        typer.echo(f"dq run: {problem}", err=True)
    # The last gate of a run publishes its results without waiting for a load. It does so after
    # the alerts, so a warehouse that can't take them doesn't silence a failed check.
    copied = dsn is None or _copy_dq_results(dsn, config.lake_paths())
    if blocked := result.blocked:
        names = ", ".join(f"{r.spec.id} ({r.spec.table})" for r in blocked)
        typer.echo(
            f"dq run: {len(blocked)} blocking check{'' if len(blocked) == 1 else 's'} failed: "
            f"{names}; what runs after the {layer} gate must not",
            err=True,
        )
        raise typer.Exit(code=1)
    if not copied:
        raise typer.Exit(code=1)


def _warehouse_dsn() -> str:
    """The warehouse the warehouse gate checks; exits 1 without one."""
    from hirestream.warehouse import connect

    dsn = connect.resolve_dsn()
    if dsn is None:
        typer.echo(
            "dq run: no warehouse configured: set HIRESTREAM_WAREHOUSE_DSN, or the WAREHOUSE_DB_* "
            "keys in .env and run with `uv run --env-file .env`",
            err=True,
        )
        raise typer.Exit(code=1)
    return dsn


def _warehouse_counts(dsn: str) -> dict[str, int | None]:
    """Each gold table's rows in the warehouse, for X-04."""
    import psycopg

    from hirestream.transforms import gold
    from hirestream.warehouse import load

    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            return load.table_counts(conn, gold.TABLES)
    except psycopg.Error as exc:
        typer.echo(f"dq run: {exc}", err=True)
        raise typer.Exit(code=1) from exc


def _copy_dq_results(dsn: str, paths: LakePaths) -> bool:
    """Every recorded DQ attempt the warehouse lacks, this gate's included, into
    `ops.dq_results` (ADR-0037): the warehouse gate runs after the load, which would otherwise
    bring its result in only at the next run's load. False, said on stderr, when they can't be
    copied: they stay in the lake for the next load."""
    import psycopg

    from hirestream.warehouse import load
    from hirestream.warehouse.gold_files import GoldFilesError, LocalLake

    try:
        lake = LocalLake.at(paths)
        with psycopg.connect(dsn, autocommit=True) as conn:
            load.apply_ddl(conn)  # ops.dq_results exists even in a warehouse never loaded
            copied = load.load_dq_results(conn, lake)
    except (GoldFilesError, load.LoadError, psycopg.Error) as exc:
        typer.echo(
            f"dq run: the results stay in the lake, not copied to the warehouse: {exc}", err=True
        )
        return False
    typer.echo(
        f"dq results: {copied:,} attempt{'' if copied == 1 else 's'} copied to the warehouse"
    )
    return True


def _dq_report(result: DqRun) -> None:
    record = result.record
    typer.echo(
        f"run_id={result.run_id} layer={result.layer} as_of={record['as_of']} "
        f"logical_date={record['logical_date']} attempt={result.attempt}"
    )
    for r in result.results:
        observed = "-" if r.observed is None else f"{r.observed:,.4g}"
        threshold = "" if r.threshold is None else f" (threshold {r.threshold:,.4g})"
        partition = "" if r.partition is None else f" [{r.partition}]"
        typer.echo(f"{r.spec.id} {r.spec.table}{partition}: {r.status} {observed}{threshold}")
    counts = record["status"]
    typer.echo(
        f"checks: {record['checks']} · pass {counts['pass']} · warn {counts['warn']} · "
        f"fail {counts['fail']} · results: {record['results']}"
    )


def _run_silver_ats(
    lake: Lake, key: PiiKey, context: RunContext, mode: Mode, moment: datetime
) -> None:
    """ATS silver: the five tables rebuilt from the current baseline (ADR-0022)."""
    from hirestream.transforms import silver_ats
    from hirestream.transforms.common.pii import PiiKeyError
    from hirestream.transforms.common.versions import VersionConflictError

    try:
        result = silver_ats.run(lake, key, context, mode=mode, as_of=moment)
    except (silver_ats.AtsSilverError, PiiKeyError, VersionConflictError, ValueError) as exc:
        typer.echo(f"run silver --source ats: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    record = result.record
    note = " (already finished: nothing to do)" if result.skipped else ""
    head = f"run_id={record.run_id} source=ats mode={record.mode}"
    typer.echo(f"{head} as_of={_iso(record.as_of)}{note}")
    count = len(record.extracts)
    what = "rebuilt" if record.rebuilt else "nothing new: tables unchanged"
    fresh = ", a new baseline" if record.baseline_changed else ""
    typer.echo(
        f"baseline {record.baseline}: {count} extract{'' if count == 1 else 's'} "
        f"({len(record.new_extracts)} new{fresh}); {what}"
    )
    for table, c in record.counts.items():
        rows = f"{c['written']:,} row{'' if c['written'] == 1 else 's'}"
        typer.echo(f"{table}: {rows} ({c['read']:,} read, {c['superseded']:,} superseded)")
    days = sorted({d for dates in record.touched.values() for d in dates})
    span = f" ({days[0]} .. {days[-1]})" if days else ""
    typer.echo(f"touched: {len(days)} date{'' if len(days) == 1 else 's'}{span}")
    _version_line(result.version, result.published)


def _run_silver_hris(
    lake: Lake, key: PiiKey, context: RunContext, mode: Mode, moment: datetime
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
        typer.echo(f"run silver --source hris: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    record = result.record
    c = record.counts
    note = " (already finished: nothing to do)" if result.skipped else ""
    typer.echo(
        f"run_id={record.run_id} source=hris mode={record.mode} as_of={_iso(record.as_of)}{note}"
    )
    quarantined = c["quarantined"]
    reasons = ", ".join(f"{code} {n:,}" for code, n in quarantined.items())
    typer.echo(
        f"files: {c['files']:,} new, {c['files_read']:,} read, {len(result.superseded):,} "
        f"superseded · lines: {c['lines']:,} · written: {c['written']:,} · collapsed: "
        f"{c['collapsed']:,} · quarantined: {sum(quarantined.values()):,}"
        f"{f' ({reasons})' if reasons else ''}"
    )
    days = record.touched
    span = f" ({days[0]} .. {days[-1]})" if days else ""
    typer.echo(f"touched: {len(days)} snapshot_date partition{'' if len(days) == 1 else 's'}{span}")
    _version_line(result.version, result.published)


def _version_line(version: str | None, published: bool) -> None:
    """Which version of the source's tables the run wrote, and whether it published it."""
    if version is not None:
        typer.echo(f"version: {version}{' (published)' if published else ''}")


def _as_of(text: str | None) -> datetime:
    if text is None:
        return datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise typer.BadParameter(f"not an ISO-8601 time: {text!r}", param_hint="--as-of") from exc
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _counts_line(counts: Mapping[str, Any]) -> str:
    quarantined = counts["quarantined"]
    reasons = ", ".join(f"{code} {n:,}" for code, n in quarantined.items())
    return (
        f"objects: {counts['objects']:,} · lines: {counts['lines']:,} · written: "
        f"{counts['written']:,} · duplicates: {counts['duplicates']:,} · quarantined: "
        f"{sum(quarantined.values()):,}{f' ({reasons})' if reasons else ''}"
    )


@app.command("doctor")
def doctor(
    databases: Annotated[
        bool,
        typer.Option(
            "--databases", help="Also connect to the ATS and the warehouse (the .env keys)."
        ),
    ] = False,
) -> None:
    """Check that this machine can run the pipeline (ADR-0044): Java 17, the pinned pyspark, the
    files beside the package, the lake root, and a Spark job with a Python worker. Exits 1 if any
    check fails. Writes nothing but a temporary file in the lake root, removed at once."""
    from hirestream import doctor as checks

    findings = checks.run(databases=databases)
    for finding in findings:
        typer.echo(finding.line())
    failed = [f.check for f in findings if not f.ok]
    if failed:
        typer.echo(f"doctor: {len(failed)} of {len(findings)} checks failed", err=True)
        raise typer.Exit(code=1)
    typer.echo(f"doctor: {len(findings)} of {len(findings)} checks passed")
