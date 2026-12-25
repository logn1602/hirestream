"""`hirestream cloud`: the pipeline's jobs on AWS (SPEC §5.3, ADR-0060, ADR-0062, ADR-0064,
ADR-0065).

`pipeline` runs the daily chain, each step through the commands that follow, and `live-tail` lands
a held-back lake's next day through Kinesis for it to run. `submit` runs
silver, gold or a gate on EMR Serverless, `upload` copies a local lake's landed
files (or its live gold) into the lake bucket, `load` loads gold into Redshift Serverless, and
`put-salt` puts the PII salt into SSM Parameter Store. Each one bills or writes to the account,
so this repository's rules have each one approved before it runs (CLAUDE.md), and each prints
what it will do first. boto3 is imported inside the commands, so the rest of the CLI doesn't pay
for it.
"""

from __future__ import annotations

import dataclasses
import re
import secrets
from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, NoReturn, cast

import typer

from hirestream.cloud.jobspec import EMR_DQ_LAYERS
from hirestream.jobs import HASHED_SOURCES, SILVER_MODES, SILVER_SOURCES, iso, parse_as_of

if TYPE_CHECKING:
    import boto3
    from mypy_boto3_s3 import S3Client

    from hirestream import pipeline
    from hirestream.cloud.aws import Deployment, WarehouseDeployment
    from hirestream.cloud.redshift import DataApi
    from hirestream.cloud.redshift_load import Target
    from hirestream.config import EmrConfig, PipelineConfig
    from hirestream.warehouse.gold_files import FileSystemLake

cloud_app = typer.Typer(
    no_args_is_help=True,
    help="Run the pipeline on AWS as AWS_PROFILE. Every command bills or writes (docs/COST.md).",
)
submit_app = typer.Typer(
    no_args_is_help=True, help="Run one job on EMR Serverless, wait for it, print its output."
)
cloud_app.add_typer(submit_app, name="submit")

AsOf = Annotated[
    str | None,
    typer.Option(help="The UTC time the run is for, ISO-8601. Default: now, to the hour."),
]
Flex = Annotated[
    bool,
    typer.Option(
        "--flex/--standard",
        help="Run the executors on EMR's spare capacity, at a discount: they can be reclaimed, "
        "and the run fails if none joins in 20 minutes. The driver stays standard (ADR-0061).",
    ),
]
FLEX_MIN_EXECUTOR_CORES = 4  # EMR refuses Flex executors of 1 or 2 vCPU
RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]*")


@submit_app.command("silver")
def submit_silver(
    source: Annotated[str, typer.Option(help="scheduling, jobboard, ats or hris.")],
    mode: Annotated[
        str, typer.Option(help="incremental: what is new since the last run; bulk: rebuild all.")
    ] = "incremental",
    as_of: AsOf = None,
    arrived_by: Annotated[
        str | None,
        typer.Option(
            help="scheduling and jobboard: list the bronze that arrived in the window before this "
            "UTC time, for a day that went through Kinesis (ADR-0065). Default: --as-of."
        ),
    ] = None,
    run_id: Annotated[
        str | None, typer.Option(help="Default: <UTC time>-silver-<source>-<4 hex>.")
    ] = None,
    flex: Flex = False,
) -> None:
    """Build a source's silver tables on EMR Serverless, as `run silver` does locally."""
    if source not in SILVER_SOURCES:
        raise typer.BadParameter(f"choose from {', '.join(SILVER_SOURCES)}", param_hint="--source")
    if mode not in SILVER_MODES:
        raise typer.BadParameter(f"choose from {', '.join(SILVER_MODES)}", param_hint="--mode")
    listing: dict[str, str] = {}
    if arrived_by is not None:
        if source in HASHED_SOURCES or mode != "incremental":
            raise typer.BadParameter(
                "only an incremental scheduling or jobboard run lists bronze by arrival",
                param_hint="--arrived-by",
            )
        try:
            listing["arrived_by"] = iso(parse_as_of(arrived_by))
        except ValueError as exc:
            raise typer.BadParameter(str(exc), param_hint="--arrived-by") from exc
    _submit(
        "silver",
        lambda config: {
            "source": source,
            "mode": mode,
            "window_hours": config.listing_window_hours,
            **listing,
        },
        as_of=as_of,
        run_id=run_id,
        kind=f"silver-{source}",
        hashes=source in HASHED_SOURCES,
        flex=flex,
    )


@submit_app.command("gold")
def submit_gold(
    tables: Annotated[
        str | None, typer.Option(help="Comma-separated gold tables, e.g. dim_date. Default: all.")
    ] = None,
    mode: Annotated[str, typer.Option(help="incremental or full, as for `run gold`.")] = (
        "incremental"
    ),
    reprocess_days: Annotated[
        int | None,
        typer.Option(min=0, help="Trailing days an incremental run reprocesses. Default: config."),
    ] = None,
    as_of: AsOf = None,
    run_id: Annotated[str | None, typer.Option(help="Default: <UTC time>-gold-<4 hex>.")] = None,
    flex: Flex = False,
) -> None:
    """Build gold tables on EMR Serverless, as `run gold` does locally."""
    from hirestream.transforms import gold

    if mode not in gold.MODES:
        raise typer.BadParameter(f"choose from {', '.join(gold.MODES)}", param_hint="--mode")
    names = None if tables is None else [t.strip() for t in tables.split(",") if t.strip()]
    if names is not None and (unknown := [n for n in names if n not in gold.TABLES]):
        raise typer.BadParameter(
            f"no such gold table: {', '.join(unknown)}; choose from {', '.join(gold.TABLES)}",
            param_hint="--tables",
        )
    _submit(
        "gold",
        lambda config: {
            "tables": names,
            "mode": mode,
            "reprocess_days": config.reprocess_days if reprocess_days is None else reprocess_days,
            "interviewer_soft_cap": config.interviewer_weekly_soft_cap,
        },
        as_of=as_of,
        run_id=run_id,
        kind="gold",
        flex=flex,
    )


@submit_app.command("dq")
def submit_dq(
    layer: Annotated[str, typer.Option(help="The gate: silver, gold or warehouse.")],
    checks: Annotated[
        str | None,
        typer.Option(help="Comma-separated check ids, e.g. S-JB-01. Default: the layer's all."),
    ] = None,
    as_of: AsOf = None,
    run_id: Annotated[
        str | None, typer.Option(help="The pipeline run's id. Default: <UTC time>-dq-<4 hex>.")
    ] = None,
    flex: Flex = False,
) -> None:
    """Run a gate's checks on EMR Serverless, as `dq run` does locally. For the warehouse gate,
    which EMR can't reach the warehouse for, Redshift's gold tables are counted from here first,
    and the DQ results Redshift lacks are copied into it afterwards, whatever the gate found
    (ADR-0066): that bills a few RPU-seconds as well."""
    if layer not in EMR_DQ_LAYERS:
        raise typer.BadParameter(f"choose from {', '.join(EMR_DQ_LAYERS)}", param_hint="--layer")
    wanted = None if checks is None else [c.strip() for c in checks.split(",") if c.strip()]
    rid = run_id or _new_run_id("dq")
    _check_run_id(rid)
    warehouse = _warehouse("cloud submit") if layer == "warehouse" else None

    def args(config: PipelineConfig) -> dict[str, Any]:
        from hirestream.config import PipelineConfigError, load_dq_checks

        try:
            specs = [s for s in load_dq_checks(config.dq_checks) if s.layer == layer]
        except PipelineConfigError as exc:
            raise typer.BadParameter(str(exc), param_hint="config/dq") from exc
        if wanted is not None:
            known = {s.id for s in specs}
            if unknown := [c for c in wanted if c not in known]:
                choices = ", ".join(sorted(known))
                raise typer.BadParameter(
                    f"no {layer} check {', '.join(unknown)}; choose from {choices}",
                    param_hint="--checks",
                )
            specs = [s for s in specs if s.id in wanted]
        counts = {} if warehouse is None else {"counts": _warehouse_counts(warehouse)}
        return {"layer": layer, "checks": [dataclasses.asdict(s) for s in specs], **counts}

    passed = _run_job("dq", args, as_of=as_of, run_id=rid, kind="dq", flex=flex)
    # The last gate of a run, so no load follows it to bring its results in.
    copied = warehouse is None or _copy_dq_results(warehouse, rid)
    if not (passed and copied):
        raise typer.Exit(code=1)


@submit_app.command("check")
def submit_check(
    run_id: Annotated[str | None, typer.Option(help="Default: <UTC time>-check-<4 hex>.")] = None,
    flex: Flex = False,
) -> None:
    """Check the lake's conditional writes on EMR Serverless, which publishing relies on
    (ADR-0061). It writes only under state/checks/<run id>/ and deletes that."""
    _submit("check", lambda config: {}, as_of=None, run_id=run_id, kind="check", flex=flex)


def _submit(job: str, args: Callable[[PipelineConfig], Mapping[str, Any]], **options: Any) -> None:
    """Run the job (`_run_job`); exits 1 unless it succeeded."""
    if not _run_job(job, args, **options):
        raise typer.Exit(code=1)


def _run_job(
    job: str,
    args: Callable[[PipelineConfig], Mapping[str, Any]],
    *,
    as_of: str | None,
    run_id: str | None,
    kind: str,
    hashes: bool = False,
    flex: bool = False,
) -> bool:
    """Run one job on EMR Serverless and print what it printed; whether it succeeded."""
    from hirestream.cloud import emr, package
    from hirestream.cloud.aws import CloudError
    from hirestream.cloud.jobspec import JobSpec
    from hirestream.cloud.salt import PARAMETER

    try:
        moment = parse_as_of(as_of)
    except ValueError as exc:
        raise typer.BadParameter(str(exc), param_hint="--as-of") from exc
    session, deployment = _connect()
    config, sizing = _cloud_config(deployment)
    if flex and sizing.executor_cores < FLEX_MIN_EXECUTOR_CORES:
        raise typer.BadParameter(
            f"Flex executors need {FLEX_MIN_EXECUTOR_CORES} vCPU or more; cloud.yaml gives "
            f"{sizing.executor_cores}",
            param_hint="--flex",
        )
    try:
        built = package.build()
    except package.PackagingError as exc:
        _fail(f"cloud submit: {exc}")
    spec = JobSpec(
        job=job,
        run_id=run_id or _new_run_id(kind),
        as_of=iso(moment),
        lake_root=deployment.lake_root,
        region=deployment.region,
        shuffle_partitions=config.spark.shuffle_partitions,
        args=dict(args(config)),
        spark_confs=dict(config.spark.conf),
        pii_salt_parameter=PARAMETER if hashes else None,
    )
    typer.echo(
        f"cloud submit: {spec.name}, run {spec.run_id}, as of {spec.as_of}, on EMR Serverless "
        f"application {deployment.application_id} as role {deployment.job_role_name}"
    )
    typer.echo(
        f"package {built.name}; driver {sizing.driver_cores} vCPU {sizing.driver_memory}, up to "
        f"{sizing.max_executors} executors of {sizing.executor_cores} vCPU "
        f"{sizing.executor_memory}{' on Flex capacity' if flex else ''}; EMR stops it after "
        f"{sizing.timeout_minutes} min"
    )
    try:
        result = emr.run(
            session.client("s3"),
            session.client("emr-serverless"),
            deployment,
            spec,
            built,
            emr.Sizing(**sizing.model_dump()),
            echo=typer.echo,
            flex=flex,
        )
    except CloudError as exc:
        _fail(f"cloud submit: {exc}")
    except KeyboardInterrupt:
        typer.echo("cloud submit: interrupted; a job run it had started is cancelled", err=True)
        raise typer.Exit(code=130) from None
    typer.echo(result.stdout, nl=False)
    typer.echo(result.stderr, nl=False, err=True)
    billed = result.billed
    typer.echo(
        f"job run {result.job_run_id}: {result.state}"
        f"{f' ({result.details})' if result.details else ''}"
        f"{', executors on Flex' if result.flex else ''}; billed "
        f"{billed.get('vCPUHour', 0):.3f} vCPU-hours, {billed.get('memoryGBHour', 0):.3f} "
        f"GB-hours, {billed.get('storageGBHour', 0):.3f} storage GB-hours"
    )
    return bool(result.state == "SUCCESS")


def _warehouse_counts(warehouse: _Warehouse) -> dict[str, int]:
    """Each gold table's rows in Redshift, for X-04; exits 1 if it can't be asked."""
    from hirestream.cloud import redshift_ops
    from hirestream.cloud.aws import CloudError
    from hirestream.transforms import gold
    from hirestream.warehouse.load import LoadError

    try:
        counts = redshift_ops.table_counts(warehouse.api, gold.TABLES)
    except (LoadError, CloudError) as exc:
        _fail(f"cloud submit: cannot count the warehouse's tables: {exc}")
    typer.echo(f"cloud submit: counted {len(counts)} gold tables in {warehouse.shown()}")
    return counts


def _copy_dq_results(warehouse: _Warehouse, run_id: str) -> bool:
    """Every recorded DQ attempt Redshift lacks, into `ops.dq_results`. False, said on stderr,
    when they can't be copied: they stay in the lake for the next load or summary."""
    from hirestream.cloud import redshift_load
    from hirestream.cloud.aws import CloudError

    try:
        copied = redshift_load.load_dq_results(
            warehouse.api, warehouse.s3, warehouse.lake, run_id, warehouse.target
        )
    except (CloudError, OSError) as exc:  # OSError: pyarrow's S3 reads
        typer.echo(
            f"cloud submit: the results stay in the lake, not copied to the warehouse: {exc}",
            err=True,
        )
        return False
    typer.echo(_dq_copied(copied))
    return True


@cloud_app.command("upload")
def upload(
    lake: Annotated[Path, typer.Option(help="The local lake to copy from.")] = Path("data/lake"),
    gold: Annotated[
        bool,
        typer.Option(
            "--gold",
            help="Copy gold's live versions and their pointers instead, for `cloud load`.",
        ),
    ] = False,
    dry_run: Annotated[bool, typer.Option(help="Say what would be sent; send nothing.")] = False,
    replace: Annotated[
        bool, typer.Option(help="Overwrite objects that differ from the local files.")
    ] = False,
) -> None:
    """Copy a local lake's bronze/, _runs/ and state/ats_watermarks/ to the lake bucket, or with
    --gold its live gold versions and then their pointers, skipping what is already there
    (ADR-0060, ADR-0062). Standard S3 requests: well under a cent for a dev lake."""
    from hirestream.cloud import upload as uploads
    from hirestream.cloud.aws import CloudError

    session, bucket = _lake_bucket()
    s3 = session.client("s3")
    try:
        groups = uploads.live_gold(lake) if gold else None
        stay = 0 if gold else len(uploads.staying(lake))
        found = uploads.plan(s3, bucket, lake, groups)
    except CloudError as exc:
        _fail(f"cloud upload: {exc}")
    files = len(found.to_send)
    what = "live gold" if gold else "landed files"
    updated = f"{len(found.updated):,} updated run record(s), " if found.updated else ""
    typer.echo(
        f"cloud upload: {lake}'s {what} to s3://{bucket}: {len(found.new):,} new, {updated}"
        f"{len(found.different):,} different, {found.same:,} already there; "
        f"{files:,} file{'' if files == 1 else 's'}, {found.bytes_to_send / 2**20:,.1f} MiB to send"
    )
    if stay:
        typer.echo(
            f"cloud upload: {stay:,} stream part(s) stay here: their lines went through Kinesis, "
            "or their day hasn't landed"
        )
    if dry_run:
        for key, _ in found.to_send[:20]:
            typer.echo(f"would send {key}")
        return
    try:
        sent = uploads.upload(s3, bucket, found, replace=replace, echo=typer.echo)
    except CloudError as exc:
        _fail(f"cloud upload: {exc}")
    typer.echo(f"cloud upload: sent {sent:,} file{'' if sent == 1 else 's'}")


@cloud_app.command("load")
def load(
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
    """Load gold's live versions from the lake bucket into Redshift Serverless (SPEC §11,
    ADR-0062), as `hirestream load` does into Postgres: only what changed, each table copied
    into staging, checked against its Parquet, then published in one transaction that checks it
    again. Bills the workgroup's RPU-seconds while statements run (docs/COST.md)."""
    from hirestream.cloud import aws, redshift_load
    from hirestream.warehouse import load as loads

    try:
        names = loads.chosen(tables)
    except ValueError as exc:
        raise typer.BadParameter(str(exc), param_hint="--tables") from exc
    rid = run_id or _new_run_id("load")
    _check_run_id(rid)
    warehouse = _warehouse("cloud load")
    count = len(names)
    typer.echo(
        f"cloud load: {count} gold table{'' if count == 1 else 's'} from "
        f"s3://{warehouse.target.lake_bucket} into {warehouse.shown()}, run {rid}"
        f"{', every table in full' if full else ''}"
    )
    try:
        result = redshift_load.load(
            warehouse.api,
            warehouse.s3,
            warehouse.lake,
            names,
            rid,
            warehouse.target,
            full=full,
            echo=typer.echo,
        )
    except (loads.LoadError, aws.CloudError, OSError) as exc:  # OSError: pyarrow's S3 reads
        _fail(f"cloud load: {exc}")
    except KeyboardInterrupt:
        typer.echo(
            "cloud load: interrupted; the statement it was waiting on is cancelled, and a "
            "table's publish step commits whole or not at all",
            err=True,
        )
        raise typer.Exit(code=130) from None
    for t in result.tables:
        typer.echo(loads.describe(t))
    if result.dq_attempts:
        typer.echo(_dq_copied(result.dq_attempts))


@cloud_app.command("pipeline")
def cloud_pipeline(
    day: Annotated[
        str | None,
        typer.Option(
            "--date",
            help="The day to run for, YYYY-MM-DD: the gates' logical date. Default: the last "
            "day of the local lake's generator run.",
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
    from_step: Annotated[
        str | None,
        typer.Option(
            "--from",
            help="Start at this step: the rest of a run that stopped there. Needs --run-id.",
        ),
    ] = None,
    flex: Flex = False,
    dry_run: Annotated[
        bool, typer.Option(help="Print the run's commands and stop: no AWS call, nothing written.")
    ] = False,
) -> None:
    """Run the daily chain on AWS from this laptop (ADR-0064), each step in a process of its own:
    the ATS extract and the HRIS check against the local lake, the upload of what landed, silver,
    the gates and gold on EMR Serverless, then the load into Redshift. Stops at the first step
    that fails. Refuses, before anything is written, what the run register in the lake bucket
    refuses (ADR-0054). Bills EMR, Redshift and S3 requests (docs/COST.md). Needs the ats-db and
    all of a session's stacks but Streaming (`uv run --env-file .env`)."""
    import os

    from hirestream import chain_runs, pipeline
    from hirestream.cloud import aws, chain
    from hirestream.cloud.register import S3Register
    from hirestream.config import PipelineConfigError, load_pipeline_config

    if mode not in pipeline.MODES:
        raise typer.BadParameter(f"choose from {', '.join(pipeline.MODES)}", param_hint="--mode")
    if from_step is not None and run_id is None:
        raise typer.BadParameter(
            "the rest of a run needs its id: the gates judge the silver runs that share it",
            param_hint="--run-id",
        )
    if run_id is not None:
        _check_run_id(run_id)
    try:
        # The lake the sources land in, whatever HIRESTREAM_ENV says; S3's comes from the stacks.
        root = load_pipeline_config("local").lake_paths().root
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    try:
        local = chain_runs.LocalRegister.at(root)
        when = pipeline.window_end(local.lake) if day is None else date.fromisoformat(day)
        landed = local.generator_run()
        arrived_by = chain.arrived_by(local.lake, landed, when)
    except chain_runs.RegisterError as exc:
        _fail(f"cloud pipeline: {exc}")
    except pipeline.PipelineError as exc:
        raise typer.BadParameter(str(exc), param_hint="--date") from exc
    except ValueError as exc:
        raise typer.BadParameter(f"not a YYYY-MM-DD date: {day!r}", param_hint="--date") from exc
    rid = run_id or _new_run_id("pipeline")
    steps = chain.steps(
        when, cast("pipeline.Mode", mode), rid, local.lake, flex=flex, arrived_by=arrived_by
    )
    if from_step is not None:
        try:
            steps = chain.resume(steps, from_step)
        except pipeline.PipelineError as exc:
            raise typer.BadParameter(str(exc), param_hint="--from") from exc
    typer.echo(
        f"cloud pipeline: run_id={rid} date={when} as_of={iso(pipeline.as_of(when))} mode={mode} "
        f"from {local.lake}, generator run {landed}"
    )
    for step in steps:
        typer.echo(f"  {step.name}: {step.shown()}")
    typer.echo(f"  not on Redshift yet: {', '.join((*chain.NOT_YET, 'summary'))}")
    if dry_run:
        return
    session, deployment = _connect()
    try:  # now, not after EMR has billed for a chain whose load has nowhere to go
        warehouse = aws.resolve_warehouse(
            session.client("cloudformation"), session.client("redshift-serverless")
        )
    except aws.CloudError as exc:
        _fail(f"cloud pipeline: {exc}")
    typer.echo(
        f"into s3://{deployment.lake_bucket}, application {deployment.application_id}, "
        f"workgroup {warehouse.workgroup}"
    )
    register = S3Register(session.client("s3"), deployment.lake_bucket, landed)
    try:
        admitted = chain_runs.admit(register, rid, when, mode)
    except chain_runs.RegisterError as exc:
        _fail(f"cloud pipeline: {exc}")
    except chain_runs.RefusedError as exc:
        _fail(f"cloud pipeline: {chain_runs.refusal(exc)}")
    typer.echo(admitted.line())
    on = steps[0].name  # the step running, or the last to start

    def on_start(step: pipeline.Step) -> None:
        nonlocal on
        on = step.name
        typer.echo(pipeline.started(step))

    options = f"--date {when} --mode {mode} --run-id {rid}{' --flex' if flex else ''}"
    rest = f"hirestream cloud pipeline {options} --from"
    environ = {
        **os.environ,
        "HIRESTREAM_ENV": "local",  # the extract and the check read and write the local lake
        "HIRESTREAM_LAKE_ROOT": str(local.lake),
    }
    try:
        results = pipeline.run(
            steps,
            environ,
            execute=pipeline.execute,
            on_start=on_start,
            on_end=lambda result: typer.echo(pipeline.ended(result)),
        )
    except KeyboardInterrupt:
        typer.echo(f"cloud pipeline: interrupted in {on}. `{rest} {on}` runs the rest", err=True)
        raise typer.Exit(code=130) from None
    typer.echo("")
    for line in pipeline.table(results):
        typer.echo(line)
    if not results[-1].ok:
        skipped = [step.name for step in steps[len(results) :]]
        after = f"; not run: {', '.join(skipped)}" if skipped else ""
        _fail(f"cloud pipeline: {on} failed{after}. Once it is fixed, `{rest} {on}` runs the rest")


@cloud_app.command("live-tail")
def cloud_live_tail(
    day: Annotated[
        str | None,
        typer.Option(
            "--date",
            help="The day to land, YYYY-MM-DD: the next one; one that has landed is left alone. "
            "Default: the next.",
        ),
    ] = None,
    config: Annotated[
        Path, typer.Option(exists=True, dir_okay=False, help="Generator config.")
    ] = Path("config/generator/base.yaml"),
    timeout_minutes: Annotated[
        int, typer.Option(min=1, help="How long to wait for Firehose to deliver the day.")
    ] = 20,
) -> None:
    """Land the local lake's next held-back day (ADR-0052) in the cloud lake: its stream lines go
    through Kinesis and Firehose into the bucket's bronze (ADR-0065), its HRIS file and ATS changes
    land here, for `cloud pipeline --date` to extract and upload. Returns once Firehose has
    delivered every line, and records when, so that day's run lists the hours they arrived in.
    One day at a time: run its chain before landing the next. Needs HirestreamStreaming, the
    ats-db (`uv run --env-file .env`), and the lake's first `cloud pipeline --mode bulk` run. Bills
    Kinesis and Firehose by what is sent, a fraction of a cent a dev day (docs/COST.md)."""
    from datetime import timedelta

    from hirestream import chain_runs
    from hirestream.cloud import aws, streams
    from hirestream.cloud.register import S3Register
    from hirestream.config import PipelineConfigError, load_pipeline_config
    from hirestream.generator.ats_db import AtsDbError, resolve_ats_dsn
    from hirestream.generator.config import load_config
    from hirestream.generator.errors import LiveTailError, StreamDeliveryError
    from hirestream.generator.live_tail import exit_on_sigterm, run_live_tail, the_run

    try:
        root = load_pipeline_config("local").lake_paths().root
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    try:
        lake = chain_runs.LocalRegister.at(root).lake
        run = the_run(lake)[1]
        when = None if day is None else date.fromisoformat(day)
    except (chain_runs.RegisterError, LiveTailError) as exc:
        _fail(f"cloud live-tail: {exc}")
    except ValueError as exc:
        raise typer.BadParameter(f"not a YYYY-MM-DD date: {day!r}", param_hint="--date") from exc
    if run.complete and when is None:
        typer.echo(f"cloud live-tail: run {run.run_id} has landed its whole window, nothing to do")
        return
    following = run.last_landed + timedelta(days=1)
    if when is not None and when <= run.last_landed:
        typer.echo(f"cloud live-tail: {when} has landed already, so nothing to do")
        return
    if when is not None and when != following:
        raise typer.BadParameter(
            f"the next day to land is {following}: land it and run its chain first",
            param_hint="--date",
        )
    resolved = load_config(config, run.preset)
    try:
        session = aws.session()
        found = aws.resolve_streaming(session.client("cloudformation"))
        register = S3Register(session.client("s3"), found.lake_bucket, run.run_id)
        if not register.runs(register.generator_run()):
            _fail(
                f"cloud live-tail: s3://{found.lake_bucket} has no run of {run.run_id} yet: the "
                "tail goes on from a backfill, so upload and build it first with "
                "`hirestream cloud pipeline --mode bulk`"
            )
    except (aws.CloudError, chain_runs.RegisterError) as exc:
        _fail(f"cloud live-tail: {exc}")
    typer.echo(
        f"cloud live-tail: {following} of generator run {run.run_id}, from {lake} into "
        f"{' and '.join(found.streams.values())}, for Firehose to deliver to "
        f"s3://{found.lake_bucket}/bronze/"
    )
    transport = streams.KinesisTransport(
        session.client("kinesis"),
        session.client("cloudwatch"),
        found,
        batch_max=resolved.output.kinesis.put_records_batch_max,
        max_retries=resolved.output.kinesis.max_retries,
        echo=typer.echo,
        timeout_s=timeout_minutes * 60.0,
    )
    try:
        with exit_on_sigterm():
            result = run_live_tail(
                resolved, lake, 1, ats_dsn=resolve_ats_dsn(), seconds_per_day=0,
                transport=transport,
            )  # fmt: skip
    except (LiveTailError, StreamDeliveryError, AtsDbError, aws.CloudError) as exc:
        _fail(f"cloud live-tail: {exc}")
    except KeyboardInterrupt:
        typer.echo(
            f"cloud live-tail: interrupted; {following} isn't recorded as landed, so the next "
            "try sends it again",
            err=True,
        )
        raise typer.Exit(code=130) from None
    (landed,) = result.landed
    hris = "no hris file" if landed.hris_rows is None else f"hris {landed.hris_rows:,} rows"
    typer.echo(
        f"landed {landed.day}: {landed.stream_lines:,} stream lines, all in the bucket's bronze "
        f"by {iso(cast('datetime', landed.arrived_by))}; {hris}, ats {landed.ats_rows:,} rows "
        f"({landed.seconds:.0f} s)"
    )
    if result.complete:
        typer.echo(f"complete: ground_truth={result.ground_truth_path}")
    typer.echo(f"next: hirestream cloud pipeline --date {landed.day}")


@cloud_app.command("put-salt")
def put_salt(
    replace: Annotated[
        bool,
        typer.Option(help="Replace another salt: only for a lake that has hashed nothing yet."),
    ] = False,
) -> None:
    """Put HIRESTREAM_PII_SALT into SSM Parameter Store as a SecureString for EMR's jobs
    (ADR-0060). Prints the salt's fingerprint, never the salt. A standard parameter: free."""
    from hirestream.cloud import aws, salt
    from hirestream.config import PipelineConfigError, load_pii_key

    try:
        key = load_pii_key()
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="the environment") from exc
    try:
        session = aws.session()
        outcome = salt.put_salt(session.client("ssm"), key, replace=replace)
    except aws.CloudError as exc:
        _fail(f"cloud put-salt: {exc}")
    typer.echo(f"cloud put-salt: {salt.PARAMETER} {outcome} (salt fingerprint {key.fingerprint})")


def _new_run_id(kind: str) -> str:
    return f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{kind}-{secrets.token_hex(2)}"


def _dq_copied(attempts: int) -> str:
    return f"dq results: {attempts:,} attempt{'' if attempts == 1 else 's'} copied to the warehouse"


def _check_run_id(run_id: str) -> None:
    """A run id names keys (the load's manifests, the run's register) and goes into SQL."""
    if not RUN_ID.fullmatch(run_id):
        raise typer.BadParameter(
            "letters, digits, '.', '_', ':' and '-', starting with a letter or digit",
            param_hint="--run-id",
        )


def _lake_bucket() -> tuple[boto3.Session, str]:
    """The session and the lake bucket, which HirestreamLake alone gives."""
    from hirestream.cloud import aws

    try:
        session = aws.session()
        outputs = aws.stack_outputs(session.client("cloudformation"), "HirestreamLake")
    except aws.CloudError as exc:
        _fail(f"cloud: {exc}")
    if "LakeBucketName" not in outputs:
        _fail("cloud: HirestreamLake has no output LakeBucketName: deploy it again")
    return session, outputs["LakeBucketName"]


@dataclasses.dataclass(frozen=True)
class _Warehouse:
    """Redshift Serverless as a command reaches it, with the lake bucket it copies from."""

    found: WarehouseDeployment
    api: DataApi
    s3: S3Client
    lake: FileSystemLake
    target: Target

    def shown(self) -> str:  # never the secret's ARN, which holds the account id
        return f"workgroup {self.found.workgroup}, database {self.found.database}"


def _warehouse(command: str) -> _Warehouse:
    """Sign in and find HirestreamWarehouse; exits 1, in `command`'s name, without it."""
    from hirestream.cloud import aws, redshift, redshift_load

    try:
        session = aws.session()
        found = aws.resolve_warehouse(
            session.client("cloudformation"), session.client("redshift-serverless")
        )
        lake = redshift_load.s3_lake(session, found.lake_bucket)
    except aws.CloudError as exc:
        _fail(f"{command}: {exc}")
    api = redshift.DataApi(
        session.client("redshift-data"),
        redshift.Warehouse(found.workgroup, found.database, found.secret_arn),
        echo=lambda line: typer.echo(line, err=True),
    )
    target = redshift_load.Target(found.lake_bucket, found.copy_role_arn)
    return _Warehouse(found, api, session.client("s3"), lake, target)


def _connect() -> tuple[boto3.Session, Deployment]:
    from hirestream.cloud import aws

    try:
        session = aws.session()
        return session, aws.resolve(session.client("cloudformation"))
    except aws.CloudError as exc:
        _fail(f"cloud: {exc}")


def _cloud_config(deployment: Deployment) -> tuple[PipelineConfig, EmrConfig]:
    import os

    from hirestream.config import PipelineConfigError, load_pipeline_config

    environ = {**os.environ, "HIRESTREAM_LAKE_ROOT": deployment.lake_root}
    try:
        config = load_pipeline_config("cloud", environ=environ)
    except PipelineConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="config/pipeline") from exc
    if config.emr is None:
        raise typer.BadParameter("cloud.yaml has no emr section", param_hint="config/pipeline")
    return config, config.emr


def _fail(message: str) -> NoReturn:
    typer.echo(message, err=True)
    raise typer.Exit(code=1)
