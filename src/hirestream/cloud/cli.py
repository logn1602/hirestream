"""`hirestream cloud`: the pipeline's jobs on AWS (SPEC §5.3, ADR-0060).

`submit` runs silver, gold or a gate on EMR Serverless, `upload` copies a local lake's landed
files into the lake bucket, and `put-salt` puts the PII salt into SSM Parameter Store. Each one
bills or writes to the account, so this repository's rules have each one approved before it runs
(CLAUDE.md), and each prints what it will do first. boto3 is imported inside the commands, so the
rest of the CLI doesn't pay for it.
"""

from __future__ import annotations

import dataclasses
import secrets
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, NoReturn

import typer

from hirestream.cloud.jobspec import EMR_DQ_LAYERS
from hirestream.jobs import HASHED_SOURCES, SILVER_MODES, SILVER_SOURCES, iso, parse_as_of

if TYPE_CHECKING:
    import boto3

    from hirestream.cloud.aws import Deployment
    from hirestream.config import EmrConfig, PipelineConfig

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


@submit_app.command("silver")
def submit_silver(
    source: Annotated[str, typer.Option(help="scheduling, jobboard, ats or hris.")],
    mode: Annotated[
        str, typer.Option(help="incremental: what is new since the last run; bulk: rebuild all.")
    ] = "incremental",
    as_of: AsOf = None,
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
    _submit(
        "silver",
        lambda config: {
            "source": source,
            "mode": mode,
            "window_hours": config.listing_window_hours,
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
    layer: Annotated[str, typer.Option(help="The gate: silver or gold.")],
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
    """Run a gate's checks on EMR Serverless, as `dq run` does locally. The warehouse gate
    counts the warehouse, so it runs where the warehouse is reachable, not here."""
    if layer not in EMR_DQ_LAYERS:
        raise typer.BadParameter(f"choose from {', '.join(EMR_DQ_LAYERS)}", param_hint="--layer")
    wanted = None if checks is None else [c.strip() for c in checks.split(",") if c.strip()]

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
        return {"layer": layer, "checks": [dataclasses.asdict(s) for s in specs]}

    _submit("dq", args, as_of=as_of, run_id=run_id, kind="dq", flex=flex)


@submit_app.command("check")
def submit_check(
    run_id: Annotated[str | None, typer.Option(help="Default: <UTC time>-check-<4 hex>.")] = None,
    flex: Flex = False,
) -> None:
    """Check the lake's conditional writes on EMR Serverless, which publishing relies on
    (ADR-0061). It writes only under state/checks/<run id>/ and deletes that."""
    _submit("check", lambda config: {}, as_of=None, run_id=run_id, kind="check", flex=flex)


def _submit(
    job: str,
    args: Callable[[PipelineConfig], Mapping[str, Any]],
    *,
    as_of: str | None,
    run_id: str | None,
    kind: str,
    hashes: bool = False,
    flex: bool = False,
) -> None:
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
    started = datetime.now(UTC)
    spec = JobSpec(
        job=job,
        run_id=run_id or f"{started:%Y%m%dT%H%M%SZ}-{kind}-{secrets.token_hex(2)}",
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
    if result.state != "SUCCESS":
        raise typer.Exit(code=1)


@cloud_app.command("upload")
def upload(
    lake: Annotated[Path, typer.Option(help="The local lake to copy from.")] = Path("data/lake"),
    dry_run: Annotated[bool, typer.Option(help="Say what would be sent; send nothing.")] = False,
    replace: Annotated[
        bool, typer.Option(help="Overwrite objects that differ from the local files.")
    ] = False,
) -> None:
    """Copy a local lake's bronze/, _runs/ and state/ats_watermarks/ to the lake bucket, skipping
    what is already there (ADR-0060). Standard S3 requests: well under a cent for a dev lake."""
    from hirestream.cloud import upload as uploads
    from hirestream.cloud.aws import CloudError

    session, deployment = _connect()
    s3 = session.client("s3")
    try:
        found = uploads.plan(s3, deployment.lake_bucket, lake)
    except CloudError as exc:
        _fail(f"cloud upload: {exc}")
    files = len(found.new) + len(found.different)
    typer.echo(
        f"cloud upload: {lake} to s3://{deployment.lake_bucket}: {len(found.new):,} new, "
        f"{len(found.different):,} different, {found.same:,} already there; "
        f"{files:,} file{'' if files == 1 else 's'}, {found.bytes_to_send / 2**20:,.1f} MiB to send"
    )
    if dry_run:
        for key, _ in [*found.new, *found.different][:20]:
            typer.echo(f"would send {key}")
        return
    try:
        sent = uploads.upload(s3, deployment.lake_bucket, found, replace=replace, echo=typer.echo)
    except CloudError as exc:
        _fail(f"cloud upload: {exc}")
    typer.echo(f"cloud upload: sent {sent:,} file{'' if sent == 1 else 's'}")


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
