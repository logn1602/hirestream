"""Pipeline configuration: `config/pipeline/{local,cloud}.yaml` plus overrides (SPEC §5).

`HIRESTREAM_ENV` picks the file, and `HIRESTREAM_LAKE_ROOT` replaces its lake root. These are
the only switches between modes (ADR-0003). This module runs on the CLI side (pydantic), and it
hands Spark code plain values: `SparkSettings` and `LakePaths`.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, get_args

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PositiveInt,
    StrictBool,
    StrictStr,
    ValidationError,
    model_validator,
)

from hirestream.transforms.common.lake import LakePaths
from hirestream.transforms.common.pii import PiiKey, PiiKeyError
from hirestream.transforms.common.session import SparkSettings

if TYPE_CHECKING:
    from hirestream.dq.spec import CheckSpec

Environment = Literal["local", "cloud"]
ENVIRONMENTS: tuple[str, ...] = get_args(Environment)
DEFAULT_CONFIG_DIR = Path("config/pipeline")
PII_SALT_ENV = "HIRESTREAM_PII_SALT"
NEW_SALT = 'python -c "import secrets; print(secrets.token_hex(32))"'


class PipelineConfigError(ValueError):
    """The pipeline configuration is missing, malformed, or inconsistent."""


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class SparkConfig(_Strict):
    master: str = "local[*]"
    shuffle_partitions: PositiveInt = 8
    driver_memory: str | None = None
    ui_enabled: bool = False
    conf: dict[str, str] = Field(default_factory=dict)


class EmrConfig(_Strict):
    """What a job asks EMR Serverless for (ADR-0060): COST.md's job, a 2-vCPU driver and two
    4-vCPU executors, 10 vCPU and, with EMR's memory overhead, 40 GB, inside the application's
    cap of 16 vCPU and 64 GB (ADR-0059)."""

    driver_cores: PositiveInt = 2
    driver_memory: StrictStr = "7g"
    executor_cores: PositiveInt = 4
    executor_memory: StrictStr = "14g"
    max_executors: PositiveInt = 2
    timeout_minutes: PositiveInt = 60  # EMR cancels a run that takes longer


class PipelineConfig(_Strict):
    env: Environment
    lake_root: str
    reprocess_days: PositiveInt = 7  # gold's trailing safety net (SPEC §10.5)
    listing_window_hours: PositiveInt = 48  # hour prefixes an incremental silver run lists (§8)
    # Interviews a week above which an interviewer is overloaded (fct_interview, SPEC §10.4); the
    # scheduling service's own soft cap, which a test keeps equal to the generator's.
    interviewer_weekly_soft_cap: PositiveInt = 4
    dq_checks: Path
    spark: SparkConfig = SparkConfig()
    emr: EmrConfig | None = None  # cloud only: how `hirestream cloud submit` sizes a job

    @model_validator(mode="after")
    def _spark_settings_are_valid(self) -> PipelineConfig:
        self.spark_settings()  # e.g. spark.conf may not override a pipeline setting
        LakePaths.from_root(self.lake_root)
        return self

    def spark_settings(self, app_name: str = "hirestream") -> SparkSettings:
        s = self.spark
        return SparkSettings(
            mode="local" if self.env == "local" else "emr",
            app_name=app_name,
            master=s.master,
            shuffle_partitions=s.shuffle_partitions,
            driver_memory=s.driver_memory,
            ui_enabled=s.ui_enabled,
            extra_confs=dict(s.conf),
        )

    def lake_paths(self) -> LakePaths:
        return LakePaths.from_root(self.lake_root)


def load_pipeline_config(
    env: str | None = None,
    *,
    config_dir: Path = DEFAULT_CONFIG_DIR,
    environ: Mapping[str, str] | None = None,
) -> PipelineConfig:
    environ = os.environ if environ is None else environ
    env = env or environ.get("HIRESTREAM_ENV") or "local"
    if env not in ENVIRONMENTS:
        raise PipelineConfigError(f"HIRESTREAM_ENV must be one of {ENVIRONMENTS}, got {env!r}")
    path = config_dir / f"{env}.yaml"
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise PipelineConfigError(f"cannot read {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise PipelineConfigError(f"{path} must be a mapping")
    if "env" in raw:
        raise PipelineConfigError(f"{path} must not set env: the file name and HIRESTREAM_ENV do")
    data: dict[str, Any] = {**raw, "env": env}
    if override := environ.get("HIRESTREAM_LAKE_ROOT"):
        data["lake_root"] = override
    if data.get("lake_root") is None:
        raise PipelineConfigError(f"{path} has no lake_root: set HIRESTREAM_LAKE_ROOT")
    try:
        return PipelineConfig.model_validate(data)
    except ValidationError as exc:
        raise PipelineConfigError(f"{path}: {exc}") from exc


def load_pii_key(environ: Mapping[str, str] | None = None) -> PiiKey:
    """The email-hashing key from `HIRESTREAM_PII_SALT` (SPEC §5.1, ADR-0022). It is a secret, so
    it lives in the environment, not in config files, and no message ever includes it."""
    environ = os.environ if environ is None else environ
    salt = environ.get(PII_SALT_ENV)
    if not salt:
        raise PipelineConfigError(
            f"{PII_SALT_ENV} is not set: generate one with `{NEW_SALT}`, put it in .env, keep a "
            "copy in your password manager, and never change it (RUNBOOK: PII salt)"
        )
    try:
        return PiiKey(salt)
    except PiiKeyError as exc:
        raise PipelineConfigError(f"{PII_SALT_ENV}: {exc}; generate one with `{NEW_SALT}`") from exc


class _Check(_Strict):
    """One entry of `config/dq/checks.yaml` (SPEC §12.1); `CheckSpec` checks its type's params."""

    id: StrictStr
    layer: StrictStr
    table: StrictStr
    type: StrictStr
    params: dict[str, Any] = Field(default_factory=dict)
    severity: StrictStr
    blocking: StrictBool
    description: StrictStr


def load_dq_checks(path: Path) -> tuple[CheckSpec, ...]:
    """The data quality checks declared in `path`, each validated against its type (ADR-0030).
    The YAML is read here, outside the Spark package, which can't import PyYAML (ADR-0018)."""
    from hirestream.dq.spec import CheckSpec, check_catalog  # imports Spark's types

    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise PipelineConfigError(f"cannot read {path}: {exc}") from exc
    if not isinstance(raw, list):
        raise PipelineConfigError(f"{path} must be a list of checks")
    specs = []
    for n, entry in enumerate(raw, start=1):
        name = entry.get("id", f"entry {n}") if isinstance(entry, dict) else f"entry {n}"
        try:
            check = _Check.model_validate(entry)
            specs.append(CheckSpec(**check.model_dump()))
        except ValueError as exc:  # pydantic's ValidationError is a ValueError
            raise PipelineConfigError(f"{path}: {name}: {exc}") from exc
    try:
        check_catalog(specs)
    except ValueError as exc:
        raise PipelineConfigError(f"{path}: {exc}") from exc
    return tuple(specs)
