"""What one EMR Serverless job runs, resolved on the laptop and read by `hirestream.emr_main`
(ADR-0060). Standard library only: it is read on EMR, where the config's pydantic and PyYAML are
not available. It holds no secret: a job that hashes emails gets the name of the SSM parameter
that holds the salt, never the salt.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from typing import Any, Final

SPEC_VERSION: Final = 1
JOBS: Final = ("silver", "gold", "dq", "check")  # check: the store's writes (ADR-0061)
EMR_DQ_LAYERS: Final = ("silver", "gold", "warehouse")
_REQUIRED: Final[Mapping[str, frozenset[str]]] = {
    "silver": frozenset({"source", "mode", "window_hours"}),
    "gold": frozenset({"tables", "mode", "reprocess_days", "interviewer_soft_cap"}),
    "dq": frozenset({"layer", "checks"}),
    "check": frozenset(),
}


class JobSpecError(ValueError):
    """A job spec this code can't run."""


@dataclass(frozen=True)
class JobSpec:
    job: str
    run_id: str
    as_of: str  # ISO-8601, UTC, ending in Z
    lake_root: str  # s3a://bucket on EMR
    region: str
    shuffle_partitions: int
    args: Mapping[str, Any]
    spark_confs: Mapping[str, str] = field(default_factory=dict)
    pii_salt_parameter: str | None = None  # an SSM parameter's name, never its value
    version: int = SPEC_VERSION

    def __post_init__(self) -> None:
        if self.version != SPEC_VERSION:
            raise JobSpecError(f"job spec version {self.version}; this code reads {SPEC_VERSION}")
        if self.job not in JOBS:
            raise JobSpecError(f"no job {self.job!r}; choose from {JOBS}")
        if missing := sorted(_REQUIRED[self.job] - set(self.args)):
            raise JobSpecError(f"{self.job} job spec lacks {', '.join(missing)}")
        if self.job == "dq" and self.args["layer"] not in EMR_DQ_LAYERS:
            raise JobSpecError(f"no {self.args['layer']} gate; choose from {EMR_DQ_LAYERS}")
        if self.job == "dq" and self.args["layer"] == "warehouse" and "counts" not in self.args:
            # The jobs run outside the warehouse's VPC, so the laptop counts its tables (ADR-0066).
            raise JobSpecError("the warehouse gate's job spec lacks the warehouse's counts")
        if not self.lake_root.startswith(("s3a://", "file:")):  # file: for tests in process
            raise JobSpecError(f"lake root {self.lake_root!r} is not an s3a:// or file: URI")
        if not self.as_of.endswith("Z"):
            raise JobSpecError(f"as_of {self.as_of!r} is not UTC (…Z)")
        if self.shuffle_partitions < 1:
            raise JobSpecError("shuffle_partitions must be positive")

    @property
    def name(self) -> str:
        """The job's name in EMR Serverless and its Spark app name."""
        what = {"silver": "source", "dq": "layer"}.get(self.job)
        return f"{self.job}-{self.args[what]}" if what else self.job

    def to_json(self) -> str:
        return json.dumps(asdict(self), sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_json(cls, text: str) -> JobSpec:
        try:
            raw = json.loads(text)
        except json.JSONDecodeError as exc:
            raise JobSpecError(f"job spec is not JSON: {exc}") from exc
        if not isinstance(raw, dict):
            raise JobSpecError("job spec is not a JSON object")
        try:
            return cls(**raw)
        except TypeError as exc:  # an unknown or missing field
            raise JobSpecError(f"job spec: {exc}") from exc


def entry_script(spec: JobSpec) -> str:
    """The Python file EMR Serverless runs for one job: the spec, and a call to the entry point.
    The package itself comes from `--py-files`."""
    return (
        f"# Written by `hirestream cloud submit` for run {spec.run_id}, job {spec.name}.\n"
        "import sys\n\n"
        "from hirestream.emr_main import main\n\n"
        f"SPEC = {spec.to_json()!r}\n\n"
        'if __name__ == "__main__":\n'
        "    sys.exit(main(SPEC))\n"
    )
