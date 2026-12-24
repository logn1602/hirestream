"""The daily chain on AWS (SPEC §2.1, ADR-0064, ADR-0003 G12).

The chain is the local one, `pipeline.steps`, step for step, so the two can't drift apart. Each
step stays a `hirestream` command in a process of its own; only where it works changes:

- **the ATS extract and the HRIS landing check** run on the laptop against the local lake, whose
  sources are there (ADR-0003 G4), and `cloud upload` then copies what landed;
- **silver, the silver and gold gates, and gold** become `cloud submit` jobs on EMR Serverless;
- **the load** becomes `cloud load` into Redshift Serverless.

A day the live tail landed through Kinesis is in bronze under the real hours it arrived in, not
its simulated ones. The tail recorded when it had all arrived, and stream silver lists the hours
before that (ADR-0065).

The warehouse gate, the metrics views and the run's summary don't reach Redshift until T4.6c;
`NOT_YET` names them, and the command says so.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Final

from hirestream import pipeline
from hirestream.generator.manifest import MANIFEST_NAME, read_manifest
from hirestream.jobs import HASHED_SOURCES, iso
from hirestream.pipeline import Mode, PipelineError, Step

LAPTOP: Final = ("ingest-ats", "ingest-hris")
NOT_YET: Final = ("dq-warehouse", "metrics")
STREAM_SILVER: Final = tuple(
    f"silver-{s}" for s in pipeline.SILVER_SOURCES if s not in HASHED_SOURCES
)


def steps(
    day: date,
    mode: Mode,
    run_id: str,
    lake: Path,
    *,
    flex: bool = False,
    arrived_by: datetime | None = None,
) -> list[Step]:
    """The chain for `day` on AWS, landing in the local lake `lake`. `flex` runs every EMR job's
    executors on spare capacity (ADR-0061). `arrived_by` is when the day's stream lines had
    arrived, if they went through Kinesis; a bulk run lists all of bronze and needs none."""
    local = [s for s in pipeline.steps(day, mode, run_id) if s.name not in NOT_YET]
    landing = [s for s in local if s.name in LAPTOP]
    upload = Step("upload", ("cloud", "upload", "--lake", str(lake)), spark=False)
    rest = [Step(s.name, _on_aws(s, flex), spark=False) for s in local if s.name not in LAPTOP]
    if arrived_by is not None and mode == "incremental":
        listing = ("--arrived-by", iso(arrived_by))
        rest = [
            Step(s.name, (*s.args, *listing), spark=False) if s.name in STREAM_SILVER else s
            for s in rest
        ]
    return [*landing, upload, *rest]


def arrived_by(lake: Path, generator_run: str, day: date) -> datetime | None:
    """When `day`'s stream lines had all arrived in the bucket, as the live tail recorded it; None
    when they were uploaded, and so are under their simulated hours."""
    run = read_manifest(lake / pipeline.RUNS / generator_run / MANIFEST_NAME)
    return run.arrived_by.get(day)


def resume(chain: Sequence[Step], name: str) -> list[Step]:
    """The chain from step `name` on: what is left of a run that stopped there."""
    return list(chain[chain.index(pipeline.select(chain, name)) :])


def _on_aws(step: Step, flex: bool) -> tuple[str, ...]:
    """The `hirestream cloud` command that does the step's work. A step with none is an error, so
    one added to the local chain can't quietly run on the laptop in the cloud's."""
    where = ("--flex",) if flex else ()
    match step.args:
        case ("run", "silver" | "gold" as job, *options):
            return ("cloud", "submit", job, *options, *where)
        case ("dq", "run", "--layer", "silver" | "gold" as layer, *options):
            return ("cloud", "submit", "dq", "--layer", layer, *options, *where)
        case ("load", "--target", "postgres", *options):
            return ("cloud", "load", *options)
    raise PipelineError(f"step {step.name} has no cloud command: {step.shown()}")
