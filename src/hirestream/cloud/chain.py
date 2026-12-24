"""The daily chain on AWS (SPEC §2.1, ADR-0064, ADR-0003 G12).

The chain is the local one, `pipeline.steps`, step for step, so the two can't drift apart. Each
step stays a `hirestream` command in a process of its own; only where it works changes:

- **the ATS extract and the HRIS landing check** run on the laptop against the local lake, whose
  sources are there (ADR-0003 G4), and `cloud upload` then copies what landed;
- **silver, the silver and gold gates, and gold** become `cloud submit` jobs on EMR Serverless;
- **the load** becomes `cloud load` into Redshift Serverless.

The warehouse gate, the metrics views and the run's summary don't reach Redshift until T4.6c;
`NOT_YET` names them, and the command says so.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Final

from hirestream import pipeline
from hirestream.pipeline import Mode, PipelineError, Step

LAPTOP: Final = ("ingest-ats", "ingest-hris")
NOT_YET: Final = ("dq-warehouse", "metrics")


def steps(day: date, mode: Mode, run_id: str, lake: Path, *, flex: bool = False) -> list[Step]:
    """The chain for `day` on AWS, landing in the local lake `lake`. `flex` runs every EMR job's
    executors on spare capacity (ADR-0061)."""
    local = [s for s in pipeline.steps(day, mode, run_id) if s.name not in NOT_YET]
    landing = [s for s in local if s.name in LAPTOP]
    upload = Step("upload", ("cloud", "upload", "--lake", str(lake)), spark=False)
    rest = [Step(s.name, _on_aws(s, flex), spark=False) for s in local if s.name not in LAPTOP]
    return [*landing, upload, *rest]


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
