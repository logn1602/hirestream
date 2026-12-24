"""The daily chain's run register (ADR-0054): which runs of the chain have started on the lake's
generator run, so that no run writes after a later one has.

T3.6's drill found that a rerun under the same run id is safe for the latest run only. Once a
later run has rebuilt ATS silver, a whole-run clear of an earlier run finds no record of itself
in ATS silver's live version, so it rebuilds the tables, publishes the rebuild under its own
name, and only then fails on its touched file (ADR-0046's consequences). So every step of the
chain is admitted here before it runs (`run pipeline`, or one `--step` of it as an Airflow task
runs it), and a run's summary is checked before it publishes:

- **A run that is already registered** may run again only while it is the latest, with no run
  registered after it: a retry or a clear of the latest run, the rerun ADR-0046 made safe.
- **A new run** may start only for the latest day or a later one. The latest day again under a
  new run id reads what has landed since (RUNBOOK, Drills); an earlier day would publish older
  data over newer.
- **A run id names one day:** the same id for another day is refused.

A refused step writes nothing: the check only reads the register, and the step's process never
starts. An admitted run is recorded once, before its first step runs, in
`state/chain_runs/<generator run>/<run id>.json`. The register is per generator run because
`generate backfill --overwrite` replaces the generated data and leaves `state/` alone, so a
regenerated lake starts with no runs. A run's place is the time it registered: the runs of a
lake start one after another (`max_active_runs=1`), and a new run's day is never before the
latest, so that order is also the order of their days.

The rules are the same for both lakes; a `Register` is where the records are kept.
`LocalRegister` keeps a local lake's as plain files, with no Spark: admitting a step must not
start a JVM. The lake in S3 has `hirestream.cloud.register`'s, with conditional writes (ADR-0064).
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Final, Protocol

REGISTER: Final = ("state", "chain_runs")
RUNS: Final = "_runs"  # the generator's run folders (ADR-0015)
RUNBOOK: Final = "docs/RUNBOOK.md#a-refused-run"


class RegisterError(RuntimeError):
    """The register can't be used: it can't be reached, or the lake holds no single generator
    run."""


class RefusedError(RuntimeError):
    """A run the register won't admit; nothing may be written for it."""


@dataclass(frozen=True)
class ChainRun:
    """A run of the chain, as registered when its first step was admitted."""

    run_id: str
    day: date
    mode: str
    registered_at: datetime

    def to_json(self) -> dict[str, str]:
        return {
            "run_id": self.run_id,
            "day": self.day.isoformat(),
            "mode": self.mode,
            "registered_at": self.registered_at.astimezone(UTC).isoformat(),
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> ChainRun:
        return cls(
            run_id=str(data["run_id"]),
            day=date.fromisoformat(data["day"]),
            mode=str(data["mode"]),
            registered_at=datetime.fromisoformat(data["registered_at"]),
        )


@dataclass(frozen=True)
class Admission:
    """A step that may run: its run's record, and whether admitting it wrote that record."""

    generator_run: str
    run: ChainRun
    runs: int  # the runs registered on the generator run, this one included
    registered: bool

    def line(self) -> str:
        how = "registered" if self.registered else "the latest run"
        return (
            f"run register: {self.run.run_id} for {self.run.day}, {how} "
            f"({self.runs} on generator run {self.generator_run})"
        )


@dataclass(frozen=True)
class RefusedAlert:
    """The one alert for a refused run, sent by its summary, which publishes nothing."""

    run_id: str
    day: date
    mode: str
    reason: str

    def text(self) -> str:
        return (
            f"RUN REFUSED {self.run_id} for {self.day} ({self.mode}): {self.reason}; nothing "
            f"was written · {RUNBOOK}"
        )


class Register(Protocol):
    """Where a lake keeps its generator run's registered runs."""

    def generator_run(self) -> str:
        """The lake's generator run, whose runs the register keeps: there must be exactly one."""
        ...

    def runs(self, generator: str) -> list[ChainRun]:
        """The generator run's registered runs, in the order they registered."""
        ...

    def add(self, generator: str, record: ChainRun) -> None:
        """Write the run's record, whole or not at all, unless one is there."""
        ...


@dataclass(frozen=True)
class LocalRegister:
    """A local lake's register: a small JSON file per run."""

    lake: Path

    @classmethod
    def at(cls, lake_root: str) -> LocalRegister:
        """The register of a `file:` lake root."""
        if not lake_root.startswith("file:"):
            raise RegisterError(
                f"the chain's run register needs a local lake, not {lake_root}: `hirestream cloud "
                "pipeline` runs the chain on the lake in S3, from a local lake (ADR-0064)"
            )
        return cls(Path(lake_root.removeprefix("file:")))

    def generator_run(self) -> str:
        folder = self.lake / RUNS
        found = (
            sorted(p.parent.name for p in folder.glob("*/manifest.json")) if folder.is_dir() else []
        )
        if len(found) != 1:
            raise RegisterError(
                f"the chain's run register is kept per generator run, but {folder} holds "
                f"{', '.join(found) or 'none'}"
            )
        return found[0]

    def folder(self, generator: str) -> Path:
        return self.lake.joinpath(*REGISTER, generator)

    def runs(self, generator: str) -> list[ChainRun]:
        return in_order(
            ChainRun.from_json(json.loads(path.read_text(encoding="utf-8")))
            for path in self.folder(generator).glob("*.json")
            if not path.name.startswith(".")
        )

    def add(self, generator: str, record: ChainRun) -> None:
        """The text goes to a hidden temp file that is renamed into place, so a reader sees the
        whole record or none. Only the steps of one run can race to register it, each with the
        same run and day, so the rename may replace the record a sibling wrote a moment before:
        that changes its time by less than a step takes to start, and no other run registers in
        between."""
        path = self.folder(generator) / f"{record.run_id}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            return
        temp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            temp.write_text(json.dumps(record.to_json(), indent=2) + "\n", encoding="utf-8")
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)


def in_order(runs: Iterable[ChainRun]) -> list[ChainRun]:
    """Runs in the order they registered."""
    return sorted(runs, key=lambda r: (r.registered_at, r.run_id))


def check(runs: Sequence[ChainRun], run_id: str, day: date) -> ChainRun | None:
    """The rules alone: the run's record when it may run again, None when it may start, and
    RefusedError otherwise. `runs` are in registration order."""
    mine = next((r for r in runs if r.run_id == run_id), None)
    if mine is not None:
        if mine.day != day:
            raise RefusedError(f"run {run_id} is {mine.day}'s, not {day}'s: a run id names one day")
        later = runs[runs.index(mine) + 1 :]
        if later:
            latest = later[-1]
            more = "" if len(later) == 1 else f" ({len(later)} runs since)"
            raise RefusedError(
                f"run {run_id} ({day}) isn't the latest run: {latest.run_id} ({latest.day}) "
                f"started after it{more}, and a rerun would write over what a later run "
                "published (ADR-0054)"
            )
        return mine
    if runs and (latest_day := max(r.day for r in runs)) > day:
        latest = [r for r in runs if r.day == latest_day][-1]
        raise RefusedError(
            f"{day} is before {latest_day}, which {latest.run_id} ran: a run for an earlier day "
            "would publish older data over newer (ADR-0054)"
        )
    return None


def refusal(exc: RefusedError) -> str:
    """What a refused run's command says: why, and the way forward."""
    return (
        f"refused: {exc}. Nothing was written. The next run reads what has changed; to publish "
        f"sooner, run the latest day again under a new run id ({RUNBOOK})"
    )


def admit(
    register: Register, run_id: str, day: date, mode: str, *, now: datetime | None = None
) -> Admission:
    """Admit a step of the run, registering the run if it is new. Raises RefusedError, having
    written nothing, when the rules refuse it."""
    generator = register.generator_run()
    runs = register.runs(generator)
    mine = check(runs, run_id, day)
    if mine is not None:
        return Admission(generator, mine, len(runs), registered=False)
    record = ChainRun(run_id, day, mode, now or datetime.now(UTC))
    register.add(generator, record)
    runs = register.runs(generator)
    mine = check(runs, run_id, day)  # another step of the run may have registered it first
    assert mine is not None, f"{run_id} isn't in the register it was just written to"
    return Admission(generator, mine, len(runs), registered=mine == record)


def verify(register: Register, run_id: str, day: date) -> None:
    """Raise RefusedError if the register wouldn't admit the run, writing nothing: a run's
    summary publishes only for a run that may still write."""
    check(register.runs(register.generator_run()), run_id, day)
