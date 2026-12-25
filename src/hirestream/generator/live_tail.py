"""The live tail: the simulation's last days, one at a time, as they happen (SPEC §15, ADR-0052).

A backfill can hold the window's last days back (`--hold-back-days`); the live tail lands them.
It rebuilds the run's state by replaying it from `sim_start` with the same config, seed and
incidents, writing nothing and checking that every file it would write is the one the lake
holds. Then, for each day it lands, it simulates the next one and writes what it produced:

- **Streams:** the lines that arrived before the landed day's end, into bronze, as the backfill
  writes them (the delivery queue is one day behind the simulation, ADR-0012).
- **HRIS:** the simulated day's snapshot file.
- **ATS:** the simulated day's changes in one transaction, with their true times. One day's rows
  span about 37 hours of timestamps, so a row can land older than rows already committed; the
  extract re-reads 24 hours below its watermark, and the tail refuses to commit a day it could
  skip (SPEC §8).

Then it calls `on_landed`, which in Airflow triggers the day's `hirestream_daily` run (ADR-0053),
and records the landed day in the run's manifest. Once the window's last day has landed it writes
the ground truth and the report, and the lake is the one a full backfill writes: the same files,
byte for byte, and the same ats-db rows.

With a `Transport`, Kinesis for the cloud lake (ADR-0065), a landed day's stream lines go there as
well as into this lake's files, and the day is recorded once they have arrived.
"""

from __future__ import annotations

import os
import signal
import socket
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Protocol

from hirestream.generator.ats_sink import (
    CHANGES,
    AtsDay,
    AtsTracker,
    PostgresSink,
    check_overlap,
    payload_digests,
)
from hirestream.generator.calendar import build_calendar
from hirestream.generator.chaos import Delivery
from hirestream.generator.config import GeneratorConfig, config_hash
from hirestream.generator.errors import LiveTailError, ReplayMismatchError
from hirestream.generator.manifest import (
    MANIFEST_NAME,
    RunManifest,
    arrival_day,
    read_manifest,
    write_manifest,
)
from hirestream.generator.run import RUNS_DIR, complete_run, requisition_clock
from hirestream.generator.seeds import SeedPlan
from hirestream.generator.simulation import Simulation
from hirestream.generator.world import build_world

LOCK_NAME = "live-tail.lock"


@dataclass(frozen=True)
class LandedDay:
    day: date
    stream_files: int  # bronze parts written for it
    stream_lines: int
    # The HRIS and the ATS run a day ahead of the streams: landing a day simulates the next one,
    # whose snapshot file (None on a missing day, and at the window's end) and ATS changes are
    # written with it.
    hris_rows: int | None
    ats_rows: int  # rows the ATS committed (inserted or updated)
    seconds: float  # simulating and writing it
    # The days its stream lines arrive on: the day itself, and for the window's last day each
    # later day the lag tail's lines arrive on, which have no simulated day of their own. A daily
    # run for each sees every line (ADR-0053).
    arrival_days: tuple[date, ...]
    arrived_by: datetime | None = None  # with a transport: when its lines had all arrived (UTC)


class Transport(Protocol):
    """Where the stream lines go besides this lake's files: a sink that says when they arrived."""

    def write(self, deliveries: Sequence[Delivery]) -> None: ...
    def close(self) -> None: ...
    def settle(self) -> datetime:
        """Wait until everything written since the last call has arrived in bronze; the time by
        which it had. Raises if it doesn't."""


@dataclass(frozen=True)
class LiveTailResult:
    run_id: str
    replay_s: float  # rebuilding the run's state before the first day
    landed: list[LandedDay]
    landed_through: date
    complete: bool  # the window's last day has landed: ground truth and report written
    ground_truth_path: Path | None


def the_run(lake_root: Path) -> tuple[Path, RunManifest]:
    """The lake's one generator run: its directory and manifest."""
    runs = lake_root / RUNS_DIR
    found = sorted(p.parent for p in runs.glob(f"*/{MANIFEST_NAME}")) if runs.is_dir() else []
    if len(found) != 1:
        held = ", ".join(p.name for p in found) or "none"
        raise LiveTailError(f"the live tail continues the lake's one run, but {runs} holds {held}")
    return found[0], read_manifest(found[0] / MANIFEST_NAME)


def remaining_days(manifest: RunManifest) -> int:
    return (manifest.window.sim_end - manifest.last_landed).days


def run_live_tail(
    config: GeneratorConfig,
    lake_root: Path,
    days: int | None = None,
    *,
    through: date | None = None,
    ats_dsn: str | None,
    seconds_per_day: float,
    on_landed: Callable[[LandedDay], None] | None = None,
    transport: Transport | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> LiveTailResult:
    """Land the next `days` days of the lake's run, or its days up to `through`, one every
    `seconds_per_day` (ADR-0052). Landed through `through` already, it lands nothing: a target
    holds across tries, where a count would land more each time (ADR-0053).

    `on_landed` hears of each day once its files and ATS changes are written, before the manifest
    records it. A tail that stops in between lands the day again when it runs again, and calls
    `on_landed` for it again, so what `on_landed` does must take a second call for a day. The
    same goes for `transport`, which then gets the day's lines a second time: silver keeps one
    of each event (SPEC §9.1).
    """
    if (days is None) == (through is None):
        raise ValueError("give the days to land or the day to land through, not both")
    started, perf_started = clock(), time.perf_counter()
    run_dir, manifest = the_run(lake_root)
    if not (count := _to_land(manifest, days, through)):
        return _nothing_left(manifest)
    _check_continuable(config, manifest, count, ats_dsn)
    sink = PostgresSink(ats_dsn) if ats_dsn and manifest.ats_tables else None
    if sink is not None:
        sink.check()
    with _lock(run_dir):
        # Again, under the lock: a tail that finished since the first read moved it on.
        manifest = read_manifest(run_dir / MANIFEST_NAME)
        if not (count := _to_land(manifest, days, through)):
            return _nothing_left(manifest)
        _check_continuable(config, manifest, count, ats_dsn)
        sim, tracker = _replay(config, manifest, lake_root)
        sim.go_live(transport)
        replay_s = clock() - started
        landed: list[LandedDay] = []
        caught_up = False  # the ats-db checked against the replayed ATS
        truth_path = None
        for n in range(count):
            day_started = clock()
            target = manifest.last_landed + timedelta(days=1)
            files_before, hris_before = len(sim.stream_files.files), len(sim.hris.files)
            if target < manifest.window.sim_end:
                sim.step()  # the day after: its first hours complete the target's streams
                ats = tracker.day()
                check_overlap(ats, _overlap_hours())
                if sink is not None:
                    caught_up = _commit(sink, ats, caught_up)
            else:
                sim.finish()  # the lag tail: lines arriving after the window's end
                ats = None
            arrived = None if transport is None else transport.settle()
            parts = sim.stream_files.files[files_before:]
            new_hris = sim.hris.files[hris_before:]
            day = LandedDay(
                day=target,
                stream_files=len(parts),
                stream_lines=sum(p.records or 0 for p in parts),
                hris_rows=new_hris[0].records if new_hris else None,
                ats_rows=ats.total if ats is not None else 0,
                seconds=clock() - day_started,
                arrival_days=_arrival_days(target, [arrival_day(p.path) for p in parts]),
                arrived_by=arrived,
            )
            if on_landed is not None:  # before the record: a day is never recorded unheard
                on_landed(day)
            files = [*sim.hris.files, *sim.stream_files.files]
            manifest = manifest.model_copy(update={"files": files, "landed_through": target})
            if arrived is not None:
                times = {**manifest.arrived_by, target: arrived}
                manifest = manifest.model_copy(update={"arrived_by": times})
            if manifest.complete:
                result = sim.result()
                if sink is not None:  # what a full backfill would have loaded, as it now holds
                    req_clock = requisition_clock(config, manifest.seed)
                    tables = payload_digests(result.ats_snapshot, req_clock)
                    manifest = manifest.model_copy(update={"ats_tables": tables})
                done = complete_run(config, manifest, result, run_dir, perf_started)
                truth_path = done.ground_truth_path
            else:
                write_manifest(manifest, run_dir)
            landed.append(day)
            if n < count - 1:
                sleep(max(0.0, seconds_per_day - (clock() - day_started)))
    return LiveTailResult(
        run_id=manifest.run_id,
        replay_s=replay_s,
        landed=landed,
        landed_through=manifest.last_landed,
        complete=manifest.complete,
        ground_truth_path=truth_path,
    )


def _to_land(manifest: RunManifest, days: int | None, through: date | None) -> int:
    """How many days to land: `days`, or those after the last landed one up to `through`."""
    if through is None:
        assert days is not None
        return days
    end = manifest.window.sim_end
    if through > end:
        raise LiveTailError(
            f"run {manifest.run_id}'s window ends on {end}: the live tail lands nothing past it, "
            f"so not through {through}"
        )
    return max(0, (through - manifest.last_landed).days)


def _nothing_left(manifest: RunManifest) -> LiveTailResult:
    return LiveTailResult(
        run_id=manifest.run_id,
        replay_s=0.0,
        landed=[],
        landed_through=manifest.last_landed,
        complete=manifest.complete,
        ground_truth_path=None,
    )


def _arrival_days(day: date, arrived: list[date]) -> tuple[date, ...]:
    """`day`, then every day up to the last its lines arrived on: one day but for the window's
    last, whose lag tail arrives over the next few. A day without lines between two that have
    some is kept, so the daily runs stay consecutive."""
    last = max([day, *arrived])
    return tuple(day + timedelta(days=i) for i in range((last - day).days + 1))


def _check_continuable(
    config: GeneratorConfig, manifest: RunManifest, days: int, ats_dsn: str | None
) -> None:
    if manifest.complete:
        raise LiveTailError(
            f"run {manifest.run_id} has landed its whole window (to {manifest.window.sim_end}): "
            "generate a backfill with --hold-back-days for the live tail to continue"
        )
    left = remaining_days(manifest)
    if not 1 <= days <= left:
        raise LiveTailError(
            f"run {manifest.run_id} has landed through {manifest.last_landed}, so 1 to {left} "
            f"days are left to land, not {days}"
        )
    if config.preset != manifest.preset or config_hash(config) != manifest.config_hash:
        raise LiveTailError(
            f"run {manifest.run_id} was generated from preset {manifest.preset} with config "
            f"{manifest.config_hash[:12]}; this config is {config.preset} "
            f"{config_hash(config)[:12]}, which would simulate something else"
        )
    if manifest.ats_tables and not ats_dsn:
        raise LiveTailError(
            f"run {manifest.run_id} loaded the ats-db, so its live tail writes there too: set "
            "the ATS_DB_* keys in .env (or HIRESTREAM_ATS_DSN) and run with --env-file .env"
        )


def _replay(
    config: GeneratorConfig, manifest: RunManifest, lake_root: Path
) -> tuple[Simulation, AtsTracker]:
    """Rebuild the run's state up to its last simulated day (the day after the last landed
    one), writing nothing, and check that it reproduced every file the run wrote."""
    calendar = build_calendar(config, manifest.incidents)
    if calendar != manifest.calendar:
        raise ReplayMismatchError(f"run {manifest.run_id}'s calendar differs from this config's")
    plan = SeedPlan(manifest.seed)
    world = build_world(config, plan)
    sim = Simulation(
        config, plan, calendar, world, lake_root, existing={f.path: f for f in manifest.files}
    )
    last = manifest.last_landed + timedelta(days=1)
    while sim.day <= last:
        sim.step()
    replayed = [*sim.hris.files, *sim.stream_files.files]
    if replayed != manifest.files:
        missing = {f.path for f in manifest.files} - {f.path for f in replayed}
        raise ReplayMismatchError(
            f"replaying run {manifest.run_id} to {last} reproduced {len(replayed)} of its "
            f"{len(manifest.files)} files (not reproduced: {sorted(missing)[:3]})"
        )
    clock = requisition_clock(config, manifest.seed)
    return sim, AtsTracker(sim.ats, sim.candidates, sim.requisitions, clock)


def _commit(sink: PostgresSink, day: AtsDay, caught_up: bool) -> bool:
    """Commit the day's ATS changes. Before the first, check the ats-db holds the replayed ATS:
    as it stood before the day, or with the day already in it, committed by a tail that stopped
    before recording the day in the manifest, which isn't committed twice. Stage change ids run
    from 1 without gaps, so the largest is their count."""
    if not caught_up:
        found = sink.counts()
        held = {table: found[table] for table in day.counts}
        if held == day.counts and found["max_change_id"] == day.counts[CHANGES]:
            return True
        if held != day.counts_before or found["max_change_id"] != day.counts_before[CHANGES]:
            raise ReplayMismatchError(
                f"the ats-db holds {held} (largest change_id {found['max_change_id']}), but the "
                f"replayed run has {day.counts_before}: another run or generator version wrote it"
            )
    sink.commit_day(day)
    return True


def _overlap_hours() -> int:
    from hirestream.transforms.common.ats import OVERLAP_HOURS

    return OVERLAP_HOURS


@contextmanager
def exit_on_sigterm() -> Iterator[None]:
    """Turn SIGTERM, how Airflow stops a task, into `SystemExit`, as Ctrl-C does: the lock file
    is removed and an open ATS transaction rolls back. Main thread only."""

    def stop(signum: int, frame: object) -> None:
        raise SystemExit(128 + signum)

    previous = signal.signal(signal.SIGTERM, stop)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


class _lock:
    """One live tail per run: a lock file beside the manifest, holding the tail's process id and
    host, removed on exit. A lock whose process is gone from this host was left by a tail killed
    outright (an OOM kill, a restarted container) and is taken over (ADR-0053). One from another
    host, a container that was recreated or the laptop beside a container, can't be judged from
    here: it stays until a person removes it."""

    def __init__(self, run_dir: Path) -> None:
        self._path = run_dir / LOCK_NAME

    def __enter__(self) -> None:
        held = ""
        for _ in range(2):
            try:
                fd = os.open(self._path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                if not held and (held := _left_behind(self._path)):
                    self._path.unlink(missing_ok=True)
                    continue
                raise LiveTailError(
                    f"{self._path} exists, held by {_holder(self._path)}: another live tail is "
                    "running on this run, or one was killed on another host; remove the file if "
                    "none is running"
                ) from None
            with os.fdopen(fd, "w") as fh:
                fh.write(f"{os.getpid()} {socket.gethostname()}\n")
            return

    def __exit__(self, *exc: object) -> None:
        self._path.unlink(missing_ok=True)


def _holder(path: Path) -> str:
    try:
        pid, host = path.read_text().split()
    except (OSError, ValueError):
        return "an unknown process"
    return f"process {pid} on {host}"


def _left_behind(path: Path) -> str:
    """The lock's content if it names a process of this host that has ended, else ''."""
    try:
        content = path.read_text()
        pid, host = content.split()
        alive = host != socket.gethostname() or _alive(int(pid))
    except (OSError, ValueError):  # gone meanwhile, or written by an older tail: not judged
        return ""
    return "" if alive else content


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # another user's process
        return True
    return True
