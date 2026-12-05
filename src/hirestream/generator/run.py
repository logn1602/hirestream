"""Generator entry point shared by the CLI and (later) Airflow."""

from __future__ import annotations

import shutil
import tempfile
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from hirestream.generator import calibration, ground_truth, report
from hirestream.generator.ats_sink import PostgresSink, RequisitionClock
from hirestream.generator.calendar import build_calendar
from hirestream.generator.calibration import Check
from hirestream.generator.config import GeneratorConfig, config_hash
from hirestream.generator.errors import OutputExistsError
from hirestream.generator.hris import HRIS_PREFIX
from hirestream.generator.manifest import RunManifest, git_state, write_manifest
from hirestream.generator.seeds import SeedPlan
from hirestream.generator.simulation import Simulation, SimulationResult
from hirestream.generator.sinks import STREAM_PREFIXES
from hirestream.generator.world import build_world

RUNS_DIR = "_runs"
# What a backfill owns: replaced as a whole, never mixed across runs (ADR-0005 §7). The run
# folders too: a manifest and ground truth describe the data they came with, and gold reads the
# window from the lake's one run (ADR-0025, ADR-0037).
GENERATED_PREFIXES: tuple[Path, ...] = (HRIS_PREFIX, *STREAM_PREFIXES, Path(RUNS_DIR))


@dataclass(frozen=True)
class GeneratedRun:
    manifest: RunManifest
    manifest_path: Path
    world_summary: str  # the world on sim_start; the simulation advances it in place
    simulation: SimulationResult


@dataclass(frozen=True)
class BackfillResult(GeneratedRun):
    """The whole window, landed."""

    ground_truth_path: Path
    report_path: Path  # generation_report.md, not hashed: it records runtime and memory
    checks: list[Check]  # calibration against `calibration_targets`; a miss is a warning


@dataclass(frozen=True)
class HeldBackResult(GeneratedRun):
    """The window but its last days, which the live tail lands (ADR-0052): no ground truth,
    report or calibration until it lands the last."""


@dataclass(frozen=True)
class SeedChecks:
    seed: int
    checks: list[Check]
    runtime_s: float


def make_run_id(preset: str, seed: int, now: datetime | None = None) -> str:
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{preset}-s{seed}"


def held_back_until(config: GeneratorConfig, hold_back_days: int) -> date:
    """The last day a backfill holding `hold_back_days` back lands (ADR-0052): the live tail
    plays the rest of the window. At least one day must land, and at least one be held."""
    window = config.window
    if not 1 <= hold_back_days <= window.n_days - 1:
        raise ValueError(
            f"hold back 1 to {window.n_days - 1} days of the {window.n_days}-day window, "
            f"not {hold_back_days}"
        )
    return window.sim_end - timedelta(days=hold_back_days)


def run_backfill(
    config: GeneratorConfig,
    lake_root: Path,
    *,
    seed: int | None = None,
    incidents: Sequence[str] = (),
    run_id: str | None = None,
    overwrite: bool = False,
    ats_dsn: str | None = None,
) -> BackfillResult:
    """Resolve the run, simulate the window, load the ATS (unless `ats_dsn` is None), and write
    the ground truth, the manifest and the report. Every check that can refuse runs before
    anything is deleted or simulated."""
    started = time.perf_counter()
    run = _generate(
        config, lake_root, seed=seed, incidents=incidents, run_id=run_id, overwrite=overwrite,
        ats_dsn=ats_dsn, held_back_to=None,
    )  # fmt: skip
    done = complete_run(config, run.manifest, run.simulation, run.run_dir, started)
    return BackfillResult(
        done.manifest, done.manifest_path, run.world_summary, run.simulation,
        done.ground_truth_path, done.report_path, done.checks,
    )  # fmt: skip


def hold_back_backfill(
    config: GeneratorConfig,
    lake_root: Path,
    hold_back_days: int,
    *,
    seed: int | None = None,
    incidents: Sequence[str] = (),
    run_id: str | None = None,
    overwrite: bool = False,
    ats_dsn: str | None = None,
) -> HeldBackResult:
    """A backfill that lands only up to `hold_back_days` before `sim_end`, for the live tail to
    land the rest (ADR-0052). The day after the last landed one is simulated too, since its
    first hours complete the streams' last day, but its own stream lines wait in the delivery
    queue, unwritten; its HRIS file and ATS changes are written. The ground truth and the report
    wait for the window to be complete."""
    landed = held_back_until(config, hold_back_days)
    run = _generate(
        config, lake_root, seed=seed, incidents=incidents, run_id=run_id, overwrite=overwrite,
        ats_dsn=ats_dsn, held_back_to=landed,
    )  # fmt: skip
    path = write_manifest(run.manifest, run.run_dir)
    return HeldBackResult(run.manifest, path, run.world_summary, run.simulation)


@dataclass(frozen=True)
class _Generated:
    manifest: RunManifest  # not written yet
    run_dir: Path
    world_summary: str
    simulation: SimulationResult


def _generate(
    config: GeneratorConfig,
    lake_root: Path,
    *,
    seed: int | None,
    incidents: Sequence[str],
    run_id: str | None,
    overwrite: bool,
    ats_dsn: str | None,
    held_back_to: date | None,
) -> _Generated:
    """Simulate the window, or up to the day after `held_back_to`, and load the ATS."""
    seed = config.meta.seed if seed is None else seed
    incidents = sorted(set(incidents))
    calendar = build_calendar(config, incidents)
    plan = SeedPlan(seed)
    world = build_world(config, plan)  # before touching the lake: a bad config changes nothing
    world_summary = world.summary()
    sink = PostgresSink(ats_dsn) if ats_dsn else None
    if sink is not None:
        sink.check()
        sink.ensure_writable(overwrite)
    _prepare_outputs(lake_root, overwrite)
    now = datetime.now(UTC)
    run_id = run_id or make_run_id(config.preset, seed, now)
    commit, dirty = git_state()

    sim = Simulation(config, plan, calendar, world, lake_root)
    if held_back_to is None:
        while sim.day <= config.window.sim_end:
            sim.step()
        sim.finish()
    else:
        while sim.day <= held_back_to + timedelta(days=1):
            sim.step()
    result = sim.result()
    ats_tables = {}
    if sink is not None:
        ats_tables = sink.load(result.ats_snapshot, requisition_clock(config, seed), overwrite)
    manifest = RunManifest(
        run_id=run_id,
        created_at=now,
        preset=config.preset,
        seed=seed,
        incidents=incidents,
        config_hash=config_hash(config),
        git_commit=commit,
        git_dirty=dirty,
        window=config.window,
        calendar=calendar,
        files=[*result.files, *result.stream_files],
        ats_tables=ats_tables,
        landed_through=held_back_to or config.window.sim_end,
    )
    return _Generated(manifest, lake_root / RUNS_DIR / run_id, world_summary, result)


@dataclass(frozen=True)
class CompletedRun:
    manifest: RunManifest
    manifest_path: Path
    ground_truth_path: Path
    report_path: Path
    checks: list[Check]


def complete_run(
    config: GeneratorConfig,
    manifest: RunManifest,
    result: SimulationResult,
    run_dir: Path,
    started: float,
) -> CompletedRun:
    """The whole window has landed: write the ground truth, the manifest that names it, and
    the report, with calibration measured against the truth."""
    truth = ground_truth.build(config, result)
    truth_path, truth_sha = ground_truth.write(truth, run_dir)
    manifest = manifest.model_copy(update={"ground_truth_sha256": truth_sha})
    path = write_manifest(manifest, run_dir)
    checks = calibration.measure(config, result, truth["hidden_truths"])
    text = report.render(
        manifest,
        result,
        truth,
        checks,
        runtime_s=time.perf_counter() - started,
        peak_rss=report.peak_rss_bytes(),
    )
    report_path = report.write(text, run_dir)
    return CompletedRun(manifest, path, truth_path, report_path, checks)


def requisition_clock(config: GeneratorConfig, seed: int) -> RequisitionClock:
    zones = {loc.city: ZoneInfo(loc.tz) for loc in config.org_model.locations}
    return RequisitionClock(seed, zones, config.scheduling.business_hours_local)


def run_calibration(
    config: GeneratorConfig,
    seeds: Sequence[int],
    *,
    scratch: Path | None = None,
    on_seed: Callable[[SeedChecks], None] | None = None,
) -> list[SeedChecks]:
    """Backfill each seed into a throwaway lake (under `scratch`, else the system temp dir) and
    keep only its calibration checks (ADR-0016). Seeds run one at a time, so a run's memory is
    freed before the next starts. The ATS is never loaded into Postgres."""
    results = []
    for seed in seeds:
        started = time.perf_counter()
        with tempfile.TemporaryDirectory(prefix="calibrate-", dir=scratch) as lake:
            run = run_backfill(config, Path(lake), seed=seed, run_id=f"calibrate-s{seed}")
        result = SeedChecks(seed, run.checks, time.perf_counter() - started)
        if on_seed is not None:
            on_seed(result)
        results.append(result)
    return results


def _prepare_outputs(lake_root: Path, overwrite: bool) -> None:
    occupied = [
        lake_root / prefix
        for prefix in GENERATED_PREFIXES
        if (lake_root / prefix).is_dir() and any((lake_root / prefix).iterdir())
    ]
    if occupied and not overwrite:
        where = ", ".join(str(path) for path in occupied)
        raise OutputExistsError(f"{where} already holds generated data; pass --overwrite")
    for path in occupied:
        shutil.rmtree(path)
