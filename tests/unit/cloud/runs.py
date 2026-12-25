"""A generator run's manifest for the cloud commands' tests: valid, and as small as it can be."""

from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from pathlib import Path

from hirestream.generator.config import Window
from hirestream.generator.manifest import FileEntry, RunManifest, write_manifest


def write_run(
    lake: Path,
    run_id: str,
    *,
    files: Sequence[str] = (),
    landed_through: date = date(2025, 12, 28),
    arrived_by: Mapping[date, datetime] | None = None,
) -> RunManifest:
    """Write `_runs/<run_id>/manifest.json`: a dev window with days held back, listing `files`."""
    run = RunManifest(
        run_id=run_id,
        created_at=datetime(2026, 12, 24, tzinfo=UTC),
        preset="dev",
        seed=1,
        incidents=[],
        config_hash="c",
        git_commit=None,
        git_dirty=None,
        window=Window(sim_start=date(2025, 1, 1), sim_end=date(2025, 12, 31)),
        calendar={},
        files=[FileEntry(path=path, sha256="0", bytes=1) for path in files],
        landed_through=landed_through,
        arrived_by=dict(arrived_by or {}),
    )
    write_manifest(run, lake / "_runs" / run_id)
    return run
