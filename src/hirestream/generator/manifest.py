"""Run manifest: `<lake>/_runs/<run_id>/manifest.json` (SPEC §6.10).

The manifest records what produced a run (preset, seed, config hash, git commit) and what it
produced (per-file sha256 and counts). Its identity fields (run_id, created_at, git state)
differ between runs by design; `deterministic_view()` is the part two runs with the same
code, preset, and seed must agree on.
"""

from __future__ import annotations

import hashlib
import os
import subprocess
import tempfile
from collections.abc import Mapping
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from hirestream.generator.calendar import CalendarEvent
from hirestream.generator.config import Window
from hirestream.generator.errors import ReplayMismatchError

MANIFEST_NAME = "manifest.json"
_IDENTITY_FIELDS = {"run_id", "created_at", "git_commit", "git_dirty"}
_CHUNK = 1 << 20


class FileEntry(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    path: str  # POSIX path relative to the lake root
    sha256: str
    bytes: int
    records: int | None = None


class TableEntry(BaseModel):
    """A database table the run loaded: row count and sha256 of the exact COPY payload."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    rows: int
    sha256: str


class RunManifest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    manifest_version: Literal[1] = 1
    run_id: str
    created_at: datetime
    preset: str
    seed: int
    incidents: list[str]
    config_hash: str
    git_commit: str | None
    git_dirty: bool | None
    window: Window
    calendar: dict[str, CalendarEvent]
    files: list[FileEntry] = Field(default_factory=list)
    ats_tables: dict[str, TableEntry] = Field(default_factory=dict)  # empty with --skip-ats-db
    ground_truth_sha256: str | None = None  # _runs/<run_id>/ground_truth.json (ADR-0015)
    # The last day whose data has all landed (ADR-0052): sim_end once the run is complete. A
    # backfill holding days back stops earlier and the live tail moves it on. Manifests from
    # before the live tail don't have it; they are complete.
    landed_through: date | None = None
    # The landed days whose stream lines went through Kinesis, each with the time by which Firehose
    # had delivered them all (ADR-0065). Their parts in this lake are the reference copy; in the
    # lake bucket the lines are under the hours they arrived in. Empty but for a cloud live tail.
    arrived_by: dict[date, datetime] = Field(default_factory=dict)

    @property
    def last_landed(self) -> date:
        return self.landed_through or self.window.sim_end

    @property
    def complete(self) -> bool:
        return self.last_landed == self.window.sim_end

    def landed_with(self, path: str) -> date:
        """The day whose landing wrote this stream part: the day its lines arrived on, or the
        window's last day for the lag tail, which arrives over the days after it (ADR-0053)."""
        return min(arrival_day(path), self.window.sim_end)

    def deterministic_view(self) -> dict[str, Any]:
        return self.model_dump(mode="json", exclude=_IDENTITY_FIELDS)


def arrival_day(path: str) -> date:
    """The UTC day a stream part's lines arrived on, from its folder (`yyyy=/mm=/dd=`)."""
    found = dict(part.split("=", 1) for part in Path(path).parts if "=" in part)
    return date(int(found["yyyy"]), int(found["mm"]), int(found["dd"]))


def file_entry(path: Path, lake_root: Path, records: int | None = None) -> FileEntry:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(_CHUNK):
            digest.update(chunk)
    return FileEntry(
        path=path.relative_to(lake_root).as_posix(),
        sha256=digest.hexdigest(),
        bytes=path.stat().st_size,
        records=records,
    )


def replayed_entry(existing: Mapping[str, FileEntry], path: str, records: int) -> FileEntry:
    """The run's own entry for a file a replay would write (ADR-0052), if the run has that file
    with the same number of records; a replay that disagrees means someone else wrote the lake."""
    entry = existing.get(path)
    if entry is None or entry.records != records:
        found = "has no such file" if entry is None else f"has {entry.records} records in it"
        raise ReplayMismatchError(
            f"replaying the run gives {path} with {records} records, but the run's manifest "
            f"{found}: another config, seed or generator version wrote this lake"
        )
    return entry


def git_state(cwd: Path | None = None) -> tuple[str | None, bool | None]:
    """(commit, dirty) of the working tree, or (None, None) outside a git checkout."""
    try:
        commit = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=cwd, capture_output=True, text=True, check=True
        ).stdout.strip()
        status = subprocess.run(
            ["git", "status", "--porcelain"], cwd=cwd, capture_output=True, text=True, check=True
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return None, None
    return commit, bool(status.strip())


def write_manifest(manifest: RunManifest, run_dir: Path) -> Path:
    """Write atomically: a crash never leaves a half-written manifest behind."""
    target = run_dir / MANIFEST_NAME
    write_atomic(target, (manifest.model_dump_json(indent=2) + "\n").encode())
    return target


def write_atomic(path: Path, data: bytes) -> None:
    """Write beside the target, then rename: a crash never leaves half a file behind."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.stem}-", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def read_manifest(path: Path) -> RunManifest:
    return RunManifest.model_validate_json(path.read_text())
