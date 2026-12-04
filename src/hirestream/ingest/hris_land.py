"""HRIS landing (SPEC §8, ADR-0047): before silver reads a day's export, check that it can.

The generator writes each day's export straight into `bronze/hris/snapshot_date=D/` (SPEC §4),
so landing copies nothing: it checks the file that decides the day, the latest revision filed
under D, which is the one HRIS silver reads (ADR-0023). That file must be

- named as the layout says (`employees_YYYYMMDD.csv.gz`, or `_rN` for a correction);
- non-empty: silver's listing skips an empty file, so an empty correction would silently leave
  the day to the revision it was meant to replace, or to no file at all;
- a gzip stream that reads to its end as UTF-8;
- headed: its first line names the columns a row needs, after the alias map (`mgr_id` is
  `manager_id`), and no column twice. A first line that doesn't is data, or a header silver
  could read no row by.

A failed check exits 1 and the day's chain stops before silver, until a corrected revision lands
(RUNBOOK: HRIS landing). A day with no file passes: one missing day is part of the simulation,
and S-HR-01 warns at the silver gate without blocking (SPEC §12.2). A short file passes too:
counting rows against the day before is S-HR-02's job, behind the gate (T3.6's drill).

No Spark: the files are local, and a day's export is a few megabytes. On S3 (Phase 4) the same
checks read the object instead.
"""

from __future__ import annotations

import gzip
import zlib
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Final

from hirestream.transforms.common.lake import FileInfo, LakePaths
from hirestream.transforms.silver_hris import (
    REQUIRED,
    Header,
    HrisSilverError,
    SnapshotFile,
)

PREFIX: Final = "bronze/hris"


class HrisLandingError(RuntimeError):
    """The file that decides a day can't be read by silver: land a corrected revision."""


@dataclass(frozen=True)
class Landed:
    """The file silver will read for the day: its key, revision, data lines, and the header
    names the alias map renames."""

    key: str
    revision: int
    lines: int
    renamed: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Landing:
    day: date
    folder: str
    file: Landed | None  # None: nothing is filed under the day
    superseded: tuple[str, ...] = ()  # earlier revisions the file replaces


def folder(day: date) -> str:
    return f"{PREFIX}/snapshot_date={day.isoformat()}"


def check(paths: LakePaths, day: date) -> Landing:
    """Check the day's HRIS export; raises HrisLandingError when silver couldn't read it."""
    if not paths.root.startswith("file:"):
        raise HrisLandingError(
            f"HRIS landing reads a local lake, not {paths.root}: on S3 it comes with Phase 4"
        )
    root = Path(paths.root.removeprefix("file:"))
    where = folder(day)
    files = _files(root, where)
    if not files:
        return Landing(day, where, None)
    latest = max(files, key=lambda f: f.revision)
    superseded = tuple(f.info.key for f in files if f is not latest)
    return Landing(day, where, _read(root, latest), superseded)


def _files(root: Path, where: str) -> list[SnapshotFile]:
    """The files filed under the day, parsed, skipping hidden names as silver's listing does."""
    directory = root / where
    if not directory.is_dir():
        return []
    found: list[SnapshotFile] = []
    for path in sorted(directory.iterdir()):
        if path.name.startswith((".", "_")):
            continue
        key = f"{where}/{path.name}"
        if not path.is_file():
            raise HrisLandingError(f"{key}: a folder where the day's files go")
        try:
            found.append(SnapshotFile.parse(FileInfo(key, path.stat().st_size, 0)))
        except HrisSilverError as exc:
            raise HrisLandingError(str(exc)) from exc
    return found


def _read(root: Path, file: SnapshotFile) -> Landed:
    key = file.info.key
    if file.info.size == 0:
        raise HrisLandingError(
            f"{key}: the file is empty, and silver's listing skips an empty file, so the day "
            "would be read from an earlier revision or not at all"
        )
    try:
        with gzip.open(root / key, "rt", encoding="utf-8", newline="") as text:
            first = text.readline()
            lines = sum(1 for _ in text)
    except (OSError, EOFError, zlib.error, UnicodeDecodeError) as exc:
        raise HrisLandingError(
            f"{key}: not a gzip file of UTF-8 text that reads to its end: {exc}"
        ) from exc
    header = Header.parse(first.rstrip("\r\n")) if first.strip() else None
    missing = [c for c in REQUIRED if header is None or c not in header.columns]
    if header is None or missing:
        raise HrisLandingError(
            f"{key}: the first line isn't a header: it doesn't name {', '.join(missing)} "
            "(after the alias map)"
        )
    if (why := header.problem()) is not None:
        raise HrisLandingError(f"{key}: {why}")
    return Landed(key, file.revision, lines, header.renamed)
