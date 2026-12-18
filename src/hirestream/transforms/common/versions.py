"""Versioned tables: a build fills a complete version, and a pointer names the live one (ADR-0024).

A source's tables, quarantine and manifest records switch together, so they are versioned
together. Each lives in a folder named after the run that started its version:

    silver/<table>/_v_<run_id>/...
    quarantine/<source>/_v_<run_id>/...
    state/bronze_manifest/<source>/_v_<run_id>/<run_id>.json
    state/current/<source>.json       # the pointer: {"version": <run_id>, "previous": ...}

- **Bulk runs, and every ATS rebuild,** fill a new version and then publish it by replacing the
  pointer. A run that fails before publishing leaves the old version live and whole.
- **Incremental runs** write into the live version, as they always have.
- **After a publish,** the version it replaced is kept for a rollback; any older one goes.
- **The folder name** starts with "_" and has no "=", so Spark and pyarrow both skip it when
  they scan a table's root: reading `silver/<table>/` finds nothing, never every version at once.
  Spark would read an `_v=<run_id>` folder as a partition column. Readers resolve the live
  version (`live_key`) and read that folder itself.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Final, Protocol

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType

from hirestream.transforms.common.lake import Lake, LakePaths, PreconditionFailed

PREFIX: Final = "_v_"


class Pointers(Protocol):
    """What finding a live version reads: a Spark job's `Lake`, or the warehouse load's plain
    view of a local lake, which reads gold without starting Spark (ADR-0032)."""

    @property
    def paths(self) -> LakePaths: ...

    def exists(self, key: str) -> bool: ...

    def read_json(self, key: str) -> Any: ...


class VersionConflictError(RuntimeError):
    """The live version changed while a run built a new one: someone else published."""


class UnversionedTablesError(ValueError):
    """A source's tables were written before versioning (ADR-0024). An incremental run can't
    start a version from them, because it would only hold its own window; a bulk run can."""


@dataclass(frozen=True)
class Version:
    """One version of a source's tables, named after the run that started it."""

    name: str

    def key(self, root: str) -> str:
        """`root`'s folder in this version, e.g. silver/scheduling_events/_v_<run_id>."""
        return f"{root}/{PREFIX}{self.name}"


def pointer_key(lake: Pointers, source: str) -> str:
    return lake.paths.state("current", f"{source}.json")


def live(lake: Pointers, source: str) -> Version | None:
    """The source's live version; None before its first publish."""
    key = pointer_key(lake, source)
    if not lake.exists(key):
        return None
    return Version(str(lake.read_json(key)["version"]))


def live_key(lake: Pointers, source: str, root: str) -> str | None:
    """`root`'s folder in the source's live version, the only place to read it from."""
    current = live(lake, source)
    return None if current is None else current.key(root)


def read_live(lake: Lake, source: str, root: str, schema: StructType) -> DataFrame:
    """A table of the source's live version; empty before the first publish."""
    key = live_key(lake, source, root)
    if key is None:
        return lake.spark.createDataFrame([], schema)
    return lake.read_parquet(key, schema)


def target(
    lake: Lake, roots: Sequence[str], run_id: str, live_version: Version | None, *, new: bool
) -> Version:
    """The version a run writes into: the live one, or, when `new` or before any publish, a
    fresh one named after the run. A fresh version's folders are emptied first, since a crashed
    attempt of the same run may have left them; the live version is never emptied."""
    if not new and live_version is not None:
        return live_version
    version = Version(run_id)
    if version == live_version:
        raise VersionConflictError(f"run {run_id} would rewrite its own live version")
    for root in roots:
        lake.delete_tree(version.key(root))
    return version


def require_versioned(lake: Lake, roots: Sequence[str]) -> None:
    """Refuse when a root holds anything outside a version: tables written before ADR-0024."""
    for root in roots:
        stray = [name for name in lake.children(root) if not name.startswith(PREFIX)]
        if stray:
            raise UnversionedTablesError(
                f"{root} holds {stray[0]!r} outside any version: these tables were written "
                "before versioned tables (ADR-0024); rebuild them with --mode bulk"
            )


def publish(lake: Lake, source: str, version: Version, *, replacing: Version | None) -> None:
    """Make `version` the live one, the commit point of a run that filled a new version.

    Refuses if the live version is no longer `replacing`, the one live when the run started:
    another writer published in between. On S3 the pointer is replaced with `If-Match` on the
    ETag it was read at (`If-None-Match: *` for a source's first), so a writer that publishes
    between this read and this write makes S3 refuse it: a compare-and-swap (ADR-0061). A local
    lake keeps one writer per source (Airflow runs a source's jobs one at a time), and there the
    check and the replace are two steps.
    """
    key = pointer_key(lake, source)
    current = lake.read_json_tagged(key)
    found = None if current is None else Version(str(current.value["version"]))
    if found != replacing:
        raise VersionConflictError(
            f"{source}: the live version is {found.name if found else None!r}, not "
            f"{replacing.name if replacing else None!r} as when this run started; not publishing "
            f"{version.name!r}"
        )
    record = {
        "source": source,
        "version": version.name,
        "previous": None if replacing is None else replacing.name,
    }
    try:
        lake.swap_json(key, record, expected=current)
    except PreconditionFailed as exc:
        raise VersionConflictError(
            f"{source}: another run published while this one did; not publishing "
            f"{version.name!r} ({exc})"
        ) from None


def prune(lake: Lake, roots: Sequence[str], keep: Iterable[Version | None]) -> None:
    """Delete everything under the roots but the kept versions: older versions, folders a
    crashed run left, and tables written before versioning."""
    names = {PREFIX + v.name for v in keep if v is not None}
    for root in roots:
        for name in lake.children(root):
            if name not in names:
                lake.delete_tree(f"{root}/{name}")
