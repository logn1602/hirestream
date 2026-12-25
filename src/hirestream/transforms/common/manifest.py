"""The bronze manifest: which objects silver has processed, and which are new (SPEC §8, ADR-0019).

Each run commits one record, `state/bronze_manifest/<source>/<run_id>.json`, after its outputs are
written. An object is new until a record lists it. Firehose can deliver an object into an hour
prefix after that hour has passed, so incremental runs look at a trailing window of prefixes and
skip what a record already lists, instead of trusting a prefix to be complete.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any, Final, Literal

from hirestream.transforms.common.lake import FileInfo, Lake

Mode = Literal["incremental", "bulk"]
MODES: Final = ("incremental", "bulk")
_HOUR_KEY = re.compile(
    r"^bronze/(?P<source>[^/]+)/yyyy=(?P<y>[0-9]{4})/mm=(?P<m>[0-9]{2})/dd=(?P<d>[0-9]{2})"
    r"/hh=(?P<h>[0-9]{2})/[^/]+$"
)


class BronzeChangedError(RuntimeError):
    """An object silver already processed has a different size or mtime now. Bronze is
    append-only, so something rewrote it (usually `make generate`): rebuild with --mode bulk."""


@dataclass(frozen=True)
class RunRecord:
    """What a run committed: the objects it processed, its counts, and the partitions it touched."""

    run_id: str
    source: str  # the bronze folder, e.g. "scheduling"
    mode: Mode
    as_of: datetime
    objects: tuple[FileInfo, ...]
    counts: Mapping[str, Any] = field(default_factory=dict)
    touched: tuple[date, ...] = ()

    def to_json(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "source": self.source,
            "mode": self.mode,
            "as_of": self.as_of.astimezone(UTC).isoformat().replace("+00:00", "Z"),
            "objects": [
                {"key": f.key, "size": f.size, "mtime_ms": f.mtime_ms} for f in self.objects
            ],
            "counts": dict(self.counts),
            "touched": [d.isoformat() for d in self.touched],
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> RunRecord:
        return cls(
            run_id=data["run_id"],
            source=data["source"],
            mode=data["mode"],
            as_of=datetime.fromisoformat(data["as_of"].replace("Z", "+00:00")),
            objects=tuple(FileInfo(o["key"], o["size"], o["mtime_ms"]) for o in data["objects"]),
            counts=data["counts"],
            touched=tuple(date.fromisoformat(d) for d in data["touched"]),
        )


def manifest_root(lake: Lake, source: str) -> str:
    """The source's manifest folder; its records live in version folders under it (ADR-0024)."""
    return lake.paths.state("bronze_manifest", source)


def record_key(manifest: str, run_id: str) -> str:
    """A run's record in a manifest folder, a version's (`versions.Version.key`)."""
    return f"{manifest}/{run_id}.json"


def records(lake: Lake, manifest: str) -> list[RunRecord]:
    """Every committed record in a manifest folder, read in one Spark job rather than one call
    per file."""
    files = lake.list_files(manifest)
    if not files:
        return []
    # wholetext as text()'s own argument: text() passes its default (False) over any .option().
    texts = lake.spark.read.text([lake.paths.uri(f.key) for f in files], wholetext=True)
    found = [RunRecord.from_json(json.loads(row.value)) for row in texts.collect()]
    return sorted(found, key=lambda record: record.run_id)


def processed(lake: Lake, manifest: str) -> dict[str, FileInfo]:
    """Every object a record in the manifest folder lists, by key."""
    return {f.key: f for record in records(lake, manifest) for f in record.objects}


def window_hours(until: datetime, hours: int) -> list[datetime]:
    """The hour prefixes an incremental run lists: every whole hour h with
    until - hours <= h < until."""
    if until.tzinfo is None or until.utcoffset() is None:
        raise ValueError(f"the listing's end must be timezone-aware, got {until!r}")
    if hours < 1:
        raise ValueError(f"the listing window must be at least one hour, got {hours}")
    end = until.astimezone(UTC)
    start = end - timedelta(hours=hours)
    first = start.replace(minute=0, second=0, microsecond=0)
    if first < start:
        first += timedelta(hours=1)
    return [
        first + timedelta(hours=n) for n in range(hours + 1) if first + timedelta(hours=n) < end
    ]


def hour_of(key: str, source: str) -> datetime:
    """The UTC hour of a bronze object's prefix; a key outside the layout is an error."""
    match = _HOUR_KEY.match(key)
    if match is None or match["source"] != source:
        raise ValueError(
            f"unexpected bronze key {key!r}: want bronze/{source}/yyyy=/mm=/dd=/hh=/<object>"
        )
    return datetime(int(match["y"]), int(match["m"]), int(match["d"]), int(match["h"]), tzinfo=UTC)


def discover(
    lake: Lake, source: str, *, mode: Mode, until: datetime, window: int, manifest: str
) -> list[FileInfo]:
    """The objects a run should process, sorted by key.

    Bulk lists all of the source's bronze and ignores the manifest, because a bulk run rebuilds
    everything. Incremental lists the day folders around the `window` hours before `until`, keeps
    the objects whose hour prefix falls inside it, and drops those a record in `manifest` (the
    live version's manifest folder) already lists. A prefix is an arrival hour, so `until` is an
    arrival time: the run's as-of, unless what it reads arrived at another time (ADR-0065).
    """
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, got {mode!r}")
    if mode == "bulk":
        listed = lake.list_files(lake.paths.bronze(source))
        for f in listed:
            hour_of(f.key, source)
        return listed
    hours = set(window_hours(until, window))
    days = sorted({f"{lake.paths.bronze(source)}/{h:yyyy=%Y/mm=%m/dd=%d}" for h in hours})
    listed = [f for f in lake.list_files(days) if hour_of(f.key, source) in hours]
    seen = processed(lake, manifest)
    changed = [f.key for f in listed if f.key in seen and seen[f.key] != f]
    if changed:
        raise BronzeChangedError(
            f"{len(changed)} processed bronze object(s) changed since, e.g. {changed[0]!r}: "
            "bronze is append-only; rebuild with --mode bulk"
        )
    return [f for f in listed if f.key not in seen]
