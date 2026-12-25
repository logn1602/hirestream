"""Copy what a local lake landed into the lake bucket (ADR-0060, ADR-0003 G4).

The generator, the ATS extract and the HRIS export land on the laptop, as they do locally; the
Spark jobs on EMR read them from S3. What is copied: `bronze/`, the generator's run records in
`_runs/` (gold reads the window from them), and the ATS extract's commit records in
`state/ats_watermarks/`, last, since a record commits the bronze files it names (ADR-0021).

A day the live tail landed through Kinesis is already in the bucket's bronze, put there by
Firehose, so its stream parts stay here (ADR-0065); so does a part the run's manifest doesn't
list, which a tail that stopped before recording its day left behind. The run records are the one
thing a lake rewrites, as the tail lands days: a changed one replaces the bucket's.

With `--gold`, what is copied instead is each gold table's live version, then the pointers that
make them live, last, so a pointer never names a version whose files aren't all there: what
`cloud load` reads to load Redshift from gold built on the laptop (ADR-0062).

Nothing is read back. The bucket refuses bronze reads to anyone but the pipeline's roles, the
admin user included, and that refusal covers HEAD requests. So an object already there is
recognized by listing: an object put in one part under SSE-S3 has its MD5 as its ETag. Each file
goes up in one PUT, which keeps that true, eight at a time within a prefix. An object that
differs from the local file is refused, not replaced, unless asked: bronze is append-only, and a
gold version's files never change under its name.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Final

from botocore.exceptions import BotoCoreError, ClientError

from hirestream.cloud.aws import CloudError
from hirestream.generator.manifest import MANIFEST_NAME, read_manifest
from hirestream.generator.sinks import STREAM_PREFIXES

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

RUN_RECORDS: Final = "_runs/"
PREFIXES: Final = ("bronze/", RUN_RECORDS, "state/ats_watermarks/")  # in upload order
_STREAMS: Final = tuple(f"{prefix.as_posix()}/" for prefix in STREAM_PREFIXES)
GOLD_POINTERS: Final = "state/current/gold/"
Group = tuple[str, list[tuple[str, Path]]]  # a prefix, and the files under it: (key, path)
THREADS: Final = 8  # a dev lake's bronze is about 17,500 small files; boto3 clients are threadsafe
MAX_PUT_BYTES: Final = 5 * 2**30  # one PUT's limit; past it S3's ETag is no longer an MD5


@dataclass
class Plan:
    new: list[tuple[str, Path]] = field(default_factory=list)
    updated: list[tuple[str, Path]] = field(default_factory=list)  # run records that moved on
    different: list[tuple[str, Path]] = field(default_factory=list)
    same: int = 0
    prefixes: list[str] = field(default_factory=list)  # in upload order, none inside another

    @property
    def bytes_to_send(self) -> int:
        return sum(path.stat().st_size for _, path in self.to_send)

    @property
    def to_send(self) -> list[tuple[str, Path]]:
        return [*self.new, *self.updated, *self.different]


def landed(lake: Path) -> list[Group]:
    """What the lake landed, by prefix, in upload order, without the stream parts that stay."""
    stay = staying(lake)
    return [(p, [(k, f) for k, f in _files(lake, p) if k not in stay]) for p in PREFIXES]


def staying(lake: Path) -> set[str]:
    """The stream parts that aren't uploaded: those of days that went through Kinesis, and those
    no run's manifest lists. A lake without a generator run keeps nothing back."""
    runs = [read_manifest(p) for p in sorted((lake / RUN_RECORDS).glob(f"*/{MANIFEST_NAME}"))]
    if not runs:
        return set()
    parts = {key for prefix in _STREAMS for key, _ in _files(lake, prefix)}
    go = {
        entry.path
        for run in runs
        for entry in run.files
        if entry.path.startswith(_STREAMS) and run.landed_with(entry.path) not in run.arrived_by
    }
    return parts - go


def live_gold(lake: Path) -> list[Group]:
    """Each gold table's live version, then the pointers that make them live. A table never
    built has neither."""
    from hirestream.transforms import gold
    from hirestream.transforms.common import versions
    from hirestream.transforms.common.lake import LakePaths
    from hirestream.warehouse.gold_files import LocalLake

    if not lake.is_dir():
        raise CloudError(f"no lake at {lake}")
    local = LocalLake(LakePaths.from_root(lake))
    groups: list[Group] = []
    pointers = []
    for name in gold.TABLES:
        version = versions.live(local, gold.pointer(name))
        if version is None:
            continue
        folder = f"{version.key(local.paths.gold(name))}/"
        groups.append((folder, _files(lake, folder)))
        key = versions.pointer_key(local, gold.pointer(name))
        pointers.append((key, lake / key))
    if not groups:
        raise CloudError(f"no gold table in {lake} has a live version: run `hirestream run gold`")
    return [*groups, (GOLD_POINTERS, pointers)]


def plan(s3: S3Client, bucket: str, lake: Path, groups: Sequence[Group] | None = None) -> Plan:
    """What `upload` would send of `groups`, by default what the lake landed. Hidden files
    (Hadoop's `.crc` checksums, temp files) stay."""
    if not lake.is_dir():
        raise CloudError(f"no lake at {lake}")
    found = Plan()
    for prefix, files in landed(lake) if groups is None else groups:
        remote = _etags(s3, bucket, prefix)
        for key, path in files:
            if path.stat().st_size > MAX_PUT_BYTES:
                raise CloudError(f"{path} is over 5 GiB, more than one PUT takes")
            if key not in remote:
                found.new.append((key, path))
            elif remote[key] == _md5(path):
                found.same += 1
            elif key.startswith(RUN_RECORDS):
                found.updated.append((key, path))
            else:
                found.different.append((key, path))
        found.prefixes.append(prefix)
    return found


def upload(
    s3: S3Client, bucket: str, found: Plan, *, replace: bool, echo: Callable[[str], None]
) -> int:
    """Send the plan's files, in prefix order; the number sent. Refuses, sending nothing, when
    an object differs from its local file, unless `replace`."""
    if found.different and not replace:
        count = len(found.different)
        keys = ", ".join(k for k, _ in found.different[:5])
        more = f", and {count - 5} more" if count > 5 else ""
        raise CloudError(
            f"{count} object{'' if count == 1 else 's'} in s3://{bucket} differ from the local "
            f"lake ({keys}{more}): bronze is append-only, so this is another lake; --replace "
            "overwrites them"
        )
    sent = 0
    for prefix in found.prefixes:  # each prefix finishes before the next starts
        batch = [(key, path) for key, path in found.to_send if key.startswith(prefix)]
        with ThreadPoolExecutor(max_workers=THREADS) as pool:
            futures = {pool.submit(_put, s3, bucket, key, path): key for key, path in batch}
            for future in as_completed(futures):
                try:
                    future.result()
                except (ClientError, BotoCoreError) as exc:
                    for other in futures:
                        other.cancel()
                    key = futures[future]
                    raise CloudError(f"cannot upload {key}: {exc}; sent {sent} before") from exc
                sent += 1
        echo(f"{prefix}: done")
    return sent


def _files(lake: Path, prefix: str) -> list[tuple[str, Path]]:
    root = lake / prefix
    files = sorted(p for p in root.rglob("*") if p.is_file()) if root.is_dir() else []
    return [
        (path.relative_to(lake).as_posix(), path)
        for path in files
        if not any(part.startswith(".") for part in path.relative_to(lake).parts)
    ]


def _put(s3: S3Client, bucket: str, key: str, path: Path) -> None:
    s3.put_object(Bucket=bucket, Key=key, Body=path.read_bytes())


def _etags(s3: S3Client, bucket: str, prefix: str) -> dict[str, str]:
    found = {}
    try:
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            found.update({o["Key"]: o["ETag"].strip('"') for o in page.get("Contents", [])})
    except (ClientError, BotoCoreError) as exc:
        raise CloudError(f"cannot list s3://{bucket}/{prefix}: {exc}") from exc
    return found


def _md5(path: Path) -> str:
    digest = hashlib.md5(usedforsecurity=False)  # S3's ETag, not a security check
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(2**20), b""):
            digest.update(block)
    return digest.hexdigest()
