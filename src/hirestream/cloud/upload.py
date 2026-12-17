"""Copy what a local lake landed into the lake bucket (ADR-0060, ADR-0003 G4).

The generator, the ATS extract and the HRIS export land on the laptop, as they do locally; the
Spark jobs on EMR read them from S3. What is copied: `bronze/`, the generator's run records in
`_runs/` (gold reads the window from them), and the ATS extract's commit records in
`state/ats_watermarks/`, last, since a record commits the bronze files it names (ADR-0021).

Nothing is read back. The bucket refuses bronze reads to anyone but the pipeline's roles, the
admin user included, and that refusal covers HEAD requests. So an object already there is
recognized by listing: an object put in one part under SSE-S3 has its MD5 as its ETag. Each file
goes up in one PUT, which keeps that true. An object that differs from the local file is
refused, not replaced, unless asked: bronze is append-only.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Final

from botocore.exceptions import BotoCoreError, ClientError

from hirestream.cloud.aws import CloudError

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

PREFIXES: Final = ("bronze/", "_runs/", "state/ats_watermarks/")  # in upload order
MAX_PUT_BYTES: Final = 5 * 2**30  # one PUT's limit; past it S3's ETag is no longer an MD5


@dataclass
class Plan:
    new: list[tuple[str, Path]] = field(default_factory=list)
    different: list[tuple[str, Path]] = field(default_factory=list)
    same: int = 0

    @property
    def bytes_to_send(self) -> int:
        return sum(path.stat().st_size for _, path in [*self.new, *self.different])


def plan(s3: S3Client, bucket: str, lake: Path) -> Plan:
    """What `upload` would send. Hidden files (Hadoop's `.crc` checksums, temp files) stay."""
    if not lake.is_dir():
        raise CloudError(f"no lake at {lake}")
    found = Plan()
    for prefix in PREFIXES:
        remote = _etags(s3, bucket, prefix)
        root = lake / prefix
        files = sorted(p for p in root.rglob("*") if p.is_file()) if root.is_dir() else []
        for path in files:
            if any(part.startswith(".") for part in path.relative_to(lake).parts):
                continue
            if path.stat().st_size > MAX_PUT_BYTES:
                raise CloudError(f"{path} is over 5 GiB, more than one PUT takes")
            key = path.relative_to(lake).as_posix()
            if key not in remote:
                found.new.append((key, path))
            elif remote[key] == _md5(path):
                found.same += 1
            else:
                found.different.append((key, path))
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
    for prefix in PREFIXES:
        for key, path in [*found.new, *found.different]:
            if not key.startswith(prefix):
                continue
            try:
                s3.put_object(Bucket=bucket, Key=key, Body=path.read_bytes())
            except (ClientError, BotoCoreError) as exc:
                raise CloudError(f"cannot upload {key}: {exc}; sent {sent} before it") from exc
            sent += 1
        echo(f"{prefix}: done")
    return sent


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
