"""Stream sinks: Firehose-style files in bronze, or Kinesis (SPEC §6.9, §8, ADR-0012, ADR-0013).

`FileSink` buckets lines by arrival hour (UTC), the way Firehose buckets by arrival:
`bronze/<source>/yyyy=YYYY/mm=MM/dd=DD/hh=HH/part-<n>-<uuid>.jsonl.gz`, rolling every
`stream_file_max_events` lines. A line that turns up for an hour already written goes into a new
part in that hour's folder, like a late Firehose object. Names come from a hash of the seed and the
part, and gzip carries no timestamp, so the same seed writes the same bytes to the same paths. Each
file's mtime is set to its latest arrival: deterministic, and a per-object arrival time for silver,
like an S3 object's `LastModified`.
"""

from __future__ import annotations

import gzip
import hashlib
import os
import random
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from hirestream.generator.chaos import HOUR_MS, Delivery
from hirestream.generator.errors import StreamDeliveryError
from hirestream.generator.manifest import FileEntry, replayed_entry

if TYPE_CHECKING:  # boto3-stubs is a dev dependency
    from mypy_boto3_kinesis.type_defs import (
        PutRecordsOutputTypeDef,
        PutRecordsRequestEntryTypeDef,
    )

BRONZE = Path("bronze")
SOURCE_DIRS = {"scheduling-service": "scheduling", "jobboard-web": "jobboard"}
STREAM_PREFIXES: tuple[Path, ...] = tuple(BRONZE / name for name in SOURCE_DIRS.values())
GZIP_LEVEL = 1  # 2.5x faster than level 6 for files ~20% larger; streams are most bytes (ADR-0012)


class FileSink:
    def __init__(
        self,
        lake_root: Path,
        max_events: int,
        seed: int,
        *,
        existing: Mapping[str, FileEntry] | None = None,
    ) -> None:
        self.files: list[FileEntry] = []
        self._root = lake_root
        self._max = max_events
        self._seed = seed
        self._parts: Counter[tuple[str, int]] = Counter()  # (source, hour) -> parts written
        # Replaying a run (ADR-0052): each part must already be in the lake, with the same lines.
        self._existing = existing or {}
        self.replaying = existing is not None

    def write(self, deliveries: Sequence[Delivery]) -> None:
        """Write lines, already in arrival order, into their arrival hours' folders."""
        groups: dict[tuple[str, int], list[Delivery]] = {}
        for d in deliveries:
            groups.setdefault((d.source, d.arrival_ms // HOUR_MS), []).append(d)
        for (source, hour), items in groups.items():
            for start in range(0, len(items), self._max):
                self._write_part(source, hour, items[start : start + self._max])

    def close(self) -> None:
        pass  # every part is complete when written

    def _write_part(self, source: str, hour: int, items: Sequence[Delivery]) -> None:
        n = self._parts[(source, hour)]
        self._parts[(source, hour)] += 1
        at = datetime.fromtimestamp(hour * 3600, UTC)
        name = f"part-{n:05d}-{self._uuid(source, hour, n)}.jsonl.gz"
        relative = (
            BRONZE / SOURCE_DIRS[source]
            / f"yyyy={at:%Y}" / f"mm={at:%m}" / f"dd={at:%d}" / f"hh={at:%H}" / name
        )  # fmt: skip
        if self.replaying:
            self.files.append(replayed_entry(self._existing, relative.as_posix(), len(items)))
            return
        data = gzip.compress(
            b"\n".join(d.line for d in items) + b"\n", compresslevel=GZIP_LEVEL, mtime=0
        )
        path = self._root / relative
        path.parent.mkdir(parents=True, exist_ok=True)  # each part is almost always a new hour
        _write_atomic(path, data)
        last_ns = items[-1].arrival_ms * 1_000_000  # lines arrive in order
        os.utime(path, ns=(last_ns, last_ns))
        self.files.append(
            FileEntry(
                path=relative.as_posix(),
                sha256=hashlib.sha256(data).hexdigest(),
                bytes=len(data),
                records=len(items),
            )
        )

    def _uuid(self, source: str, hour: int, n: int) -> str:
        """A UUIDv4-shaped name derived from the seed: no random stream is consumed."""
        digest = hashlib.sha256(f"{self._seed}:{source}:{hour}:{n}".encode()).digest()
        return str(uuid.UUID(bytes=digest[:16], version=4))


def _write_atomic(path: Path, data: bytes) -> None:
    """Write beside the target, then rename: a reader never sees half a part. The temp name is
    fixed (the part name is unique), which spares `mkstemp`'s retries on a slow disk.
    """
    tmp = path.with_name(f".{path.name}.tmp")
    try:
        tmp.write_bytes(data)
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


# AWS limits for PutRecords (Kinesis Data Streams quotas): bytes count data plus partition key.
PUT_RECORDS_MAX_RECORDS = 500
PUT_RECORDS_MAX_BYTES = 5 * 1024 * 1024
RECORD_MAX_BYTES = 1024 * 1024
SHARD_RECORDS_PER_S = 1000  # what one shard takes, or 1 MiB a second if that comes first


class PutRecordsClient(Protocol):
    """The part of a boto3 Kinesis client the sink uses (tests wrap moto's)."""

    def put_records(
        self, *, Records: Sequence[PutRecordsRequestEntryTypeDef], StreamName: str
    ) -> PutRecordsOutputTypeDef: ...


class KinesisSink:
    """`PutRecords` into one stream per source (SPEC §6.9, ADR-0013).

    Lines go out in arrival order, in batches of at most `batch_max` records and 5 MiB. When some
    records in a batch fail (throttling, an internal error), only those are sent again, after an
    exponential backoff with full jitter, up to `max_retries` times; then the sink gives up with a
    `StreamDeliveryError`. The partition key keeps an entity's records on one shard, in order,
    except that a retried record lands after any later record of the same entity that succeeded.

    `records_per_s` paces the batches: a simulated day's lines all go at once, far faster than a
    shard takes them, and backing off from one refusal after another could use up the retries
    (ADR-0065). None sends as fast as the calls return.
    """

    def __init__(
        self,
        client: PutRecordsClient,
        streams: Mapping[str, str],
        *,
        batch_max: int = PUT_RECORDS_MAX_RECORDS,
        max_retries: int = 5,
        base_delay_s: float = 0.1,
        max_delay_s: float = 5.0,
        records_per_s: float | None = None,
        sleep: Callable[[float], None] = time.sleep,
        jitter: random.Random | None = None,
    ) -> None:
        if not 1 <= batch_max <= PUT_RECORDS_MAX_RECORDS:
            raise ValueError(f"batch_max must be 1..{PUT_RECORDS_MAX_RECORDS}, got {batch_max}")
        self.records_sent = 0
        self.records_retried = 0
        self._client = client
        self._streams = dict(streams)  # source -> stream name
        self._batch_max = batch_max
        self._max_retries = max_retries
        self._base, self._cap = base_delay_s, max_delay_s
        self._rate = records_per_s
        self._sleep = sleep
        self._jitter = jitter or random.Random()  # timing only: never touches data

    def write(self, deliveries: Sequence[Delivery]) -> None:
        by_stream: dict[str, list[tuple[PutRecordsRequestEntryTypeDef, int]]] = {}
        for d in deliveries:
            stream = self._streams.get(d.source)
            if stream is None:
                raise ValueError(f"no Kinesis stream configured for {d.source!r}")
            size = len(d.line) + len(d.partition_key.encode())
            if size > RECORD_MAX_BYTES:
                raise ValueError(f"a {d.source} record is over Kinesis's 1 MiB limit")
            record: PutRecordsRequestEntryTypeDef = {
                "Data": d.line,
                "PartitionKey": d.partition_key,
            }
            by_stream.setdefault(stream, []).append((record, size))
        for stream, records in by_stream.items():
            for batch in self._batches(records):
                self._put(stream, batch)
                if self._rate is not None:
                    self._sleep(len(batch) / self._rate)

    def close(self) -> None:
        pass  # every batch is acknowledged when `write` returns

    def _batches(
        self, records: list[tuple[PutRecordsRequestEntryTypeDef, int]]
    ) -> Iterator[list[PutRecordsRequestEntryTypeDef]]:
        batch: list[PutRecordsRequestEntryTypeDef] = []
        size = 0
        for record, n in records:
            if batch and (len(batch) == self._batch_max or size + n > PUT_RECORDS_MAX_BYTES):
                yield batch
                batch, size = [], 0
            batch.append(record)
            size += n
        if batch:
            yield batch

    def _put(self, stream: str, records: list[PutRecordsRequestEntryTypeDef]) -> None:
        pending = records
        for attempt in range(self._max_retries + 1):
            response = self._client.put_records(Records=pending, StreamName=stream)
            results = response["Records"]
            failed = [r for r, res in zip(pending, results, strict=True) if "ErrorCode" in res]
            self.records_sent += len(pending) - len(failed)
            if not failed:
                return
            if attempt == self._max_retries:
                codes = Counter(res["ErrorCode"] for res in results if "ErrorCode" in res)
                raise StreamDeliveryError(
                    f"{len(failed)} of {len(records)} records to {stream} still failing after "
                    f"{self._max_retries} retries: {dict(codes)}"
                )
            self.records_retried += len(failed)
            self._sleep(self._jitter.uniform(0, min(self._cap, self._base * 2**attempt)))
            pending = failed
