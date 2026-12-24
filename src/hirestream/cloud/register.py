"""The run register of the lake in S3 (ADR-0054, ADR-0064).

`cloud pipeline` starts every step of the cloud's chain from the laptop, so the laptop keeps the
register, with boto3: `state/chain_runs/<generator run>/<run id>.json` in the lake bucket, the
records and the rules of `hirestream.chain_runs`. A record is one PUT with `If-None-Match: *`,
so S3 itself keeps the first one written for a run id (ADR-0061).

The generator run is the local lake's, which `cloud upload` copies from: the first run registers
before anything of it is in the bucket. A bucket that holds another generator run is refused,
since the upload would mix two lakes.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from botocore.exceptions import BotoCoreError, ClientError

from hirestream.chain_runs import REGISTER, RUNS, ChainRun, RegisterError, in_order

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


@dataclass(frozen=True)
class S3Register:
    s3: S3Client
    bucket: str
    local_run: str  # the generator run of the lake this laptop uploads from

    def generator_run(self) -> str:
        prefix = f"{RUNS}/"
        held = {
            found["Prefix"].removeprefix(prefix).rstrip("/")
            for page in self._pages(prefix, Delimiter="/")
            for found in page.get("CommonPrefixes", [])
        }
        if others := sorted(held - {self.local_run}):
            raise RegisterError(
                f"s3://{self.bucket} holds generator run {', '.join(others)}, and the local lake "
                f"{self.local_run}: one bucket holds one lake. Destroy HirestreamLake and deploy "
                "it again, or run from the lake it was uploaded from"
            )
        return self.local_run

    def runs(self, generator: str) -> list[ChainRun]:
        pages = self._pages(self._folder(generator))
        keys = [found["Key"] for page in pages for found in page.get("Contents", [])]
        return in_order(self._read(key) for key in keys)

    def add(self, generator: str, record: ChainRun) -> None:
        key = f"{self._folder(generator)}{record.run_id}.json"
        body = json.dumps(record.to_json(), indent=2) + "\n"
        try:
            self.s3.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=body.encode("utf-8"),
                ContentType="application/json",
                IfNoneMatch="*",
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "PreconditionFailed":
                return  # registered a moment ago: the first record stays, and admit reads it
            raise RegisterError(f"cannot write s3://{self.bucket}/{key}: {exc}") from exc
        except BotoCoreError as exc:
            raise RegisterError(f"cannot write s3://{self.bucket}/{key}: {exc}") from exc

    def _folder(self, generator: str) -> str:
        return "/".join((*REGISTER, generator, ""))

    def _read(self, key: str) -> ChainRun:
        try:
            body = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        except (ClientError, BotoCoreError) as exc:
            raise RegisterError(f"cannot read s3://{self.bucket}/{key}: {exc}") from exc
        return ChainRun.from_json(json.loads(body))

    def _pages(self, prefix: str, **kwargs: Any) -> Iterator[Any]:
        try:
            pages = self.s3.get_paginator("list_objects_v2")
            yield from pages.paginate(Bucket=self.bucket, Prefix=prefix, **kwargs)
        except (ClientError, BotoCoreError) as exc:
            raise RegisterError(f"cannot list s3://{self.bucket}/{prefix}: {exc}") from exc
