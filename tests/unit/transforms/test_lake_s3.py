"""The lake's conditional writes on S3 (ADR-0061), against a fake of the JVM calls they make.

There is no S3A here (pyspark ships hadoop-client, not hadoop-aws), so `FakeS3` plays what the
code asks of S3A: `createFile`'s builder, whose `must` options become `If-None-Match: *` or
`If-Match: <etag>` on the PUT at close, refused as S3A refuses them, with the Java exception py4j
would raise; and `getFileStatus` with the object's ETag. T4.3d's session checks the real thing.
A local lake keeps its own path, which tests/unit/transforms/test_lake.py covers.
"""

import itertools
from typing import Any

import pytest
from pyspark.sql import SparkSession

from hirestream.jobs import storage_check
from hirestream.transforms.common import lake as lake_module
from hirestream.transforms.common.lake import (
    IF_ABSENT,
    IF_ETAG,
    REFUSED,
    Lake,
    LakePaths,
    PreconditionFailed,
    Tagged,
)
from hirestream.transforms.common.versions import Version, VersionConflictError, live, publish


class JavaError(Exception):
    """What py4j raises for a Java exception: the exception rides on `java_exception`."""

    def __init__(self, java_class: str, message: str = "") -> None:
        super().__init__(message)
        self.java_exception = _Java(java_class, message)


class _Java:
    def __init__(self, name: str, message: str) -> None:
        self._name, self._message = name, message

    def getClass(self) -> "_Java":
        return self

    def getName(self) -> str:
        return self._name

    def getMessage(self) -> str:
        return self._message


class FakeS3:
    """Objects by key, each with an ETag that changes with every PUT."""

    def __init__(self) -> None:
        self.objects: dict[str, tuple[str, str]] = {}
        self.puts: list[dict[str, Any]] = []
        self.fail_next: JavaError | None = None
        self.status_error: JavaError | None = None
        self.ignores_conditions = False  # a store that takes every PUT
        self._etags = (f'"etag-{n}"' for n in itertools.count(1))

    def put(self, key: str, text: str) -> None:
        self.objects[key] = (text, next(self._etags))

    def createFile(self, path: str) -> "Builder":
        return Builder(self, path)

    def exists(self, path: str) -> bool:
        return path in self.objects or any(k.startswith(f"{path}/") for k in self.objects)

    def delete(self, path: str, recursive: bool) -> bool:
        gone = [k for k in self.objects if k == path or k.startswith(f"{path}/")]
        for key in gone:
            del self.objects[key]
        return bool(gone)

    def getClass(self) -> "_Java":
        return _Java("org.apache.hadoop.fs.s3a.S3AFileSystem", "")

    def hasPathCapability(self, path: str, capability: str) -> bool:
        return capability == IF_ABSENT and not self.ignores_conditions

    def getFileStatus(self, path: str) -> "Status":
        if self.status_error is not None:
            raise self.status_error
        if path not in self.objects:
            raise JavaError("java.io.FileNotFoundException", path)
        return Status(self.objects[path][1])


class Status:
    def __init__(self, etag: str) -> None:
        self._etag = etag

    def getEtag(self) -> str:
        return self._etag


class Builder:
    def __init__(self, s3: FakeS3, key: str) -> None:
        self.s3, self.key = s3, key
        self.options: dict[str, Any] = {"overwrite": True}

    def overwrite(self, value: bool) -> "Builder":
        self.options["overwrite"] = value
        return self

    def must(self, key: str, value: Any) -> "Builder":
        self.options[key] = value
        return self

    def build(self) -> "Stream":
        return Stream(self)


class Stream:
    def __init__(self, builder: Builder) -> None:
        self.builder, self.data = builder, bytearray()

    def write(self, data: bytearray) -> None:
        self.data += data

    def close(self) -> None:
        """The PUT: S3 checks its precondition now, as S3A sends it on close."""
        s3, key, options = self.builder.s3, self.builder.key, self.builder.options
        s3.puts.append({"key": key, **options})
        if s3.fail_next is not None:
            error, s3.fail_next = s3.fail_next, None
            raise error
        found = s3.objects.get(key)
        if s3.ignores_conditions:
            found = None
            options = {}
        if options.get(IF_ABSENT) and found is not None:
            raise JavaError(REFUSED, "PreconditionFailed: At least one of the preconditions failed")
        if IF_ETAG in options and (found is None or found[1] != options[IF_ETAG]):
            raise JavaError(REFUSED, "PreconditionFailed: At least one of the preconditions failed")
        s3.put(key, self.data.decode("utf-8"))


@pytest.fixture
def s3() -> FakeS3:
    return FakeS3()


@pytest.fixture
def s3_lake(spark: SparkSession, s3: FakeS3, monkeypatch: pytest.MonkeyPatch) -> Lake:
    lake = Lake(spark, LakePaths.from_root("s3a://hirestream-lake-test"))
    monkeypatch.setattr(lake, "_resolve", lambda key: (s3, key))
    monkeypatch.setattr(lake, "read_text", lambda key: s3.objects[key][0])
    return lake


def test_a_new_state_file_is_one_put_that_s3_refuses_once_the_key_exists(
    s3_lake: Lake, s3: FakeS3
) -> None:
    key = "state/dq_runs/r1.json"
    s3_lake.write_new_json(key, {"a": 1})
    assert s3.puts == [{"key": key, "overwrite": False, IF_ABSENT: True}]  # no temp, no rename
    with pytest.raises(FileExistsError, match=key):
        s3_lake.write_new_json(key, {"a": 2})
    assert s3_lake.read_json(key) == {"a": 1}
    s3_lake.write_once_json(key, {"a": 1})  # the same value again is still a no-op


def test_a_read_carries_the_etag_a_replace_is_conditional_on(s3_lake: Lake, s3: FakeS3) -> None:
    key = "state/current/scheduling.json"
    assert s3_lake.read_json_tagged(key) is None
    s3_lake.swap_json(key, {"version": "v1"}, expected=None)
    first = s3_lake.read_json_tagged(key)
    assert first == Tagged({"version": "v1"}, '"etag-1"')
    s3_lake.swap_json(key, {"version": "v2"}, expected=first)
    assert s3.puts[-1] == {"key": key, "overwrite": True, IF_ETAG: '"etag-1"'}
    with pytest.raises(PreconditionFailed, match=f'{key}: no longer at ETag "etag-1"'):
        s3_lake.swap_json(key, {"version": "v3"}, expected=first)  # read before v2 went in
    with pytest.raises(PreconditionFailed, match=f"{key}: no longer absent"):
        s3_lake.swap_json(key, {"version": "v3"}, expected=None)
    assert s3_lake.read_json(key) == {"version": "v2"}
    with pytest.raises(ValueError, match="needs the ETag"):
        s3_lake.swap_json(key, {"version": "v3"}, expected=Tagged({"version": "v2"}, None))


def test_a_conflicting_conditional_write_counts_as_refused(s3_lake: Lake, s3: FakeS3) -> None:
    s3.fail_next = JavaError(
        "org.apache.hadoop.fs.s3a.AWSBadRequestException",
        "put on state/x.json: ConditionalRequestConflict: A conflicting operation occurred",
    )
    with pytest.raises(FileExistsError):
        s3_lake.write_new_json("state/x.json", {})


def test_other_errors_are_not_mistaken_for_a_refusal_or_an_absence(
    s3_lake: Lake, s3: FakeS3
) -> None:
    denied = JavaError("java.nio.file.AccessDeniedException", "s3a://...: AccessDenied")
    s3.fail_next = denied
    with pytest.raises(JavaError) as raised:
        s3_lake.write_new_json("state/x.json", {})
    assert raised.value is denied
    s3.status_error = denied
    with pytest.raises(JavaError):
        s3_lake.read_json_tagged("state/current/scheduling.json")


def test_publish_is_a_compare_and_swap_on_s3(
    s3_lake: Lake, s3: FakeS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    publish(s3_lake, "scheduling", Version("r1"), replacing=None)
    publish(s3_lake, "scheduling", Version("r2"), replacing=Version("r1"))
    assert live(s3_lake, "scheduling") == Version("r2")
    assert [p.get(IF_ABSENT, False) for p in s3.puts] == [True, False]
    assert s3.puts[1][IF_ETAG] == '"etag-1"'
    with pytest.raises(VersionConflictError, match="the live version is 'r2', not 'r1'"):
        publish(s3_lake, "scheduling", Version("r3"), replacing=Version("r1"))

    # Another run publishes after this one read the pointer and before it writes it: the check
    # passes, and S3 refuses the write.
    reading = s3_lake.read_json_tagged

    def read_then_lose_the_race(key: str) -> Tagged | None:
        seen = reading(key)
        s3.put(key, lake_module._json_text({"source": "scheduling", "version": "r4"}))
        return seen

    monkeypatch.setattr(s3_lake, "read_json_tagged", read_then_lose_the_race)
    with pytest.raises(VersionConflictError, match="another run published while this one did"):
        publish(s3_lake, "scheduling", Version("r5"), replacing=Version("r2"))
    monkeypatch.setattr(s3_lake, "read_json_tagged", reading)
    assert live(s3_lake, "scheduling") == Version("r4")  # the other run's publish stands


def test_the_storage_check_passes_on_a_store_that_honors_conditions(
    s3_lake: Lake, s3: FakeS3
) -> None:
    lines: list[str] = []
    assert storage_check(s3_lake, "check-1", lines.append) == []
    assert lines[0] == (
        "storage check: s3a://hirestream-lake-test; org.apache.hadoop.fs.s3a.S3AFileSystem, "
        "conditional create offered"
    )
    assert [line for line in lines if line.startswith("ok: ")] == [
        "ok: a second create of a key is refused",
        "ok: a replace of what was read goes through",
        "ok: a replace of what changed since it was read is refused",
        "ok: a first publish onto an existing pointer is refused",
    ]
    assert lines[-1] == "storage check: passed"
    assert s3.objects == {}  # state/checks/check-1/ is deleted


def test_the_storage_check_fails_on_a_store_that_ignores_conditions(
    s3_lake: Lake, s3: FakeS3
) -> None:
    s3.ignores_conditions = True
    lines: list[str] = []
    failures = storage_check(s3_lake, "check-1", lines.append)
    assert failures == [
        "a second create of a key is refused",
        "a replace of what changed since it was read is refused",
        "a first publish onto an existing pointer is refused",
    ]
    assert "conditional create absent" in lines[0]
    assert lines[-1] == "storage check: 3 failed"
    assert s3.objects == {}
