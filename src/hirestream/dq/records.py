"""Tables made from the lake's run records (SPEC §12.2, ADR-0031), for the checks that judge a
run rather than a table. Each is built when a check reads it, from the small JSON records
under `state/`:

- `state.silver_runs`: a row per silver run and table it wrote, from the records in each
  source's live version: the counts the run recorded, beside the rows carrying its `_run_id`
  found now in the live table and quarantine, and, for ATS, the rows its extracts landed.
- `state.hris_headers`: a row per file an HRIS silver run read, with the columns its header
  lacked after the alias map and the ones silver doesn't know.
- `state.ats_extracts`: a row per ATS extract and table, with its rows and watermarks.

`state.firehose_errors` is made from a listing instead: a row per object under
`bronze/_firehose_errors/`, where Firehose puts records it couldn't deliver. A local lake has none
(ADR-0003 G3, ADR-0065).
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from datetime import date, datetime
from typing import Any, Final

from pyspark.sql import DataFrame
from pyspark.sql.types import (
    ArrayType,
    DateType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from hirestream.transforms import silver_ats, silver_hris, silver_jobboard, silver_scheduling
from hirestream.transforms.common import ats, manifest, versions
from hirestream.transforms.common.lake import Lake
from hirestream.transforms.common.lineage import RUN_ID

Reader = Callable[[Lake, str], DataFrame]

SILVER_RUNS: Final = StructType(
    [
        StructField("source", StringType(), False),  # scheduling, jobboard, hris, ats
        StructField("run_id", StringType(), False),
        StructField("mode", StringType(), False),
        StructField("as_of", TimestampType(), False),
        StructField("table", StringType(), False),  # the silver table, e.g. jobboard_events
        StructField("lines", LongType(), False),  # what it read (ATS: the baseline's rows)
        StructField("written", LongType(), False),
        StructField("duplicates", LongType(), False),  # HRIS: collapsed; ATS: superseded
        StructField("quarantined", LongType(), False),
        StructField("found_written", LongType(), False),  # rows with its _run_id in the table
        StructField("found_quarantined", LongType(), False),  # and in the quarantine
        StructField("landed", LongType()),  # ATS: the rows its extracts landed; else null
    ]
)
HRIS_HEADERS: Final = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("file", StringType(), False),
        StructField("snapshot_date", DateType()),
        StructField("missing", ArrayType(StringType(), False), False),
        StructField("unknown", ArrayType(StringType(), False), False),
        StructField("renamed", MapType(StringType(), StringType(), False), False),
    ]
)
ATS_EXTRACTS: Final = StructType(
    [
        StructField("extract_id", StringType(), False),
        StructField("extract_ts", TimestampType(), False),
        StructField("run_id", StringType(), False),
        StructField("mode", StringType(), False),  # full starts a baseline
        StructField("table", StringType(), False),  # the source table, e.g. applications
        StructField("rows", LongType(), False),
        StructField("watermark_ts", TimestampType()),  # a time watermark (updated_at)
        StructField("watermark_id", LongType()),  # or an id watermark (change_id)
        StructField("watermark_from_ts", TimestampType()),
        StructField("watermark_from_id", LongType()),
    ]
)
FIREHOSE_ERRORS: Final = StructType(
    [
        StructField("source", StringType(), False),  # scheduling, jobboard
        StructField("key", StringType(), False),
        StructField("bytes", LongType(), False),
    ]
)
_FIREHOSE_ERRORS: Final = "_firehose_errors"  # the error prefix in infra/stacks/streaming.py

# source -> (the silver table its rows go to, its quarantine), as tables.py names them. ATS
# writes five tables and quarantines nothing; its record counts each table.
_SOURCES: Final[Mapping[str, tuple[str | None, str | None]]] = {
    silver_scheduling.BRONZE: ("silver.scheduling_events", "quarantine.scheduling"),
    silver_jobboard.BRONZE: ("silver.jobboard_events", "quarantine.jobboard"),
    silver_hris.SOURCE: ("silver.hris_snapshots", "quarantine.hris"),
    silver_ats.SOURCE: (None, None),
}
_ATS_SOURCE_TABLE: Final = {silver: source for source, silver in silver_ats.SILVER_TABLES.items()}


def silver_runs(lake: Lake, read: Reader) -> DataFrame:
    rows = []
    landed = _landed(lake)
    for source, (table, quarantine) in _SOURCES.items():
        folder = versions.live_key(lake, source, manifest.manifest_root(lake, source))
        found = lake.read_json_files(folder) if folder is not None else []
        if not found:
            continue
        written = _by_run(read, lake, [table] if table else _ats_tables())
        held = _by_run(read, lake, [quarantine] if quarantine else [])
        for record in found:
            for name, counts in run_counts(source, record):
                run = record["run_id"]
                rows.append(
                    (
                        source,
                        run,
                        record["mode"],
                        _time(record["as_of"]),
                        name,
                        *counts,
                        written.get((name, run), 0),
                        held.get(run, 0),
                        _landed_rows(landed, record, name) if source == silver_ats.SOURCE else None,
                    )
                )
    return lake.spark.createDataFrame(rows, SILVER_RUNS)


def hris_headers(lake: Lake, read: Reader) -> DataFrame:
    folder = versions.live_key(
        lake, silver_hris.SOURCE, manifest.manifest_root(lake, silver_hris.SOURCE)
    )
    rows = [
        (
            record["run_id"],
            file,
            _snapshot_date(file),
            list(header["missing"]),
            list(header["unknown"]),
            dict(header["renamed"]),
        )
        for record in (lake.read_json_files(folder) if folder is not None else [])
        for file, header in sorted(record["headers"].items())
    ]
    return lake.spark.createDataFrame(rows, HRIS_HEADERS)


def ats_extracts(lake: Lake, read: Reader) -> DataFrame:
    rows = []
    for record in _extract_records(lake):
        for table, entry in sorted(record.tables.items()):
            rows.append(
                (
                    ats.extract_id(record.extract_ts),
                    record.extract_ts,
                    record.run_id,
                    record.mode,
                    table,
                    entry.rows,
                    *_watermark(entry.watermark),
                    *_watermark(entry.watermark_from),
                )
            )
    return lake.spark.createDataFrame(rows, ATS_EXTRACTS)


def firehose_errors(lake: Lake, read: Reader) -> DataFrame:
    root = lake.paths.bronze(_FIREHOSE_ERRORS)
    rows = [
        (f.key.removeprefix(f"{root}/").split("/", 1)[0], f.key, f.size)
        for f in lake.list_files(root)
    ]
    return lake.spark.createDataFrame(rows, FIREHOSE_ERRORS)


VIEWS: Final[Mapping[str, tuple[Callable[[Lake, Reader], DataFrame], StructType]]] = {
    "state.silver_runs": (silver_runs, SILVER_RUNS),
    "state.hris_headers": (hris_headers, HRIS_HEADERS),
    "state.ats_extracts": (ats_extracts, ATS_EXTRACTS),
    "state.firehose_errors": (firehose_errors, FIREHOSE_ERRORS),
}


def run_counts(source: str, record: Mapping[str, Any]) -> Iterable[tuple[str, tuple[int, ...]]]:
    """(the silver table, (lines, written, duplicates, quarantined)) for each table the run
    wrote, as its record states them."""
    counts = record["counts"]
    if source == silver_ats.SOURCE:  # per table; empty when the run rebuilt nothing
        for name, c in sorted(counts.items()):
            yield name, (c["read"], c["written"], c["superseded"], 0)
        return
    duplicates = counts["collapsed"] if source == silver_hris.SOURCE else counts["duplicates"]
    table = _SOURCES[source][0]
    assert table is not None
    yield (
        table.removeprefix("silver."),
        (counts["lines"], counts["written"], duplicates, sum(counts["quarantined"].values())),
    )


def _by_run(read: Reader, lake: Lake, names: Iterable[str]) -> dict[Any, int]:
    """Rows per `_run_id` in each table: keyed by (table, run id) for silver tables, by run id
    for a quarantine."""
    found: dict[Any, int] = {}
    for name in names:
        short = name.removeprefix("silver.")
        for row in read(lake, name).groupBy(RUN_ID).count().collect():
            key = row[0] if name.startswith("quarantine.") else (short, row[0])
            found[key] = found.get(key, 0) + row[1]
    return found


def _ats_tables() -> list[str]:
    return [f"silver.{name}" for name in silver_ats.SILVER_TABLES.values()]


def _extract_records(lake: Lake) -> list[ats.ExtractRecord]:
    """Every committed extract, oldest first, read without `committed_records`' own monotonic
    check, which would raise on exactly what S-ATS-04 is there to report."""
    found = [ats.ExtractRecord.from_json(v) for v in lake.read_json_files(ats.RECORD_PREFIX)]
    return sorted(found, key=lambda r: r.extract_ts)


def _landed(lake: Lake) -> dict[str, ats.ExtractRecord]:
    return {ats.extract_id(r.extract_ts): r for r in _extract_records(lake)}


def _landed_rows(
    landed: Mapping[str, ats.ExtractRecord], record: Mapping[str, Any], table: str
) -> int | None:
    """The rows the run's baseline extracts landed for `table`; None if one is missing."""
    source = _ATS_SOURCE_TABLE[table]
    extracts = [landed.get(e) for e in record["extracts"]]
    if any(e is None for e in extracts):
        return None
    return sum(e.tables[source].rows for e in extracts if e is not None)


def _watermark(value: ats.Watermark | None) -> tuple[datetime | None, int | None]:
    if isinstance(value, datetime):
        return value, None
    return None, value


def _snapshot_date(key: str) -> date | None:
    folder = key.split("/")[2] if key.count("/") >= 3 else ""
    return date.fromisoformat(folder.removeprefix("snapshot_date=")) if "=" in folder else None


def _time(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))
