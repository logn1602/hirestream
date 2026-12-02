"""Hand-made scheduling silver rows for gold tests: each event names the fields it sets, and the
rest of `silver.scheduling_events` is null."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from hirestream.transforms import silver_scheduling


def events_frame(spark: SparkSession, rows: Iterable[Mapping[str, Any]]) -> DataFrame:
    """One silver row per mapping; `event_ts` also fills `event_date`."""
    schema = silver_scheduling.SCHEDULING_EVENTS_SCHEMA
    out = []
    for fields in rows:
        row = dict.fromkeys(schema.fieldNames()) | dict(fields)
        row["event_date"] = fields["event_ts"].date()
        out.append(tuple(row[n] for n in schema.fieldNames()))
    return spark.createDataFrame(out, schema)


def event(event_id: str, kind: str, interview: str, ts: Any, **fields: Any) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_type": kind,
        "interview_id": interview,
        "event_ts": ts,
        **fields,
    }
