"""The tables checks name. A stored table is read through its live version (ADR-0024): silver's
and its quarantine's from their source's pointer, gold's from `state/current/gold/<table>.json`,
never a table's root. A `state.` table is made from the run records when read (`records`)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final

from pyspark.sql import DataFrame
from pyspark.sql.types import LongType, StringType, StructField, StructType

from hirestream.dq import records
from hirestream.transforms import gold, silver_ats, silver_hris, silver_jobboard, silver_scheduling
from hirestream.transforms.common import versions
from hirestream.transforms.common.lake import Lake
from hirestream.transforms.common.quarantine import quarantine_table_schema

# silver.<table> or quarantine.<source> -> (its source's pointer, its layer, its folder, schema)
SILVER: Final[Mapping[str, tuple[str, str, str, StructType]]] = {
    "silver.scheduling_events": (
        silver_scheduling.BRONZE,
        "silver",
        silver_scheduling.TABLE,
        silver_scheduling.SCHEDULING_EVENTS_SCHEMA,
    ),
    "silver.jobboard_events": (
        silver_jobboard.BRONZE,
        "silver",
        silver_jobboard.TABLE,
        silver_jobboard.JOBBOARD_EVENTS_SCHEMA,
    ),
    "silver.hris_snapshots": (silver_hris.SOURCE, "silver", silver_hris.TABLE, silver_hris.SCHEMA),
    # The rows silver turned away, with the run that did (S-HR-03, X-01).
    "quarantine.scheduling": (
        silver_scheduling.BRONZE,
        "quarantine",
        silver_scheduling.BRONZE,
        quarantine_table_schema(silver_scheduling.PARTITION),
    ),
    "quarantine.jobboard": (
        silver_jobboard.BRONZE,
        "quarantine",
        silver_jobboard.BRONZE,
        quarantine_table_schema(silver_jobboard.PARTITION),
    ),
    "quarantine.hris": (
        silver_hris.SOURCE,
        "quarantine",
        silver_hris.SOURCE,
        silver_hris.QUARANTINE,
    ),
    **{
        f"silver.{name}": (silver_ats.SOURCE, "silver", name, silver_ats.SCHEMAS[source])
        for source, name in silver_ats.SILVER_TABLES.items()
    },
}


# Tables a run is handed rather than reads: what the warehouse holds, counted by the command,
# which can reach Postgres (Spark code can't import its driver, ADR-0018; ADR-0033).
PROVIDED: Final[Mapping[str, StructType]] = {
    "warehouse.counts": StructType(
        [StructField("table_name", StringType(), False), StructField("rows", LongType())]
    ),
}


class DqInputError(RuntimeError):
    """A check names a table the lake doesn't have yet, or one this module doesn't know."""


def names() -> tuple[str, ...]:
    return (*SILVER, *(f"gold.{t}" for t in gold.TABLES), *records.VIEWS, *PROVIDED)


def is_live(lake: Lake, name: str) -> bool:
    """Whether `name` has a live version to check. A table made from records always has one:
    it holds what the records say, which may be nothing. A provided table never has one here:
    the run is handed it, or it is missing."""
    if name in records.VIEWS:
        return True
    if name in PROVIDED:
        return False
    return versions.live(lake, location(lake, name)[0]) is not None


def read(lake: Lake, name: str) -> DataFrame:
    """`name`'s live version, e.g. silver.jobboard_events or gold.fct_interview, or a table
    made from the run records, e.g. state.silver_runs."""
    if name in records.VIEWS:
        return records.VIEWS[name][0](lake, read)
    if name in PROVIDED:
        raise DqInputError(
            f"{name} comes from the warehouse: check it with `dq run --layer warehouse`"
        )
    pointer, root, schema = location(lake, name)
    live = versions.live(lake, pointer)
    if live is None:
        raise DqInputError(f"{name} has no live version yet: build it first")
    return lake.read_parquet(live.key(root), schema)


def schema(name: str) -> StructType:
    """`name`'s schema, e.g. to check that a column a check names exists."""
    if name in records.VIEWS:
        return records.VIEWS[name][1]
    if name in PROVIDED:
        return PROVIDED[name]
    return _entry(name)[3]


def location(lake: Lake, name: str) -> tuple[str, str, StructType]:
    """(the pointer its versions are published under, its root, its schema), for a table stored
    in the lake."""
    pointer, layer, folder, found = _entry(name)
    return pointer, lake.paths.layer(layer, folder), found


def _entry(name: str) -> tuple[str, str, str, StructType]:
    """(its pointer, its layer, its folder, its schema)."""
    if name in SILVER:
        return SILVER[name]
    if name.startswith("gold.") and name[5:] in gold.TABLES:
        table = name[5:]
        return gold.pointer(table), "gold", table, gold.TABLES[table].schema
    raise DqInputError(f"no such table: {name}; choose from {', '.join(names())}")


def view(name: str) -> str:
    """The temporary view a query reads `name` as: silver.x -> silver_x."""
    return name.replace(".", "_")
