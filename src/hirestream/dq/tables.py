"""The tables checks name, each read through its live version (ADR-0024): silver's and its
quarantine's from their source's pointer, gold's from `state/current/gold/<table>.json`, never a
table's root."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType

from hirestream.transforms import gold, silver_ats, silver_hris, silver_jobboard, silver_scheduling
from hirestream.transforms.common import versions
from hirestream.transforms.common.lake import Lake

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
    # The rows HRIS silver turned away, such as an employee's differing copies (S-HR-03).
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


class DqInputError(RuntimeError):
    """A check names a table the lake doesn't have yet, or one this module doesn't know."""


def names() -> tuple[str, ...]:
    return (*SILVER, *(f"gold.{t}" for t in gold.TABLES))


def is_live(lake: Lake, name: str) -> bool:
    """Whether `name` has a live version to check."""
    return versions.live(lake, location(lake, name)[0]) is not None


def read(lake: Lake, name: str) -> DataFrame:
    """`name`'s live version, e.g. silver.jobboard_events or gold.fct_interview."""
    pointer, root, schema = location(lake, name)
    live = versions.live(lake, pointer)
    if live is None:
        raise DqInputError(f"{name} has no live version yet: build it first")
    return lake.read_parquet(live.key(root), schema)


def schema(name: str) -> StructType:
    """`name`'s schema, e.g. to check that a column a check names exists."""
    return _entry(name)[3]


def location(lake: Lake, name: str) -> tuple[str, str, StructType]:
    """(the pointer its versions are published under, its root, its schema)."""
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
