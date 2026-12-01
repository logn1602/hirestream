"""Gold's keys (SPEC §10.1, ADR-0025).

- **Surrogate keys** are `xxhash64` of the natural key parts: BIGINT, and the same on every
  rebuild, so a fact can compute its dimension key without a lookup.
- **Date keys** are INT `yyyymmdd`.
- **The unknown member,** `UNKNOWN` (-1), is in every dimension; a fact that can't resolve a key
  gets it. No real key may equal it, which `gold.check_keys` enforces before a table is published.

Dimensions call these through this module (`keys.surrogate`), so a test can stand in a key
function that collides with the unknown member and show that the check catches it.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Final

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

UNKNOWN: Final = -1


def surrogate(*parts: Column) -> Column:
    """A BIGINT surrogate key: `xxhash64` of the natural key's parts, in order."""
    return F.xxhash64(*parts)


def date_key(day: Column) -> Column:
    """The INT `yyyymmdd` of a date column; null for a null date."""
    return F.date_format(day, "yyyyMMdd").cast("int")


def unknown_row(schema: StructType, key: str, text: Iterable[str]) -> tuple[Any, ...]:
    """A dimension's unknown member, in `schema`'s column order: `key` is UNKNOWN, the
    descriptive `text` columns read "unknown", and everything else is null, the natural key and
    identifiers included, so the member is never a join target for a real id."""
    labels = set(text)
    if missing := labels - set(schema.fieldNames()):
        raise ValueError(f"no such columns: {sorted(missing)}")
    return tuple(
        UNKNOWN if name == key else "unknown" if name in labels else None
        for name in schema.fieldNames()
    )
