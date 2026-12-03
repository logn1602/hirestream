"""The metrics views (SPEC §13, docs/METRICS.md): `sql/metrics/*.sql`, each a view in the
`metrics` schema over gold, applied by `hirestream metrics refresh`. They are plain views, so they
always show what gold holds; refreshing them applies a changed definition."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Final

import psycopg

from hirestream import resources
from hirestream.warehouse import load

METRICS: Final = resources.home() / "sql" / "metrics"
_VIEW: Final = re.compile(r"CREATE VIEW (metrics\.\w+) AS", re.IGNORECASE)


def files(folder: Path = METRICS) -> list[Path]:
    found = sorted(folder.glob("*.sql"))
    if not found:
        raise load.LoadError(f"no metrics SQL in {folder}: it ships with the repository")
    return found


def view(path: Path) -> str:
    """The view a metrics file creates, e.g. metrics.m01_time_to_hire."""
    names = _VIEW.findall(path.read_text(encoding="utf-8"))
    if len(names) != 1:
        raise load.LoadError(f"{path.name} must create exactly one metrics view, not {len(names)}")
    return str(names[0])


def refresh(conn: psycopg.Connection[Any], folder: Path = METRICS) -> list[str]:
    """Apply the warehouse's DDL, then every metrics file in name order, in one transaction:
    readers see the old views or the new, never a mix. Returns the views."""
    load.apply_ddl(conn)
    paths = files(folder)
    with conn.transaction():
        for path in paths:
            conn.execute(path.read_bytes())
    return [view(p) for p in paths]
