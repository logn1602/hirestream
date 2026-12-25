"""Redshift's Data API with Postgres behind it: the statements sent to Redshift, run on a real
database, with values answered as the Data API answers them. The DDL and COPY are Redshift's own
and can't run here (tests/unit/warehouse/test_redshift_ddl.py, tests/unit/cloud)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date
from decimal import Decimal
from typing import Any, cast

import psycopg

from hirestream.cloud.redshift import BATCH_LIMIT, DataApi


class PostgresAsRedshift:
    def __init__(self, conn: psycopg.Connection[Any]) -> None:
        self.conn = conn

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        found = self.conn.execute(sql.encode()).fetchall()
        return [tuple(_answered(v) for v in row) for row in found]

    def batch(self, statements: Sequence[str]) -> None:
        assert len(statements) <= BATCH_LIMIT
        with self.conn.transaction():
            for sql in statements:
                self.conn.execute(sql.encode())


def data_api(conn: psycopg.Connection[Any]) -> DataApi:
    return cast(DataApi, PostgresAsRedshift(conn))


def _answered(value: Any) -> Any:
    """Numerics, dates and timestamps come back as text; the rest as themselves."""
    return str(value) if isinstance(value, Decimal | date) else value
