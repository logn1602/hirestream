"""Where the warehouse is: `HIRESTREAM_WAREHOUSE_DSN`, else the `WAREHOUSE_DB_*` keys the local
stack's warehouse-db is set up from (`.env`). No message includes the password: `describe`
names the host, port and database only.

`Rows` is a query's rows from either warehouse, for the SQL both run: Postgres through `rows`,
Redshift through `hirestream.cloud.redshift.rows` (ADR-0066). A `%s` stands for each argument."""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from typing import Any, Final, Protocol

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

DSN_ENV: Final = "HIRESTREAM_WAREHOUSE_DSN"


class Rows(Protocol):
    """A query's rows. A date comes as a date or as its ISO text, a NUMERIC as a Decimal or as
    its text: Redshift's Data API returns both as strings."""

    def __call__(self, query: str, args: Sequence[Any] = ()) -> list[tuple[Any, ...]]: ...


def rows(conn: psycopg.Connection[Any]) -> Rows:
    """A Postgres connection's `Rows`."""

    def run(query: str, args: Sequence[Any] = ()) -> list[tuple[Any, ...]]:
        return conn.execute(query.encode(), tuple(args)).fetchall()

    return run


def resolve_dsn(env: Mapping[str, str] | None = None) -> str | None:
    """The warehouse's connection string; None if neither the DSN nor the `.env` keys are set."""
    env = os.environ if env is None else env
    if dsn := env.get(DSN_ENV):
        return dsn
    name, user, password = (
        env.get("WAREHOUSE_DB_NAME"),
        env.get("WAREHOUSE_DB_USER"),
        env.get("WAREHOUSE_DB_PASSWORD"),
    )
    if not (name and user and password):
        return None
    return make_conninfo(
        host=env.get("WAREHOUSE_DB_HOST", "127.0.0.1"),
        port=env.get("WAREHOUSE_DB_PORT", "15433"),
        dbname=name,
        user=user,
        password=password,
    )


def describe(dsn: str) -> str:
    """host:port/dbname, for messages."""
    parts = conninfo_to_dict(dsn)
    host, port = parts.get("host", "localhost"), parts.get("port", "5432")
    return f"{host}:{port}/{parts.get('dbname', '?')}"
