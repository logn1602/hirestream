"""Where the warehouse is: `HIRESTREAM_WAREHOUSE_DSN`, else the `WAREHOUSE_DB_*` keys the local
stack's warehouse-db is set up from (`.env`). No message includes the password: `describe`
names the host, port and database only."""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Final

from psycopg.conninfo import conninfo_to_dict, make_conninfo

DSN_ENV: Final = "HIRESTREAM_WAREHOUSE_DSN"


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
