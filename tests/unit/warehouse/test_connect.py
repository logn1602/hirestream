"""Where the warehouse is, and what a message may say about it."""

from psycopg.conninfo import conninfo_to_dict

from hirestream.warehouse import connect

KEYS = {"WAREHOUSE_DB_NAME": "wh", "WAREHOUSE_DB_USER": "u", "WAREHOUSE_DB_PASSWORD": "not-printed"}


def test_the_dsn_wins_over_the_env_keys() -> None:
    assert (
        connect.resolve_dsn({connect.DSN_ENV: "postgresql://h/db", **KEYS}) == "postgresql://h/db"
    )


def test_the_env_keys_point_at_the_local_warehouse() -> None:
    dsn = connect.resolve_dsn(KEYS)
    assert dsn is not None
    parts = conninfo_to_dict(dsn)
    assert (parts["host"], parts["port"], parts["dbname"], parts["user"]) == (
        "127.0.0.1",
        "15433",
        "wh",
        "u",
    )
    assert connect.describe(dsn) == "127.0.0.1:15433/wh"  # never the password
    assert connect.resolve_dsn({**KEYS, "WAREHOUSE_DB_PORT": "5555"}) is not None


def test_without_either_there_is_no_warehouse() -> None:
    assert connect.resolve_dsn({}) is None
    assert connect.resolve_dsn({"WAREHOUSE_DB_NAME": "wh"}) is None
