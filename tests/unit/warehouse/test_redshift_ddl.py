"""sql/ddl/redshift/ against the gold schemas and the Postgres DDL (SPEC §11, ADR-0062): every gold
table has a table on Redshift with the same columns, in the same order, of the matching type and
nullability, keyed on its grain, DISTSTYLE AUTO and no sort key; its staging table has the
Parquet files' columns in their order; the ops tables have Postgres's columns; and the publish
step's check procedure is there."""

import re
from pathlib import Path

from hirestream.cloud import redshift_load
from hirestream.transforms import gold
from hirestream.warehouse import load

ROOT = Path(__file__).parents[3] / "sql" / "ddl"
DDL = ROOT / "redshift"
TYPES = {
    "string": "varchar(256)",
    "bigint": "bigint",
    "int": "integer",
    "boolean": "boolean",
    "date": "date",
    "double": "double precision",
    "timestamp": "timestamptz",
}
_TABLE = re.compile(
    r"CREATE TABLE IF NOT EXISTS (\w+)\.(\w+) \(\n(.*?)\n\)\n?(DISTSTYLE AUTO|BACKUP NO)?;",
    re.DOTALL,
)


def tables(file: str, schema: str, ddl: Path = DDL) -> dict[str, list[str]]:
    text = (ddl / file).read_text(encoding="utf-8")
    return {
        name: [
            stripped
            for line in body.splitlines()
            if (stripped := re.sub(r"\s+--.*$", "", line).strip().rstrip(","))
        ]
        for found, name, body, _ in _TABLE.findall(text)
        if found == schema
    }


def columns(spec: gold.GoldTable, skip: str | None = None) -> list[str]:
    return [
        f"{f.name} {TYPES[f.dataType.simpleString()]}{'' if f.nullable else ' NOT NULL'}"
        for f in spec.schema.fields
        if f.name != skip
    ]


def _lines(body: list[str]) -> list[str]:
    return [line for line in body if line and not line.startswith("PRIMARY KEY")]


def test_every_gold_table_has_its_columns_on_redshift() -> None:
    found = tables("002_gold.sql", "gold")
    assert list(found) == list(gold.TABLES)
    for name, spec in gold.TABLES.items():
        assert _lines(found[name]) == columns(spec), name


def test_the_gold_tables_take_the_baseline_layout() -> None:
    text = (DDL / "002_gold.sql").read_text(encoding="utf-8")
    statements = [m for m in _TABLE.finditer(text) if m.group(1) == "gold"]
    assert all(m.group(4) == "DISTSTYLE AUTO" for m in statements)
    assert not re.search(r"\b(SORTKEY|DISTKEY|ENCODE|INTERLEAVED)\b", text, re.IGNORECASE)


def test_no_type_redshift_lacks_or_widens() -> None:
    for path in sorted(DDL.glob("*.sql")):
        code = "\n".join(line.split("--")[0] for line in path.read_text("utf-8").splitlines())
        assert not re.search(r"\b(text|jsonb|json|serial|uuid)\b", code, re.IGNORECASE), path.name


def test_the_merged_tables_are_keyed_on_their_grain() -> None:
    found = tables("002_gold.sql", "gold")
    for name, keys in load.GRAIN.items():
        assert f"PRIMARY KEY ({', '.join(keys)})" in found[name], name


def test_every_table_has_the_primary_key_postgres_gives_it() -> None:
    redshift = tables("002_gold.sql", "gold")
    postgres = tables("002_gold.sql", "gold", ROOT / "postgres")
    for name in gold.TABLES:
        keys = [line for line in redshift[name] if line.startswith("PRIMARY KEY")]
        assert keys == [line for line in postgres[name] if line.startswith("PRIMARY KEY")], name


def test_dim_interviewer_is_every_column_of_dim_employee() -> None:
    text = (DDL / "002_gold.sql").read_text(encoding="utf-8")
    view = re.search(
        r"CREATE OR REPLACE VIEW gold\.dim_interviewer AS\nSELECT\n(.*?)\nFROM gold\.dim_employee;",
        text,
        re.DOTALL,
    )
    assert view is not None
    names = [line.strip().rstrip(",") for line in view.group(1).splitlines()]
    assert names == gold.TABLES["dim_employee"].schema.fieldNames()
    assert text.index("CREATE TABLE IF NOT EXISTS gold.dim_employee") < view.start()


def test_every_staging_table_has_its_parquet_files_columns() -> None:
    text = (DDL / "003_staging.sql").read_text(encoding="utf-8")
    like = dict(re.findall(r"staging\.(\w+) \(LIKE gold\.(\w+)\);", text))
    written = tables("003_staging.sql", "staging")
    staged = [m.group(1) for m in re.finditer(r"staging\.(\w+) \(", text)]
    assert staged == list(gold.TABLES)
    for name, spec in gold.TABLES.items():
        if spec.partition_by is None:
            assert like.get(name) == name, name
        else:
            # Spark keeps a partition column in the folder names, not the files, and COPY
            # matches Parquet columns by position.
            assert name not in like
            assert written[name] == columns(spec, skip=spec.partition_by), name
    assert "BACKUP" not in text  # Redshift's LIKE takes it from the gold table


def test_the_ops_tables_have_the_columns_postgres_has() -> None:
    widened = {"text": "varchar(256)", "jsonb": "varchar(65535)"}
    for file in ("004_ops.sql", "005_pipeline_runs.sql"):
        redshift = tables(file, "ops")
        postgres = tables(file, "ops", ROOT / "postgres")
        assert set(postgres) <= set(redshift), file
        for name, body in postgres.items():
            expected = [
                re.sub(r"\b(text|jsonb)\b", lambda m: widened[m.group(1)], line) for line in body
            ]
            found = redshift[name]
            if name == "load_audit":
                # Its checksum and detail are long JSON and messages, kept whole.
                expected = [
                    line.replace("detail varchar(256)", "detail varchar(65535)")
                    for line in expected
                ]
            assert found == expected, name


def test_the_dq_copy_fills_the_tables_columns_by_position() -> None:
    body = _lines(tables("004_ops.sql", "ops")["dq_results"])
    assert tuple(line.split()[0] for line in body) == redshift_load.DQ_TABLE_COLUMNS


def test_the_publish_step_has_its_check_table_and_procedure() -> None:
    text = (DDL / "004_ops.sql").read_text(encoding="utf-8")
    assert tables("004_ops.sql", "ops")["load_checks"] == [
        "run_id varchar(256) NOT NULL",
        "table_name varchar(256) NOT NULL",
        "label varchar(256) NOT NULL",
        "found varchar(256)",
        "expected varchar(256) NOT NULL",
    ]
    procedure = re.search(
        r"CREATE OR REPLACE PROCEDURE ops\.require_checks\((.*?)\)\nAS \$\$\n(.*?)\n\$\$ "
        r"LANGUAGE plpgsql;",
        text,
        re.DOTALL,
    )
    assert procedure is not None
    assert procedure.group(1) == "load_run varchar(256), load_table varchar(256)"
    assert "RAISE EXCEPTION" in procedure.group(2)
    # Inside PL/pgSQL, found is the FOUND variable even where a column of that name is meant, so
    # the procedure reads the failures from a view that compares the columns (T4.4b).
    assert not re.search(r"\bfound\b", procedure.group(2), re.IGNORECASE)
    assert "FROM ops.load_check_failures" in procedure.group(2)
    view = text.index("CREATE OR REPLACE VIEW ops.load_check_failures AS")
    assert text.index("CREATE TABLE IF NOT EXISTS ops.load_checks") < view < procedure.start()
    assert "WHERE found IS NULL OR found <> expected;" in text[view : procedure.start()]


def test_the_files_apply_in_their_numbered_order() -> None:
    assert [p.name for p in sorted(DDL.glob("*.sql"))] == [
        "001_schemas.sql",
        "002_gold.sql",
        "003_staging.sql",
        "004_ops.sql",
        "005_pipeline_runs.sql",
    ]
    assert (DDL / "001_schemas.sql").read_text("utf-8").count("CREATE SCHEMA IF NOT EXISTS") == 4
