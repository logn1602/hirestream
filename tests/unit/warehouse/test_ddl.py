"""sql/ddl/postgres/ against the gold schemas (SPEC §11): every gold table has a table in the
warehouse with the same columns, in the same order, of the matching type and nullability, keyed
on its grain, and a staging table copied from it; `dim_interviewer` is a view of every column of
`dim_employee`."""

import re
from pathlib import Path

from hirestream.transforms import gold
from hirestream.warehouse import load

DDL = Path(__file__).parents[3] / "sql" / "ddl" / "postgres"
TYPES = {
    "string": "text",
    "bigint": "bigint",
    "int": "integer",
    "boolean": "boolean",
    "date": "date",
    "double": "double precision",
    "timestamp": "timestamptz",
}
_TABLE = re.compile(r"CREATE TABLE IF NOT EXISTS gold\.(\w+) \((.*?)\n\);", re.DOTALL)


def tables() -> dict[str, list[str]]:
    text = (DDL / "002_gold.sql").read_text(encoding="utf-8")
    return {
        name: [line.strip().rstrip(",") for line in body.strip().splitlines()]
        for name, body in _TABLE.findall(text)
    }


def test_every_gold_table_has_its_columns_in_the_warehouse() -> None:
    found = tables()
    assert list(found) == list(gold.TABLES)
    for name, spec in gold.TABLES.items():
        columns = [line for line in found[name] if not line.startswith("PRIMARY KEY")]
        expected = [
            f"{f.name} {TYPES[f.dataType.simpleString()]}{'' if f.nullable else ' NOT NULL'}"
            for f in spec.schema.fields
        ]
        assert columns == expected, name


def test_dim_interviewer_is_every_column_of_dim_employee() -> None:
    text = (DDL / "002_gold.sql").read_text(encoding="utf-8")
    view = re.search(
        r"CREATE OR REPLACE VIEW gold\.dim_interviewer AS\nSELECT\n(.*?)\nFROM gold\.dim_employee;",
        text,
        re.DOTALL,
    )
    assert view is not None
    columns = [line.strip().rstrip(",") for line in view.group(1).splitlines()]
    assert columns == gold.TABLES["dim_employee"].schema.fieldNames()
    assert text.index("ADD COLUMN IF NOT EXISTS role_start_date") < view.start()


def test_the_merged_tables_are_keyed_on_their_grain() -> None:
    found = tables()
    for name, keys in load.GRAIN.items():
        assert f"PRIMARY KEY ({', '.join(keys)})" in found[name], name


def test_every_gold_table_has_a_staging_table_like_it() -> None:
    text = (DDL / "003_staging.sql").read_text(encoding="utf-8")
    assert re.findall(r"staging\.(\w+) \(LIKE gold\.\1\)", text) == list(gold.TABLES)


def test_the_files_apply_in_their_numbered_order() -> None:
    assert [p.name for p in sorted(DDL.glob("*.sql"))] == [
        "001_schemas.sql",
        "002_gold.sql",
        "003_staging.sql",
        "004_ops.sql",
        "005_pipeline_runs.sql",
    ]
    assert load.DDL == DDL
