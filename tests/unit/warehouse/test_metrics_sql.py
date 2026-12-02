"""sql/metrics/ (SPEC §13): one view per file, named after it, documented in METRICS.md, and in
portable SQL, since Redshift runs the same files (SPEC §11)."""

import re
from pathlib import Path

import pytest

from hirestream.warehouse import load, metrics

REPO = Path(__file__).parents[3]
FILES = metrics.files()
NOT_PORTABLE = {  # Postgres spellings Redshift doesn't take
    r"\bFILTER\s*\(": "FILTER: sum(CASE WHEN ... THEN 1 ELSE 0 END) instead",
    r"::": ":: casts: CAST(x AS type) instead",
    r"\bDISTINCT\s+ON\b": "DISTINCT ON",
    r"\bbool_(or|and)\b": "bool_or/bool_and: max(CASE ...) instead",
    r"\bILIKE\b": "ILIKE",
}


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_each_file_creates_the_view_it_is_named_for(path: Path) -> None:
    assert metrics.view(path) == f"metrics.{path.stem}"


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_the_sql_is_portable(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    code = "\n".join(line.split("--", 1)[0] for line in text.splitlines())
    for pattern, why in NOT_PORTABLE.items():
        assert not re.search(pattern, code, flags=re.IGNORECASE), f"{path.name}: {why}"


def test_every_view_is_defined_in_metrics_md() -> None:
    doc = (REPO / "docs" / "METRICS.md").read_text(encoding="utf-8")
    for path in FILES:
        assert f"`{metrics.view(path)}`" in doc, path.name


def test_a_file_must_create_exactly_one_view(tmp_path: Path) -> None:
    bad = tmp_path / "m99_two.sql"
    bad.write_text("CREATE VIEW metrics.a AS SELECT 1;\nCREATE VIEW metrics.b AS SELECT 2;\n")
    with pytest.raises(load.LoadError, match="exactly one metrics view, not 2"):
        metrics.view(bad)
    with pytest.raises(load.LoadError, match="no metrics SQL"):
        metrics.files(tmp_path / "empty")
