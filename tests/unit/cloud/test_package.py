"""The package zip (ADR-0060): the same bytes for the same code, and importable on its own."""

import io
import json
import os
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from hirestream.cloud import package
from hirestream.cloud.package import PackagingError, build

REPO = Path(__file__).parents[3]


def test_equal_code_gives_equal_bytes_and_name() -> None:
    first, second = build(), build()
    assert first.data == second.data
    assert first.sha256 == second.sha256
    assert first.name == f"hirestream-{first.sha256[:16]}.zip"


def test_it_holds_the_package_and_the_contracts_and_nothing_else() -> None:
    built = build()
    assert "hirestream/__init__.py" in built.members
    assert "hirestream/emr_main.py" in built.members
    assert "hirestream/transforms/common/lake.py" in built.members
    assert "hirestream_home/contracts/README.md" in built.members
    assert any(m.startswith("hirestream_home/contracts/scheduling/") for m in built.members)
    assert not [m for m in built.members if "__pycache__" in m or m.endswith(".pyc")]
    assert {m.split("/")[0] for m in built.members} == {"hirestream", "hirestream_home"}
    with zipfile.ZipFile(io.BytesIO(built.data)) as archive:
        infos = archive.infolist()
    assert [i.filename for i in infos] == sorted(i.filename for i in infos)
    assert {i.date_time for i in infos} == {(1980, 1, 1, 0, 0, 0)}
    assert {i.external_attr >> 16 for i in infos} == {0o100644}


def copy_tree(tmp_path: Path) -> tuple[Path, Path]:
    """A copy of the package and of the files beside it, to change."""
    src = tmp_path / "src" / "hirestream"
    shutil.copytree(REPO / "src" / "hirestream", src, ignore=shutil.ignore_patterns("__pycache__"))
    home = tmp_path / "home"
    shutil.copytree(REPO / "contracts", home / "contracts")
    shutil.copy(REPO / package.REQUIREMENTS, home / package.REQUIREMENTS)
    return src, home


def test_changed_code_gets_another_name(tmp_path: Path) -> None:
    src, home = copy_tree(tmp_path)
    before = build(src, home)
    assert before.data == build().data  # the copy builds the checkout's zip
    (src / "jobs.py").write_text((src / "jobs.py").read_text() + "\n# changed\n")
    assert build(src, home).name != before.name


def test_listed_spark_dependencies_are_refused_until_vendored(tmp_path: Path) -> None:
    src, home = copy_tree(tmp_path)
    (home / package.REQUIREMENTS).write_text("# kept tiny\nsomething==1.0  # a reason\n")
    with pytest.raises(PackagingError, match=r"lists something==1.0: .* doesn't vendor"):
        build(src, home)


def test_missing_contracts_are_refused(tmp_path: Path) -> None:
    src, home = copy_tree(tmp_path)
    shutil.rmtree(home / "contracts")
    with pytest.raises(PackagingError, match="no contracts/ at"):
        build(src, home)


CHECK_IN_ISOLATION = """
import json, sys
sys.path.insert(0, sys.argv[1])
import hirestream, hirestream.emr_main as emr_main
home = emr_main.unpack_home()
from hirestream import contracts
print(json.dumps({
    "file": hirestream.__file__,
    "version": hirestream.__version__,
    "home": str(home),
    "contracts": str(contracts.CONTRACTS_DIR),
    "readable": (contracts.CONTRACTS_DIR / "README.md").is_file(),
    "spark": "pyspark" in sys.modules,
}))
"""


def test_the_zip_imports_with_the_standard_library_alone(tmp_path: Path) -> None:
    """What EMR runs first: the entry point, imported from the zip with no site-packages (-S),
    then the contracts read from the folder it unpacks. Spark's modules aren't imported yet."""
    archive = tmp_path / "hirestream.zip"
    archive.write_bytes(build().data)
    environ = {k: v for k, v in os.environ.items() if k != "HIRESTREAM_HOME"}
    done = subprocess.run(
        [sys.executable, "-I", "-S", "-c", CHECK_IN_ISOLATION, str(archive)],
        capture_output=True,
        text=True,
        env=environ,
        cwd=tmp_path,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    found = json.loads(done.stdout)
    assert found["file"] == f"{archive}/hirestream/__init__.py"
    assert found["version"] == "0+unknown"  # a zip has no package metadata
    assert found["contracts"] == f"{found['home']}/contracts"
    assert found["readable"] is True
    assert found["spark"] is False
