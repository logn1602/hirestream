"""hirestream.resources (ADR-0044): the files beside the package, in a checkout or under
`HIRESTREAM_HOME` when the package is installed from its wheel."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from hirestream import contracts, resources
from hirestream.generator import ats_sink
from hirestream.warehouse import load, metrics

REPO = Path(__file__).resolve().parents[2]


def test_a_checkout_is_its_own_home() -> None:
    assert resources.home({}) == REPO
    assert (resources.home({}) / "pyproject.toml").is_file()


def test_hirestream_home_names_another_folder(tmp_path: Path) -> None:
    assert resources.home({resources.HOME_ENV: str(tmp_path)}) == tmp_path
    assert resources.home({resources.HOME_ENV: ""}) == REPO  # empty is unset


def test_every_shipped_path_is_under_home() -> None:
    for path in (contracts.CONTRACTS_DIR, ats_sink.DDL, load.DDL, metrics.METRICS):
        assert path.is_relative_to(REPO), path
        assert path.exists(), path


def test_an_installed_package_reads_them_from_hirestream_home(tmp_path: Path) -> None:
    """The paths are fixed at import, so a fresh process sees `HIRESTREAM_HOME`."""
    script = (
        "import json\n"
        "from hirestream import contracts\n"
        "from hirestream.generator import ats_sink\n"
        "from hirestream.warehouse import load, metrics\n"
        "print(json.dumps([str(contracts.CONTRACTS_DIR), str(ats_sink.DDL), str(load.DDL),"
        " str(metrics.METRICS)]))\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", script],
        env={resources.HOME_ENV: str(tmp_path), "PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    assert json.loads(done.stdout) == [
        str(tmp_path / "contracts"),
        str(tmp_path / "sql" / "ats_source" / "001_schema.sql"),
        str(tmp_path / "sql" / "ddl" / "postgres"),
        str(tmp_path / "sql" / "metrics"),
    ]
