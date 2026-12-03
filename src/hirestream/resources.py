"""Where the files that ship beside the package are: `contracts/` and `sql/` (ADR-0044).

In a checkout they sit at the repository root, two levels above this file. An installed wheel, as
in the Airflow image, has no repository around it, so `HIRESTREAM_HOME` names the folder that
holds them. Standard library only: silver's Spark jobs read the contracts through it.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path

HOME_ENV = "HIRESTREAM_HOME"


def home(environ: Mapping[str, str] | None = None) -> Path:
    """`HIRESTREAM_HOME` if it is set, else the checkout this module lives in."""
    environ = os.environ if environ is None else environ
    if value := environ.get(HOME_ENV):
        return Path(value)
    return Path(__file__).resolve().parents[2]
