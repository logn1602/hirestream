"""Bootstrap Metabase's dashboards (SPEC §14): the same as `hirestream dashboards bootstrap`.

Run from the repository root with the local stack up:
    uv run --env-file .env python dashboards/metabase_bootstrap.py [--public-links]
The logic lives in `hirestream.dashboards` (ADR-0036), where it is tested.
"""

import sys

from hirestream.cli import app

if __name__ == "__main__":
    app(["dashboards", "bootstrap", *sys.argv[1:]])
