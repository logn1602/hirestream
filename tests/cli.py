"""A CliRunner whose output does not depend on the terminal running the tests.

Typer prints errors in a rich panel sized to the terminal (COLUMNS, else 80). A long message,
such as one holding a deep tmp path, wraps inside the panel, and the wrap leaves the panel's
border characters in the middle of the text, which collapsing whitespace cannot undo. Pinning
the width keeps every message on one panel line; `plain` then drops colour codes and padding.
"""

import re

from typer.testing import CliRunner

WIDTH = 1000  # wider than any message the CLI prints, whatever the tmp path


def cli_runner() -> CliRunner:
    return CliRunner(env={"COLUMNS": str(WIDTH)})


_ANSI = re.compile(r"\x1b\[[0-9;]*m")


def plain(text: str) -> str:
    """Strip colour codes (rich colours output under CI) and collapse whitespace."""
    return " ".join(_ANSI.sub("", text).split())
