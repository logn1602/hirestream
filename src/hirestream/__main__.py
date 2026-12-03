"""`python -m hirestream`: the CLI, which the pipeline runs each step through (ADR-0037)."""

from hirestream.cli import app

app(prog_name="hirestream")
