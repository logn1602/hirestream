"""The physical plan Spark would run for a frame, for tests that check how it executes."""

import re

from pyspark.sql import DataFrame

from hirestream.transforms.common.session import jvm


def formatted_plan(df: DataFrame) -> str:
    """What `df.explain("formatted")` prints: the plan's tree, then one block per node. Read it
    before the frame runs: once adaptive execution has run it, it prints a final plan and the
    initial one, so every node appears twice."""
    return str(
        jvm(df.sparkSession).PythonSQLUtils.explainString(df._jdf.queryExecution(), "formatted")
    )


def optimized_plan(df: DataFrame) -> str:
    """The optimized logical plan, as the optimizer left it (before physical planning)."""
    return str(df._jdf.queryExecution().optimizedPlan().toString())


def exchanges(df: DataFrame) -> list[str]:
    """The detail blocks of the plan's shuffles, each starting `(N) Exchange`, in plan order."""
    blocks = formatted_plan(df).split("\n\n")
    return [b for b in blocks if re.fullmatch(r"\(\d+\) Exchange", b.split("\n", 1)[0])]


def input_columns(block: str) -> list[str]:
    """The column names on a node block's `Input [n]: [name#id, ...]` line."""
    [line] = [x for x in block.splitlines() if x.startswith("Input ")]
    return re.findall(r"(\w+)#\d+", line)
