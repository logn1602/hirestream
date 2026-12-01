"""Reading observed metrics (`DataFrame.observe`) after the action that filled them.

Jobs count rows with observed metrics of the actions they run anyway, instead of counting cached
frames: caching the rows of a dev batch ran Spark's default 1 GB heap out of memory (ADR-0019,
ADR-0023).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from pyspark.sql import Observation


def observed_metrics(observation: Observation, defaults: Mapping[str, Any]) -> dict[str, Any]:
    """The metrics named in `defaults`, read after an action has run the observed frame.

    A metric that is null takes its default, and so does every metric when the action saw no
    rows: for some plans with no input rows, Spark 4.1.1 reports an empty metrics row with no
    schema, and `Observation.get` then fails an assertion instead of returning the aggregates'
    values for no rows (ADR-0023). `Observation.get` waits for an action, so call this only
    after one has run the frame.
    """
    metrics = observation._jo  # set by `observe`; the public API has no emptiness check
    if metrics is not None and metrics.getRow().length() == 0:
        return dict(defaults)
    values = observation.get
    return {
        name: default if values.get(name) is None else values[name]
        for name, default in defaults.items()
    }
