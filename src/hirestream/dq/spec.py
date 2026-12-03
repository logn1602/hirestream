"""What a check is, and what running one gives (SPEC §12.1, ADR-0030)."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Final, Literal

from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

from hirestream.dq import tables

Layer = Literal["silver", "gold", "warehouse"]
Status = Literal["pass", "warn", "fail"]
LAYERS: Final = ("silver", "gold", "warehouse")  # the gates: dq_silver, dq_gold, dq_warehouse
SEVERITIES: Final = ("warn", "error")
COUNT_MEASURES: Final = ("count", "rate")  # a counting type: violating rows, or their share
GAP_MEASURES: Final = ("difference", "relative", "share")  # reconciliation, of left and right
SAMPLE_ROWS: Final = 20  # violations kept per result (SPEC §12.1)
# S-JB-01, G-APP-03 or X-01; the RUNBOOK anchor is its lowercase, #s-jb-01
ID: Final = re.compile(r"^(?:[SG]-[A-Z]+|X)-[0-9]{2}$")

# type -> (required params, optional params). `warn` and `fail` are thresholds. For a counting
# type `measure: rate` divides the violations by the rows checked, or by the rows `among`
# selects; a reconciliation compares each row's `left` with its `right` (GAP_MEASURES), and with
# `min_left_to_fail` only a row whose `left` reaches it can fail: a gap past `fail` on fewer
# warns instead (S-SCH-02 on a quiet day, ADR-0045).
PARAMS: Final[Mapping[str, tuple[frozenset[str], frozenset[str]]]] = {
    "not_null": (frozenset({"columns"}), frozenset({"sample", "measure", "warn", "fail"})),
    "unique": (frozenset({"columns"}), frozenset({"warn", "fail"})),
    "accepted_values": (
        frozenset({"values"}),
        frozenset({"allow_null", "sample", "measure", "warn", "fail"}),
    ),
    "null_rate_max": (frozenset({"column", "fail"}), frozenset({"among", "warn"})),
    "row_count_min": (frozenset({"fail"}), frozenset({"warn"})),
    "freshness": (frozenset({"column", "fail"}), frozenset({"warn"})),
    "volume_anomaly": (
        frozenset({"date_column", "fail"}),
        frozenset({"warn", "history_weeks", "min_mad_share"}),
    ),
    "referential": (frozenset({"references"}), frozenset({"sample", "measure", "warn", "fail"})),
    "expression": (frozenset({"where", "sample"}), frozenset({"among", "measure", "warn", "fail"})),
    "cross_source": (frozenset({"sql"}), frozenset({"tables", "warn", "fail"})),
    "reconciliation": (
        frozenset({"sql"}),
        frozenset({"measure", "tables", "warn", "fail", "min_left_to_fail"}),
    ),
}
TYPES: Final = tuple(PARAMS)
COUNTING: Final = frozenset(
    {"not_null", "unique", "accepted_values", "referential", "expression", "cross_source"}
)
EXACT: Final = COUNTING | {"reconciliation"}  # without thresholds, anything above 0 fails

RESULT_SCHEMA: Final = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("check_id", StringType(), False),
        StructField("layer", StringType(), False),
        StructField("table", StringType(), False),
        StructField("partition", StringType()),  # the logical date a dated check looked at
        StructField("status", StringType(), False),  # pass, warn, fail
        StructField("observed_value", DoubleType()),
        StructField("threshold", DoubleType()),
        StructField("violations_sample", StringType()),  # up to 20 rows, as a JSON array
        StructField("executed_at", TimestampType(), False),
    ]
)


@dataclass(frozen=True)
class CheckSpec:
    """One check from `checks.yaml`. `params` holds the type's arguments and its thresholds:
    `fail` and optionally `warn`, the largest observed value that still passes (the smallest,
    for `row_count_min`). Without them a counting check fails on its first violation. A `warn`
    severity turns a failure into a warning, so it never blocks; only a blocking check's failure
    stops what runs after its gate. Without them a reconciliation fails on any gap."""

    id: str
    layer: Layer
    table: str
    type: str
    severity: str
    blocking: bool
    description: str
    params: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not ID.match(self.id):
            raise ValueError(f"{self.id!r}: an id looks like S-JB-01 or X-01 ({ID.pattern})")
        if self.type not in PARAMS:
            raise ValueError(f"{self.id}: unknown check type {self.type!r}; choose from {TYPES}")
        if self.severity not in SEVERITIES:
            raise ValueError(f"{self.id}: severity must be one of {SEVERITIES}")
        if self.layer not in LAYERS:
            raise ValueError(f"{self.id}: layer must be one of {LAYERS}")
        if self.severity == "warn" and self.blocking:
            raise ValueError(f"{self.id}: a warn-severity check never fails, so it can't block")
        required, optional = PARAMS[self.type]
        given = set(self.params)
        if missing := sorted(required - given):
            raise ValueError(f"{self.id}: {self.type} needs {', '.join(missing)}")
        if unknown := sorted(given - required - optional):
            raise ValueError(f"{self.id}: {self.type} takes no {', '.join(unknown)}")
        self._check_values()
        for name in self.reads:
            if name not in tables.names():
                raise ValueError(f"{self.id}: no such table {name}")

    @property
    def reads(self) -> tuple[str, ...]:
        """Every table the check reads, its own first."""
        p = self.params
        more = [r["table"] for r in p.get("references", ())] + list(p.get("tables", ()))
        return tuple(dict.fromkeys([self.table, *more]))

    def _check_values(self) -> None:
        p = self.params
        for name in ("warn", "fail", "min_mad_share", "min_left_to_fail"):
            if name in p and (isinstance(p[name], bool) or not isinstance(p[name], int | float)):
                raise ValueError(f"{self.id}: {name} must be a number")
        if "min_left_to_fail" in p and ("fail" not in p or p["min_left_to_fail"] <= 0):
            raise ValueError(f"{self.id}: min_left_to_fail is a positive floor under a fail line")
        if "warn" in p and "fail" in p:
            low_is_bad = self.type == "row_count_min"
            if (p["warn"] < p["fail"]) if low_is_bad else (p["warn"] > p["fail"]):
                raise ValueError(f"{self.id}: warn must come before fail")
        measures = GAP_MEASURES if self.type == "reconciliation" else COUNT_MEASURES
        if p.get("measure", measures[0]) not in measures:
            raise ValueError(f"{self.id}: measure must be one of {measures}")
        for name in ("columns", "sample", "tables"):
            if name in p and not _names(p[name]):
                raise ValueError(f"{self.id}: {name} must be a non-empty list of names")
        if "values" in p and not (
            isinstance(p["values"], Mapping)
            and p["values"]
            and all(isinstance(v, list) and v for v in p["values"].values())
        ):
            raise ValueError(f"{self.id}: values maps each column to its allowed values")
        for ref in p.get("references", ()):
            if not (isinstance(ref, Mapping) and {"column", "table"} <= set(ref)):
                raise ValueError(f"{self.id}: a reference names its column and table")
        weeks = p.get("history_weeks", 1)
        if isinstance(weeks, bool) or not isinstance(weeks, int) or weeks < 1:
            raise ValueError(f"{self.id}: history_weeks must be a positive whole number")


@dataclass(frozen=True)
class Outcome:
    """What a check type measured: the observed value, the violating rows (a sample, as JSON
    objects) and, for a check of one date, that date. No observed value means nothing to judge,
    such as a volume check without enough history."""

    observed: float | None
    sample: tuple[str, ...] = ()
    partition: str | None = None
    may_fail: bool = True  # False: past the fail line only where too little to fail (ADR-0045)


@dataclass(frozen=True)
class Result:
    spec: CheckSpec
    status: Status
    observed: float | None
    threshold: float | None
    sample: tuple[str, ...]
    partition: str | None
    executed_at: datetime

    @property
    def blocks(self) -> bool:
        """A failed blocking check: what runs after its gate must not (SPEC §12.1's circuit
        breaker)."""
        return self.status == "fail" and self.spec.blocking


def check_catalog(specs: Iterable[CheckSpec]) -> None:
    """A result is named by its check id and table, so no two checks may share both."""
    seen: set[tuple[str, str]] = set()
    for spec in specs:
        if (spec.id, spec.table) in seen:
            raise ValueError(f"{spec.id} is declared twice for {spec.table}")
        seen.add((spec.id, spec.table))


def _names(value: Any) -> bool:
    return isinstance(value, list) and bool(value) and all(isinstance(v, str) for v in value)
