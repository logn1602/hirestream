"""The check types (SPEC §12.1, ADR-0030). Each measures one number, its observed value, and
keeps a sample of the rows that broke the rule; `status` turns the number into pass, warn or fail.

- Counting types (not_null, unique, accepted_values, referential, expression, cross_source)
  count violating rows, or their share with `measure: rate`.
- `expression` is a SQL condition that selects the violating rows of its table, and
  `cross_source` a query that returns them. Both read tables as temporary views named like
  `silver_jobboard_events` and may use the run's variables as named parameters: `:sim_start`,
  `:sim_end`, `:as_of`, `:logical_date` and `:run_id`.
- `reconciliation` is a query returning rows with `left` and `right`: its observed value is the
  largest gap over them, `difference` |left - right| (the default), `relative` |left - right| /
  right, or `share` left / right. A right of 0 gives 0 when left is 0 too, else infinity. With
  `min_left_to_fail`, a gap past `fail` fails only on a row whose left reaches that floor, and
  warns otherwise: one stray line of 17 is 6% and no reason to stop a run (ADR-0045).
- `freshness` is the hours from the newest value of its column to the end of the logical date.
- `volume_anomaly` is the robust z-score of the logical date's rows against the same weekday in
  the `history_weeks` weeks before (4: the trailing 28 days), (x - median) / (1.4826 x MAD). The
  MAD is floored at `min_mad_share` of the median (10%) and at one row: with four points it can
  be near zero by chance, and an ordinary day would then look like a 4-sigma event (ADR-0030).
"""

from __future__ import annotations

import functools
import json
import operator
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from statistics import median
from typing import Any, Final

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from hirestream.dq import tables
from hirestream.dq.spec import EXACT, SAMPLE_ROWS, CheckSpec, Outcome, Status
from hirestream.transforms.common.lake import Lake

MAD_SCALE: Final = 1.4826  # makes the MAD estimate a standard deviation for normal data
HISTORY_WEEKS: Final = 4  # the same weekday in the trailing 28 days (SPEC §12.1)
MIN_MAD_SHARE: Final = 0.10
VARIABLES: Final = ("sim_start", "sim_end", "as_of", "logical_date", "run_id")
_MARKER: Final = re.compile(r"(?<![:\w]):([A-Za-z_]\w*)")  # :name, but not a ::cast


@dataclass(frozen=True)
class Context:
    """What a run knows besides the tables: its time, its run id (a check of a run judges the
    silver runs that share it), and the variables a query may use, resolved only when one does
    (the simulation window needs the generator's manifest). It reads each table once."""

    lake: Lake
    as_of: datetime
    window: Callable[[], tuple[date, date]]  # (sim_start, sim_end)
    run_id: str = ""
    provided: Mapping[str, DataFrame] = field(default_factory=dict)  # e.g. warehouse.counts
    _read: dict[str, DataFrame] = field(default_factory=dict, compare=False, repr=False)

    @property
    def logical_date(self) -> date:
        """The day the run is for: the day before `as_of`'s date (UTC), as Airflow's daily run
        at midnight is for the day that just ended."""
        return self.as_of.astimezone(UTC).date() - timedelta(days=1)

    def read(self, name: str) -> DataFrame:
        """`name` as `tables.read` gives it, read once per run: a table made from records is
        built from them, and every check of the run sees the same rows."""
        if name in self.provided:
            return self.provided[name]
        if name not in self._read:
            self._read[name] = tables.read(self.lake, name)
        return self._read[name]

    def variables(self, wanted: Iterable[str]) -> dict[str, Any]:
        found: dict[str, Any] = {
            "as_of": self.as_of,
            "logical_date": self.logical_date,
            "run_id": self.run_id,
        }
        names = set(wanted)
        if names & {"sim_start", "sim_end"}:
            found["sim_start"], found["sim_end"] = self.window()
        return {k: found[k] for k in VARIABLES if k in names}


def measure(spec: CheckSpec, df: DataFrame, ctx: Context) -> Outcome:
    """What `spec` observes on `df`, its table's live version."""
    p = spec.params
    if spec.type == "not_null":
        bad = df.where(_any(F.col(c).isNull() for c in p["columns"]))
        return _counted(bad.select(*p.get("sample", p["columns"])), df.count, p)
    if spec.type == "unique":
        keys = list(p["columns"])
        dups = spread(df, keys).groupBy(*keys).count().where(F.col("count") > 1)
        extra = dups.agg(F.sum(F.col("count") - 1)).first()
        return Outcome(float((extra[0] if extra else None) or 0), _sample(dups))
    if spec.type == "accepted_values":
        allowed: Mapping[str, list[Any]] = p["values"]
        nulls_ok = p.get("allow_null", True)
        bad = df.where(
            _any(
                (F.col(c).isNotNull() & ~F.col(c).isin(*values))
                | (F.col(c).isNull() & F.lit(not nulls_ok))
                for c, values in allowed.items()
            )
        )
        return _counted(bad.select(*p.get("sample", list(allowed))), df.count, p)
    if spec.type == "null_rate_max":
        rows = df.where(p["among"]) if "among" in p else df
        stats = rows.agg(F.count(F.lit(1)), F.count_if(F.col(p["column"]).isNull())).first()
        assert stats is not None  # an aggregate always has one row
        return Outcome(stats[1] / stats[0] if stats[0] else 0.0)
    if spec.type == "row_count_min":
        return Outcome(float(df.count()))
    if spec.type == "freshness":
        return _freshness(df, p["column"], ctx)
    if spec.type == "volume_anomaly":
        return _volume(df, p, ctx)
    if spec.type == "referential":
        return _referential(df, p, ctx)
    if spec.type == "expression":
        return _expression(spec, df, ctx)
    if spec.type == "cross_source":
        return _query(spec, ctx)
    if spec.type == "reconciliation":
        return _reconcile(spec, ctx)
    raise ValueError(f"{spec.id}: no measurement for type {spec.type!r}")  # pragma: no cover


def spread(df: DataFrame, keys: Sequence[str]) -> DataFrame:
    """`df` shuffled by `keys` over one task per file of its table, and at least the session's
    shuffle partitions, before a group-by on them.

    Grouping a nearly unique key in place aggregates in the scan's tasks first, and each of them
    holds every key of up to 128 MiB of Parquet. At full, S-JB-01's 28 scan tasks held about
    790,000 event ids each and ran the 1 GB heap out of memory merging their spills. The writers
    sized each file for one task (a date per file), so after this shuffle a group-by task holds
    about one file's keys, and the aggregate runs once, after the shuffle (ADR-0039)."""
    floor = int(df.sparkSession.conf.get("spark.sql.shuffle.partitions") or 1)
    return df.repartition(max(floor, len(df.inputFiles())), *keys)


def status(spec: CheckSpec, outcome: Outcome) -> tuple[Status, float | None]:
    """pass, warn or fail, and the threshold the observed value was judged against: the failing
    one, which a counting check without one sets at 0."""
    p = spec.params
    fail = p.get("fail", 0 if spec.type in EXACT else None)
    warn = p.get("warn")
    observed = outcome.observed
    if observed is None:  # nothing to judge, except a table with nothing in it to be fresh
        found: Status = "fail" if spec.type == "freshness" else "pass"
    elif fail is not None and _breaks(spec, observed, fail):
        found = "fail" if outcome.may_fail else "warn"
    elif warn is not None and _breaks(spec, observed, warn):
        found = "warn"
    else:
        found = "pass"
    if found == "fail" and spec.severity == "warn":
        found = "warn"
    return found, None if fail is None else float(fail)


def markers(query: str) -> set[str]:
    """The named parameters a query uses, such as `sim_start` in `:sim_start`."""
    return set(_MARKER.findall(query))


def _breaks(spec: CheckSpec, observed: float, limit: float) -> bool:
    return observed < limit if spec.type == "row_count_min" else observed > limit


def _counted(bad: DataFrame, rows: Callable[[], int], p: Mapping[str, Any]) -> Outcome:
    count = bad.count()
    if p.get("measure") == "rate":
        total = rows()
        return Outcome(count / total if total else 0.0, _sample(bad))
    return Outcome(float(count), _sample(bad))


def _freshness(df: DataFrame, column: str, ctx: Context) -> Outcome:
    newest = df.agg(F.unix_micros(F.max(column))).first()
    if newest is None or newest[0] is None:
        return Outcome(None, partition=ctx.logical_date.isoformat())
    end = datetime.combine(ctx.logical_date + timedelta(days=1), time(), UTC)
    hours = (end.timestamp() * 1_000_000 - newest[0]) / 3_600_000_000
    return Outcome(hours, partition=ctx.logical_date.isoformat())


def _volume(df: DataFrame, p: Mapping[str, Any], ctx: Context) -> Outcome:
    day, column = ctx.logical_date, p["date_column"]
    weeks = p.get("history_weeks", HISTORY_WEEKS)
    wanted = [day - timedelta(days=7 * k) for k in range(weeks + 1)]
    picked = df.where(F.col(column).isin(wanted)).groupBy(column).count().collect()
    counts: dict[date, int] = {r[0]: r[1] for r in picked}
    first = df.agg(F.min(column)).first()
    start = first[0] if first else None
    if start is None or wanted[-1] < start:  # not enough history to judge
        return Outcome(None, partition=day.isoformat())
    history = [counts.get(d, 0) for d in wanted[1:]]
    mid = median(history)
    mad = max(median(abs(h - mid) for h in history), p.get("min_mad_share", MIN_MAD_SHARE) * mid, 1)
    rows = counts.get(day, 0)
    detail = {"date": day.isoformat(), "rows": rows, "median": mid, "mad": mad, "history": history}
    z = abs(rows - mid) / (MAD_SCALE * mad)
    return Outcome(z, (json.dumps(detail),), partition=day.isoformat())


def _referential(df: DataFrame, p: Mapping[str, Any], ctx: Context) -> Outcome:
    orphans = None
    for ref in p["references"]:
        column, target = ref["column"], ref.get("to_column", ref["column"])
        known = ctx.read(ref["table"]).select(F.col(target).alias("_key")).distinct()
        missing = (
            df.where(F.col(column).isNotNull())
            .join(known, F.col(column) == F.col("_key"), "left_anti")
            .select(
                F.lit(column).alias("column"),
                F.lit(ref["table"]).alias("references"),
                F.col(column).cast("string").alias("value"),
                *(F.col(c) for c in p.get("sample", ())),
            )
        )
        orphans = missing if orphans is None else orphans.unionByName(missing)
    assert orphans is not None  # the spec has at least one reference
    return _counted(orphans, df.count, p)


def _expression(spec: CheckSpec, df: DataFrame, ctx: Context) -> Outcome:
    p = spec.params
    view = tables.view(spec.table)
    df.createOrReplaceTempView(view)
    among = f"({p['among']})" if "among" in p else "true"
    columns = ", ".join(f"`{c}`" for c in p["sample"])
    bad = _sql(ctx, f"SELECT {columns} FROM {view} WHERE {among} AND ({p['where']})")

    def rows() -> int:
        return _sql(ctx, f"SELECT * FROM {view} WHERE {among}").count()

    return _counted(bad, rows, p)


def _query(spec: CheckSpec, ctx: Context) -> Outcome:
    found = _views_then_sql(spec, ctx)
    return Outcome(float(found.count()), _sample(found))


def _reconcile(spec: CheckSpec, ctx: Context) -> Outcome:
    found = _views_then_sql(spec, ctx)
    left, right = F.col("left").cast("double"), F.col("right").cast("double")
    measure = spec.params.get("measure", "difference")
    if measure == "difference":
        gap = F.abs(left - right)
    else:
        part = F.abs(left - right) if measure == "relative" else left
        empty = F.when(left == 0, F.lit(0.0)).otherwise(F.lit(float("inf")))
        gap = F.when(right == 0, empty).otherwise(F.try_divide(part, right))
    scored = found.withColumn("gap", gap)
    floor = spec.params.get("min_left_to_fail")
    fails = F.lit(False)
    if floor is not None:
        fails = (F.col("gap") > spec.params["fail"]) & (left >= floor)
    worst = scored.agg(F.max("gap"), F.max(fails.cast("int"))).first()
    if worst is None or worst[0] is None:  # nothing to reconcile
        return Outcome(None)
    may_fail = floor is None or worst[1] == 1
    return Outcome(float(worst[0]), _sample(scored.orderBy(F.desc("gap"))), may_fail=may_fail)


def _views_then_sql(spec: CheckSpec, ctx: Context) -> DataFrame:
    for name in spec.reads:
        ctx.read(name).createOrReplaceTempView(tables.view(name))
    return _sql(ctx, spec.params["sql"])


def _sql(ctx: Context, query: str) -> DataFrame:
    args = ctx.variables(markers(query))
    return ctx.lake.spark.sql(query, args=args) if args else ctx.lake.spark.sql(query)


def _sample(df: DataFrame) -> tuple[str, ...]:
    rows = df.select(F.to_json(F.struct(*df.columns))).limit(SAMPLE_ROWS).collect()
    return tuple(r[0] for r in rows)


def _any(conditions: Iterable[Column]) -> Column:
    return functools.reduce(operator.or_, conditions)
