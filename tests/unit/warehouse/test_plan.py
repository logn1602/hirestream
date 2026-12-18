"""What a load reloads (ADR-0032): from what the warehouse holds and the live version's files."""

import pyarrow.fs as pafs

from hirestream.warehouse import load
from hirestream.warehouse.gold_files import WHOLE, GoldTable, Partition
from hirestream.warehouse.load import Strategy


def table(name: str, version: str, prints: dict[str, str], by: str | None = None) -> GoldTable:
    parts = {v: Partition(v, (), (), 1, fp) for v, fp in prints.items()}
    return GoldTable(name, version, "/lake", by, parts, pafs.LocalFileSystem())


def test_a_whole_table_reloads_when_its_files_change() -> None:
    cases: list[tuple[str, Strategy]] = [
        ("dim_date", "merge"),
        ("fct_application_pipeline", "merge"),
        ("fct_interview", "replace"),
    ]
    for name, kind in cases:
        live = table(name, "v2", {WHOLE: "b"})
        assert load.plan(live, {}) == load.Plan(kind, (WHOLE,))
        assert load.plan(live, {WHOLE: ("v2", "b")}).unchanged
        assert load.plan(live, {WHOLE: ("v2", "a")}) == load.Plan(kind, (WHOLE,))
        assert load.plan(live, {WHOLE: ("v1", "b")}) == load.Plan(kind, (WHOLE,))


def test_a_partitioned_table_reloads_only_what_changed() -> None:
    live = table("fct_jobboard_event", "v1", {"1": "a", "2": "b2", "3": "c"}, by="event_date_key")
    held = {"1": ("v1", "a"), "2": ("v1", "b"), "4": ("v1", "d")}
    assert load.plan(live, held) == load.Plan("partitions", ("2", "3"), ("4",), full=False)
    assert load.plan(live, {"1": ("v1", "a"), "2": ("v1", "b2"), "3": ("v1", "c")}).unchanged


def test_a_new_version_or_a_first_load_reloads_every_partition() -> None:
    live = table("fct_jobboard_event", "v2", {"1": "a", "2": "b"}, by="event_date_key")
    assert load.plan(live, {}) == load.Plan("partitions", ("1", "2"), (), full=True)
    held = {"1": ("v1", "a"), "9": ("v1", "z")}
    assert load.plan(live, held) == load.Plan("partitions", ("1", "2"), ("9",), full=True)


def test_each_table_has_its_strategy() -> None:
    assert {
        t: load.strategy(t)
        for t in (
            "dim_employee",
            "fct_application_pipeline",
            "fct_jobboard_event",
            "agg_jobboard_req_daily",
            "fct_employee_movement",
        )
    } == {
        "dim_employee": "merge",
        "fct_application_pipeline": "merge",
        "fct_jobboard_event": "partitions",
        "agg_jobboard_req_daily": "replace",
        "fct_employee_movement": "replace",
    }
