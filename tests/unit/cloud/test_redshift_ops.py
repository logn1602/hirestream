"""What follows the load on Redshift (ADR-0066): the counts X-04 gets, the metrics views, a run's
summary and a resumed run's earlier states, as the statements each sends."""

import re
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, cast

import pytest

from hirestream.cloud import redshift, redshift_ops
from hirestream.cloud.redshift import DataApi
from hirestream.transforms import gold
from hirestream.warehouse import metrics
from hirestream.warehouse.load import LoadError
from hirestream.warehouse.run_summary import Quarantined, SilverCount, Summary

CHAIN = ["ingest-ats", "upload", "silver-ats", "dq-silver", "gold", "load"]


class FakeApi:
    """Records every statement; a query is answered by the first key it contains."""

    def __init__(self, answers: Mapping[str, list[tuple[Any, ...]]] | None = None) -> None:
        self.answers = answers or {}
        self.batches: list[list[str]] = []
        self.queries: list[str] = []

    def batch(self, statements: Sequence[str]) -> None:
        self.batches.append(list(statements))

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        self.queries.append(sql)
        return next(rows for key, rows in self.answers.items() if key in sql)


def as_api(fake: FakeApi) -> DataApi:
    return cast(DataApi, fake)


def test_every_named_table_is_counted_in_one_query_after_the_ddl() -> None:
    fake = FakeApi({"UNION ALL": [("dim_date", 3), ("fct_interview", 0)]})
    names = ["dim_date", "fct_interview"]
    assert redshift_ops.table_counts(as_api(fake), names) == {"dim_date": 3, "fct_interview": 0}
    assert fake.batches[0][0] == "CREATE SCHEMA IF NOT EXISTS gold"
    assert fake.queries == [
        "SELECT CAST('dim_date' AS varchar(256)) AS table_name, count(*) AS n FROM gold.dim_date"
        " UNION ALL SELECT CAST('fct_interview' AS varchar(256)) AS table_name, count(*) AS n"
        " FROM gold.fct_interview"
    ]
    assert redshift_ops.table_counts(as_api(fake), gold.TABLES)  # every gold table has a name


def test_the_views_are_replaced_in_one_transaction_after_the_ddl() -> None:
    fake = FakeApi()
    views = redshift_ops.refresh_metrics(as_api(fake))
    assert views == [metrics.view(p) for p in metrics.files()]
    assert "CREATE SCHEMA IF NOT EXISTS metrics" in fake.batches[0]
    created = [
        found.group(1)
        for sql in fake.batches[-1]
        if (found := re.match(r"CREATE VIEW metrics\.(\w+) AS", sql))
    ]
    assert [f"metrics.{name}" for name in created] == views
    assert len(fake.batches[-1]) == 2 * len(views) <= redshift.BATCH_LIMIT


def test_views_that_dont_fit_one_transaction_are_refused(tmp_path: Path) -> None:
    for n in range(21):
        name = f"m{n:02}_x"
        sql = f"DROP VIEW IF EXISTS metrics.{name};\nCREATE VIEW metrics.{name} AS SELECT 1 AS a;\n"
        (tmp_path / f"{name}.sql").write_text(sql)
    fake = FakeApi()
    with pytest.raises(LoadError, match=r"42 statements in .* at most 40 in one transaction"):
        redshift_ops.refresh_metrics(as_api(fake), tmp_path)
    assert len(fake.batches) == 1  # the DDL: no view was touched


def test_a_resumed_runs_earlier_steps_keep_their_published_states() -> None:
    given = {"gold": "success", "load": "failed"}
    fake = FakeApi({"ops.pipeline_run_steps": [("ingest-ats", "success"), ("gold", "failed")]})
    states = redshift_ops.with_earlier_states(as_api(fake), "it's", CHAIN, given)
    assert states == {
        "ingest-ats": "success",
        "upload": "success",  # nothing published for it: the run was resumed after it
        "silver-ats": "success",
        "dq-silver": "success",
        "gold": "success",  # this try's state, not the last summary's
        "load": "failed",
    }
    assert "WHERE run_id = 'it''s'" in fake.queries[0]


def test_a_published_state_other_than_success_stays() -> None:
    fake = FakeApi({"ops.pipeline_run_steps": [("silver-ats", "failed")]})
    states = redshift_ops.with_earlier_states(as_api(fake), "r1", CHAIN, {"gold": "success"})
    assert states["silver-ats"] == "failed"


def test_a_whole_runs_states_are_as_given() -> None:
    fake = FakeApi({"ops.pipeline_run_steps": [("upload", "failed")]})
    given = {"ingest-ats": "failed"}
    assert redshift_ops.with_earlier_states(as_api(fake), "r1", CHAIN, given) == given
    assert redshift_ops.with_earlier_states(as_api(fake), "r1", CHAIN, {}) == {}


def summary(**changes: Any) -> Summary:
    base: dict[str, Any] = {
        "run_id": "r1",
        "logical_date": date(2025, 12, 28),
        "mode": "bulk",
        "steps": (("gold", "success"), ("load", "failed")),
        "started_at": None,
        "finished_at": datetime(2025, 12, 29, 1, tzinfo=UTC),
        "silver": (SilverCount("ats", "silver.ats_offers", 10, 8, 1, 1),),
        "quarantine": (Quarantined("ats", "silver.ats_offers", "bad_ts", 1),),
    }
    return Summary(**{**base, **changes})


def test_a_summary_replaces_the_runs_rows_in_one_transaction() -> None:
    fake = FakeApi({"FROM ops.dq_results AS r": [(2, 1)]})
    published = redshift_ops.publish_summary(as_api(fake), summary())
    assert (published.dq_warnings, published.dq_failures) == (2, 1)
    assert fake.queries[0].count("run_id = 'r1'") == 2 and "%s" not in fake.queries[0]
    (batch,) = fake.batches
    assert batch[:4] == [
        "DELETE FROM ops.pipeline_run_steps WHERE run_id = 'r1'",
        "DELETE FROM ops.pipeline_run_silver WHERE run_id = 'r1'",
        "DELETE FROM ops.pipeline_run_quarantine WHERE run_id = 'r1'",
        "DELETE FROM ops.pipeline_runs WHERE run_id = 'r1'",
    ]
    assert batch[4:] == [
        "INSERT INTO ops.pipeline_run_steps (run_id, position, step, state) VALUES"
        " ('r1', 1, 'gold', 'success'), ('r1', 2, 'load', 'failed')",
        "INSERT INTO ops.pipeline_run_silver (run_id, source, table_name, lines, written,"
        " duplicates, quarantined) VALUES ('r1', 'ats', 'silver.ats_offers', 10, 8, 1, 1)",
        "INSERT INTO ops.pipeline_run_quarantine (run_id, source, table_name, reason,"
        " quarantined) VALUES ('r1', 'ats', 'silver.ats_offers', 'bad_ts', 1)",
        "INSERT INTO ops.pipeline_runs (run_id, logical_date, mode, status, failed_step, steps,"
        " steps_succeeded, dq_warnings, dq_failures, started_at, finished_at) VALUES"
        " ('r1', DATE '2025-12-28', 'bulk', 'failed', 'load', 2, 1, 2, 1, NULL,"
        " TIMESTAMPTZ '2025-12-29 01:00:00.000000+00')",
    ]


def test_a_run_that_built_no_silver_publishes_no_counts() -> None:
    fake = FakeApi({"FROM ops.dq_results AS r": [(0, 0)]})
    redshift_ops.publish_summary(as_api(fake), summary(silver=(), quarantine=()))
    inserted = [s.split()[2] for s in fake.batches[0] if s.startswith("INSERT")]
    assert inserted == ["ops.pipeline_run_steps", "ops.pipeline_runs"]


def test_the_ground_truths_queries_go_with_their_arguments_in_them() -> None:
    fake = FakeApi({"WHERE a": [(1,)]})
    ask = redshift_ops.rows(as_api(fake))
    assert ask("SELECT 1 FROM t WHERE a = %s", (True,)) == [(1,)]
    assert fake.queries == ["SELECT 1 FROM t WHERE a = TRUE"]
