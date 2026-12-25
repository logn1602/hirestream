"""The Data API runner (ADR-0062): statements and batches against botocore's Stubber, which checks
each request against the API model; literals; and splitting the DDL files."""

import json
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

import boto3
import pytest
from botocore.awsrequest import AWSResponse, HTTPHeaders
from botocore.stub import Stubber

from hirestream.cloud import redshift
from hirestream.cloud.aws import CloudError
from hirestream.cloud.redshift import DataApi, StatementError, StatementTimeout, Warehouse

if TYPE_CHECKING:
    from mypy_boto3_redshift_data import RedshiftDataAPIServiceClient

WAREHOUSE = Warehouse(
    "hirestream", "hirestream", "arn:aws:secretsmanager:us-east-1:000000000000:secret:rs-ab12"
)
TARGET = {
    "WorkgroupName": "hirestream",
    "Database": "hirestream",
    "SecretArn": WAREHOUSE.secret_arn,
}
DDL = Path(__file__).parents[3] / "sql" / "ddl" / "redshift"


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> "RedshiftDataAPIServiceClient":
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    return boto3.client("redshift-data", region_name="us-east-1")


@pytest.fixture
def stub(client: "RedshiftDataAPIServiceClient") -> Iterator[Stubber]:
    with Stubber(client) as stubber:
        yield stubber
        stubber.assert_no_pending_responses()


def api(client: "RedshiftDataAPIServiceClient", **kwargs: Any) -> DataApi:
    return DataApi(client, WAREHOUSE, sleep=lambda _: None, **kwargs)


def described(status: str, **extra: Any) -> dict[str, Any]:
    return {"Id": "s1", "Status": status, **extra}


def test_a_query_waits_for_its_statement_and_returns_its_rows(
    client: "RedshiftDataAPIServiceClient", stub: Stubber
) -> None:
    sql = "SELECT partition_value, gold_version FROM ops.load_state"
    stub.add_response("execute_statement", {"Id": "s1"}, {"Sql": sql, **TARGET})
    stub.add_response("describe_statement", described("STARTED"), {"Id": "s1"})
    stub.add_response("describe_statement", described("FINISHED", HasResultSet=True), {"Id": "s1"})
    page = {
        "Records": [[{"stringValue": ""}, {"stringValue": "v1"}]],
        "ColumnMetadata": [],
        "TotalNumRows": 2,
        "NextToken": "t2",
    }
    stub.add_response("get_statement_result", page, {"Id": "s1"})
    last = {
        "Records": [[{"longValue": 7}, {"isNull": True}]],
        "ColumnMetadata": [],
        "TotalNumRows": 2,
    }
    stub.add_response("get_statement_result", last, {"Id": "s1", "NextToken": "t2"})
    assert api(client).query(sql) == [("", "v1"), (7, None)]


def test_a_statement_without_rows_reads_no_result(
    client: "RedshiftDataAPIServiceClient", stub: Stubber
) -> None:
    stub.add_response("execute_statement", {"Id": "s1"}, {"Sql": "ANALYZE gold.dim_date", **TARGET})
    stub.add_response("describe_statement", described("FINISHED", HasResultSet=False), {"Id": "s1"})
    assert api(client).query("ANALYZE gold.dim_date") == []


def test_a_batch_is_one_call_and_its_failure_names_the_statement(
    client: "RedshiftDataAPIServiceClient", stub: Stubber
) -> None:
    sqls = ["DELETE FROM staging.dim_date", "COPY staging.dim_date FROM 's3://b/m'"]
    stub.add_response("batch_execute_statement", {"Id": "b1"}, {"Sqls": sqls, **TARGET})
    failed = {
        "Id": "b1",
        "Status": "FAILED",
        "Error": "batch failed",
        "SubStatements": [
            {"Id": "b1:1", "Status": "FINISHED", "QueryString": sqls[0]},
            {
                "Id": "b1:2",
                "Status": "FAILED",
                "Error": "Spectrum Scan Error: column 3 type mismatch",
                "QueryString": sqls[1],
            },
        ],
    }
    stub.add_response("describe_statement", failed, {"Id": "b1"})
    with pytest.raises(StatementError) as raised:
        api(client).batch(sqls)
    assert str(raised.value) == (
        "statement 2 of 2 failed: Spectrum Scan Error: column 3 type mismatch\n"
        "  in: COPY staging.dim_date FROM 's3://b/m'"
    )


class _Body:
    def __init__(self, answer: dict[str, Any]) -> None:
        self._bytes = json.dumps(answer).encode()

    def stream(self, **_: Any) -> Iterator[bytes]:
        yield self._bytes


def test_a_failed_statement_s_error_comes_through_botocore_s_own_parsing(
    client: "RedshiftDataAPIServiceClient",
) -> None:
    # The Stubber answers before botocore's response hooks run, and from 1.45.0 to 1.45.4 one of
    # them broke on a successful answer with a top-level Error string, which a failed statement's
    # DescribeStatement is (T4.4b). These answers come back as HTTP bodies instead.
    error = "Query #5 failed with ERROR: invalid input syntax for type boolean"
    answers: Iterator[dict[str, Any]] = iter(
        [
            {"Id": "b1"},
            {
                "Id": "b1",
                "Status": "FAILED",
                "Error": error,
                "SubStatements": [
                    {"Id": "b1:1", "Status": "FINISHED", "QueryString": "SELECT 1"},
                    {"Id": "b1:2", "Status": "FAILED", "Error": error, "QueryString": "CALL p()"},
                ],
            },
        ]
    )

    def send(request: Any, **_: Any) -> AWSResponse:
        headers = HTTPHeaders()
        headers["Content-Type"] = "application/x-amz-json-1.1"
        return AWSResponse(request.url, 200, headers, _Body(next(answers)))

    events: Any = client.meta.events  # its stubs type a handler as returning None
    events.register("before-send.redshift-data", send)
    with pytest.raises(StatementError) as raised:
        api(client).batch(["SELECT 1", "CALL p()"])
    assert str(raised.value) == f"statement 2 of 2 failed: {error}\n  in: CALL p()"


def test_a_batch_takes_at_most_forty_statements(client: "RedshiftDataAPIServiceClient") -> None:
    with pytest.raises(ValueError, match="41 statements: a batch takes at most 40"):
        api(client).batch(["SELECT 1"] * 41)
    api(client).batch([])  # nothing to run, no call


def test_a_statement_too_long_is_refused_before_it_is_sent(
    client: "RedshiftDataAPIServiceClient",
) -> None:
    with pytest.raises(ValueError, match="split it under 100,000"):
        api(client).run("SELECT '" + "x" * 100_000 + "'")


def test_an_aborted_statement_says_so(
    client: "RedshiftDataAPIServiceClient", stub: Stubber
) -> None:
    stub.add_response("execute_statement", {"Id": "s1"}, {"Sql": "SELECT 1", **TARGET})
    stub.add_response(
        "describe_statement", described("ABORTED", QueryString="SELECT 1"), {"Id": "s1"}
    )
    with pytest.raises(StatementError, match="the statement aborted: no error given"):
        api(client).run("SELECT 1")


def test_waiting_too_long_cancels_the_statement(
    client: "RedshiftDataAPIServiceClient", stub: Stubber
) -> None:
    ticks = iter([0.0, 10.0, 61.0])
    pauses: list[float] = []
    stub.add_response("execute_statement", {"Id": "s1"}, {"Sql": "SELECT 1", **TARGET})
    stub.add_response("describe_statement", described("PICKED"), {"Id": "s1"})
    stub.add_response("describe_statement", described("STARTED"), {"Id": "s1"})
    stub.add_response("cancel_statement", {"Status": True}, {"Id": "s1"})
    said: list[str] = []
    runner = DataApi(
        client,
        WAREHOUSE,
        echo=said.append,
        timeout_seconds=60,
        sleep=pauses.append,
        clock=lambda: next(ticks),
    )
    with pytest.raises(StatementTimeout, match="still STARTED after 1 minutes"):
        runner.run("SELECT 1")
    assert pauses == [0.5]
    assert said == ["statement s1: cancelling"]


def test_ctrl_c_cancels_the_statement_and_a_failed_cancel_is_only_reported(
    client: "RedshiftDataAPIServiceClient", stub: Stubber
) -> None:
    def interrupt(_: float) -> None:
        raise KeyboardInterrupt

    stub.add_response("execute_statement", {"Id": "s1"}, {"Sql": "SELECT 1", **TARGET})
    stub.add_response("describe_statement", described("STARTED"), {"Id": "s1"})
    stub.add_client_error("cancel_statement", "ValidationException", "already ended")
    said: list[str] = []
    runner = DataApi(client, WAREHOUSE, echo=said.append, sleep=interrupt)
    with pytest.raises(KeyboardInterrupt):
        runner.run("SELECT 1")
    assert said[0].startswith("could not cancel statement s1: ")


def test_pauses_double_up_to_five_seconds(
    client: "RedshiftDataAPIServiceClient", stub: Stubber
) -> None:
    pauses: list[float] = []
    stub.add_response("execute_statement", {"Id": "s1"}, {"Sql": "SELECT 1", **TARGET})
    for _ in range(6):
        stub.add_response("describe_statement", described("STARTED"), {"Id": "s1"})
    stub.add_response("describe_statement", described("FINISHED"), {"Id": "s1"})
    DataApi(client, WAREHOUSE, sleep=pauses.append).run("SELECT 1")
    assert pauses == [0.5, 1.0, 2.0, 4.0, 5.0, 5.0]


def test_a_refused_call_is_a_cloud_error(
    client: "RedshiftDataAPIServiceClient", stub: Stubber
) -> None:
    stub.add_client_error(
        "execute_statement", "ValidationException", "workgroup not found", expected_params=None
    )
    with pytest.raises(CloudError, match=r"cannot start a statement: .*workgroup not found"):
        api(client).run("SELECT 1")


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        (None, "NULL"),
        (True, "TRUE"),
        (False, "FALSE"),
        (-12, "-12"),
        (0.1, "CAST('0.1' AS double precision)"),
        (1e300, "CAST('1e+300' AS double precision)"),
        (date(2025, 3, 1), "DATE '2025-03-01'"),
        (
            datetime(2025, 3, 1, 5, 0, 0, 12, tzinfo=timezone(timedelta(hours=-5))),
            "TIMESTAMPTZ '2025-03-01 10:00:00.000012+00'",
        ),
        ("", "''"),
        ("it's", "'it''s'"),
        (
            "event_date_key=20250301/part-0.parquet:12",
            "'event_date_key=20250301/part-0.parquet:12'",
        ),
    ],
)
def test_a_literal_is_what_redshift_reads_back(given: object, expected: str) -> None:
    assert redshift.literal(given) == expected


@pytest.mark.parametrize(
    "given", ["C:\\temp", "two\nlines", "nul\x00", float("nan"), float("inf"), datetime(2025, 1, 1)]
)
def test_a_value_without_a_certain_literal_is_refused(given: object) -> None:
    with pytest.raises(ValueError):
        redshift.literal(given)
    with pytest.raises(TypeError):
        redshift.literal(object())


def test_arguments_are_bound_as_literals() -> None:
    query = "SELECT 1 FROM t WHERE a = %s AND b >= %s::date AND c LIKE 'x%'"
    assert redshift.bind(query, ("it's %s", date(2025, 3, 1))) == (
        "SELECT 1 FROM t WHERE a = 'it''s %s' AND b >= DATE '2025-03-01'::date AND c LIKE 'x%'"
    )
    assert redshift.bind("SELECT 1", ()) == "SELECT 1"
    with pytest.raises(ValueError, match="2 placeholders and 1 arguments"):
        redshift.bind(query, ("a",))


def test_free_text_is_made_quotable() -> None:
    text = redshift.plain("a\\b\nc\td 'é'")
    assert text == "a/b c d 'é'"
    assert redshift.literal(text) == "'a/b c d ''é'''"
    assert redshift.plain("é" * 10, limit=5) == "éé"  # bytes, never half a character


def test_a_script_splits_into_its_statements_without_comments() -> None:
    script = (
        "-- a header; with a semicolon and it's quoted\n"
        "CREATE TABLE a (x int);  -- trailing; comment\n\n"
        "INSERT INTO a VALUES (';'), ('it''s; fine');\n"
        "CREATE PROCEDURE p() AS $$\nBEGIN\n    -- kept; inside\n    RAISE INFO 'x;';\nEND;\n$$ "
        "LANGUAGE plpgsql;\n"
        "SELECT 1"
    )
    assert redshift.statements(script) == [
        "CREATE TABLE a (x int)",
        "INSERT INTO a VALUES (';'), ('it''s; fine')",
        "CREATE PROCEDURE p() AS $$\nBEGIN\n    -- kept; inside\n    RAISE INFO 'x;';\nEND;\n$$ "
        "LANGUAGE plpgsql",
        "SELECT 1",
    ]
    with pytest.raises(ValueError, match="doesn't end"):
        redshift.statements("SELECT 'open")
    with pytest.raises(ValueError, match="doesn't end"):
        redshift.statements("AS $$ open")


def test_the_ddl_files_split_into_one_batch() -> None:
    found = [s for path in sorted(DDL.glob("*.sql")) for s in redshift.statements(path.read_text())]
    assert len(found) <= redshift.BATCH_LIMIT
    assert all("--" not in s for s in found if "$$" not in s)
    assert sum(s.startswith("CREATE SCHEMA") for s in found) == 4
    assert sum(s.startswith("CREATE OR REPLACE PROCEDURE") for s in found) == 1
    procedure = next(s for s in found if "PROCEDURE" in s)
    assert procedure.endswith("$$ LANGUAGE plpgsql") and "RAISE EXCEPTION" in procedure


def test_a_timestamp_literal_is_always_utc() -> None:
    assert redshift.literal(datetime(2025, 3, 1, tzinfo=UTC)).endswith("00:00:00.000000+00'")
