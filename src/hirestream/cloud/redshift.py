"""SQL on Redshift Serverless through the Data API (ADR-0062).

The Data API takes SQL over HTTPS, so the laptop needs no route into the warehouse's VPC, no
driver and no password. Statements run as the namespace's admin user, through the secret Redshift
manages for it (HirestreamWarehouse's output AdminSecretArn); signed in with IAM instead, a
statement would run as a new database user with rights on nothing.

- `query` runs one statement and returns its rows; `run` runs one and returns nothing.
- `batch` runs up to 40 statements in order, as one transaction: if one fails, none of them stays.
  The Data API keeps no transaction open across calls, so what must commit together is one batch.
- A statement is waited for with pauses doubling from half a second to five. Ctrl-C, a lost
  sign-in or waiting past the timeout cancels it.
- Values go into the SQL as literals, through `literal`. The Data API's parameters can't carry
  an empty string or a null, which the load's records hold, and Redshift's docs don't say whether
  a backslash escapes in a string literal, so `literal` refuses one rather than guess.
"""

from __future__ import annotations

import math
import re
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any, Final

from botocore.exceptions import BotoCoreError, ClientError

from hirestream.cloud.aws import CloudError

if TYPE_CHECKING:
    from mypy_boto3_redshift_data import RedshiftDataAPIServiceClient
    from mypy_boto3_redshift_data.type_defs import (
        DescribeStatementResponseTypeDef,
        FieldTypeDef,
    )

Echo = Callable[[str], None]
BATCH_LIMIT: Final = 40  # BatchExecuteStatement's most statements
SQL_BYTES_LIMIT: Final = 100_000  # well inside a statement's limit, so a long INSERT is split
FINAL_STATES: Final = frozenset({"FINISHED", "FAILED", "ABORTED"})
POLL_SECONDS: Final = (0.5, 5.0)  # first and longest pause between polls
TIMEOUT_SECONDS: Final = 30 * 60.0  # a dev COPY takes seconds; the workgroup caps its own usage
QUERY_SHOWN: Final = 300  # characters of a failed statement shown with its error
_UNQUOTABLE: Final = re.compile(r"[\\\x00-\x1f\x7f]")


@dataclass(frozen=True)
class Warehouse:
    workgroup: str
    database: str
    secret_arn: str


class StatementError(CloudError):
    """A statement failed or was aborted on Redshift: nothing of its transaction stayed."""


class StatementTimeout(StatementError):
    """A statement hadn't ended by the time the laptop stopped waiting; it was cancelled."""


class DataApi:
    def __init__(
        self,
        client: RedshiftDataAPIServiceClient,
        warehouse: Warehouse,
        *,
        echo: Echo = lambda _: None,
        timeout_seconds: float = TIMEOUT_SECONDS,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = client
        self._warehouse = warehouse
        self._echo = echo
        self._timeout = timeout_seconds
        self._sleep = sleep
        self._clock = clock

    def run(self, sql: str) -> None:
        self._execute(sql)

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        found = self._execute(sql)
        if not found.get("HasResultSet"):
            return []
        return list(self._rows(found["Id"]))

    def batch(self, statements: Sequence[str]) -> None:
        """`statements` in order, as one transaction."""
        if not statements:
            return
        if len(statements) > BATCH_LIMIT:
            raise ValueError(f"{len(statements)} statements: a batch takes at most {BATCH_LIMIT}")
        for sql in statements:
            _check_size(sql)
        w = self._warehouse
        started = _call(
            "start a batch of statements",
            self._client.batch_execute_statement,
            Sqls=list(statements),
            WorkgroupName=w.workgroup,
            Database=w.database,
            SecretArn=w.secret_arn,
        )
        self._wait(started["Id"])

    def _execute(self, sql: str) -> DescribeStatementResponseTypeDef:
        _check_size(sql)
        w = self._warehouse
        started = _call(
            "start a statement",
            self._client.execute_statement,
            Sql=sql,
            WorkgroupName=w.workgroup,
            Database=w.database,
            SecretArn=w.secret_arn,
        )
        return self._wait(started["Id"])

    def _wait(self, statement_id: str) -> DescribeStatementResponseTypeDef:
        deadline = self._clock() + self._timeout
        pause, longest = POLL_SECONDS
        try:
            while True:
                found: DescribeStatementResponseTypeDef = _call(
                    "read a statement's state", self._client.describe_statement, Id=statement_id
                )
                if found["Status"] in FINAL_STATES:
                    break
                if self._clock() >= deadline:
                    raise StatementTimeout(
                        f"statement {statement_id} was still {found['Status']} after "
                        f"{self._timeout / 60:.0f} minutes"
                    )
                self._sleep(pause)
                pause = min(pause * 2, longest)
        except (KeyboardInterrupt, CloudError):
            self._cancel(statement_id)
            raise
        if found["Status"] != "FINISHED":
            raise StatementError(failure(found))
        return found

    def _cancel(self, statement_id: str) -> None:
        """Ask Redshift to stop the statement. A failure is reported, not raised: the caller is
        already stopping, and a statement that ended can't be cancelled anyway."""
        try:
            self._client.cancel_statement(Id=statement_id)
        except (ClientError, BotoCoreError) as exc:
            self._echo(f"could not cancel statement {statement_id}: {exc}")
            return
        self._echo(f"statement {statement_id}: cancelling")

    def _rows(self, statement_id: str) -> Iterator[tuple[Any, ...]]:
        token: str | None = None
        while True:
            if token is None:
                page = _call("read a result", self._client.get_statement_result, Id=statement_id)
            else:
                page = _call(
                    "read a result",
                    self._client.get_statement_result,
                    Id=statement_id,
                    NextToken=token,
                )
            for record in page["Records"]:
                yield tuple(value(f) for f in record)
            token = page.get("NextToken")
            if not token:
                return


def failure(found: DescribeStatementResponseTypeDef) -> str:
    """What failed: for a batch, which of its statements and why."""
    status = found["Status"].lower()
    subs = found.get("SubStatements") or []
    for n, sub in enumerate(subs, start=1):
        if sub.get("Status") in ("FAILED", "ABORTED"):
            error = sub.get("Error") or found.get("Error") or "no error given"
            shown = _shown(sub.get("QueryString", ""))
            return f"statement {n} of {len(subs)} {status}: {error}\n  in: {shown}"
    error = found.get("Error") or "no error given"
    return f"the statement {status}: {error}\n  in: {_shown(found.get('QueryString', ''))}"


def value(field: FieldTypeDef) -> Any:
    """A result field as Python: an integer, a float, a boolean, a string (Redshift's NUMERIC,
    dates and timestamps come as strings) or None."""
    if field.get("isNull"):
        return None
    if "longValue" in field:
        return field["longValue"]
    if "doubleValue" in field:
        return field["doubleValue"]
    if "booleanValue" in field:
        return field["booleanValue"]
    if "stringValue" in field:
        return field["stringValue"]
    if "blobValue" in field:
        return field["blobValue"]
    return None


def literal(found: object) -> str:
    """`found` as a Redshift literal: NULL, TRUE or FALSE, an integer, a double, a date, a
    timestamptz in UTC, or a quoted string with its quotes doubled. Refuses a string with a
    backslash or a control character, and a float that isn't finite."""
    if found is None:
        return "NULL"
    if isinstance(found, bool):
        return "TRUE" if found else "FALSE"
    if isinstance(found, int):
        return str(found)
    if isinstance(found, float):
        if not math.isfinite(found):
            raise ValueError(f"{found} has no Redshift literal")
        return f"CAST('{found!r}' AS double precision)"
    if isinstance(found, datetime):
        if found.tzinfo is None:
            raise ValueError(f"{found} has no time zone")
        return f"TIMESTAMPTZ '{found.astimezone(UTC):%Y-%m-%d %H:%M:%S.%f}+00'"
    if isinstance(found, date):
        return f"DATE '{found.isoformat()}'"
    if isinstance(found, str):
        if _UNQUOTABLE.search(found):
            raise ValueError(f"{found[:80]!r} holds a backslash or a control character")
        return "'" + found.replace("'", "''") + "'"
    raise TypeError(f"no Redshift literal for {type(found).__name__}")


def bind(query: str, args: Sequence[object]) -> str:
    """`query` with each `%s` replaced by the next argument's literal, so that SQL written for
    psycopg's placeholders runs here too (`hirestream.warehouse.connect.Rows`)."""
    parts = query.split("%s")
    if len(parts) != len(args) + 1:
        raise ValueError(f"{len(parts) - 1} placeholders and {len(args)} arguments")
    return parts[0] + "".join(literal(a) + rest for a, rest in zip(args, parts[1:], strict=True))


def plain(text: str, limit: int = 65535) -> str:
    """Free text, such as an error message, made safe for `literal`: a backslash becomes a
    slash, a control character a space, and it is cut to `limit` bytes."""
    cleaned = _UNQUOTABLE.sub(lambda m: "/" if m.group() == "\\" else " ", text)
    return cleaned.encode("utf-8")[:limit].decode("utf-8", errors="ignore")


def statements(script: str) -> list[str]:
    """A SQL file's statements, without their comments: split at each `;` outside a quoted
    string, a `$$` body and a `--` comment. A `$$` body is kept as written."""
    found: list[str] = []
    current: list[str] = []
    i = 0
    while i < len(script):
        if script.startswith("--", i):
            end = script.find("\n", i)
            i = len(script) if end < 0 else end
        elif script.startswith("$$", i):
            end = script.find("$$", i + 2)
            if end < 0:
                raise ValueError("a $$ body that doesn't end")
            current.append(script[i : end + 2])
            i = end + 2
        elif script[i] == "'":
            end = i + 1
            while True:
                end = script.find("'", end)
                if end < 0:
                    raise ValueError("a quoted string that doesn't end")
                if not script.startswith("''", end):
                    break
                end += 2
            current.append(script[i : end + 1])
            i = end + 1
        elif script[i] == ";":
            found.append(_tidy("".join(current)))
            current = []
            i += 1
        else:
            current.append(script[i])
            i += 1
    found.append(_tidy("".join(current)))
    return [s for s in found if s]


def _tidy(sql: str) -> str:
    return "\n".join(line.rstrip() for line in sql.strip().splitlines() if line.strip())


def _check_size(sql: str) -> None:
    if (size := len(sql.encode("utf-8"))) > SQL_BYTES_LIMIT:
        raise ValueError(f"a statement of {size:,} bytes: split it under {SQL_BYTES_LIMIT:,}")


def _shown(sql: str) -> str:
    flat = " ".join(sql.split())
    return flat if len(flat) <= QUERY_SHOWN else f"{flat[:QUERY_SHOWN]}..."


def _call(what: str, method: Callable[..., Any], **kwargs: Any) -> Any:
    try:
        return method(**kwargs)
    except (ClientError, BotoCoreError) as exc:
        raise CloudError(f"cannot {what}: {exc}") from exc
