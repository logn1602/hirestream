"""DQ alerts (SPEC §12.1, ADR-0030): what an alert says, and where it goes."""

import json
import urllib.error
from typing import Any

from hirestream import alerts

SECRET = "https://hooks.slack.example/services/T000/B000/not-a-real-token"


def alert(**changes: Any) -> alerts.Alert:
    fields: dict[str, Any] = {
        "check_id": "S-JB-01",
        "table": "silver.jobboard_events",
        "status": "fail",
        "blocking": True,
        "observed": 3.0,
        "threshold": 0.0,
        "run_id": "r1",
        "description": "event_id is unique after dedupe",
    }
    return alerts.Alert(**{**fields, **changes})


def test_an_alert_says_what_failed_against_what_and_where_to_look() -> None:
    assert alert().text() == (
        "DQ FAIL (blocking) S-JB-01 silver.jobboard_events: observed 3 vs threshold 0; event_id "
        "is unique after dedupe · run r1 · docs/RUNBOOK.md#s-jb-01"
    )
    rate = alert(status="warn", blocking=False, observed=0.0023, threshold=0.001)
    assert (
        "DQ WARN S-JB-01 silver.jobboard_events: observed 0.0023 vs threshold 0.001;" in rate.text()
    )
    stale = alert(check_id="S-JB-05", status="warn", blocking=False, observed=None, threshold=26)
    assert "observed nothing vs threshold 26;" in stale.text()
    assert stale.runbook == "docs/RUNBOOK.md#s-jb-05"
    quiet = alert(status="warn", observed=1_234_567.0, threshold=None)  # blocking but a warning
    assert quiet.text().startswith("DQ WARN S-JB-01 silver.jobboard_events: observed 1,234,567;")


class Opener:
    """Stands in for urlopen: records each request, or raises."""

    def __init__(self, error: Exception | None = None) -> None:
        self.requests: list[Any] = []
        self.error = error

    def __call__(self, request: Any, timeout: float) -> Any:
        self.requests.append((request, timeout))
        if self.error is not None:
            raise self.error
        return self

    def __enter__(self) -> "Opener":
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def read(self) -> bytes:
        return b"ok"


def test_slack_gets_one_message_a_line_per_alert() -> None:
    opener = Opener()
    sink = alerts.SlackSink(SECRET, opener=opener)
    found = [alert(), alert(check_id="G-JB-02", status="warn", blocking=False)]
    assert alerts.send(found, [sink]) == []
    ((request, timeout),) = opener.requests
    assert (request.full_url, request.get_method(), timeout) == (SECRET, "POST", 10)
    assert request.get_header("Content-type") == "application/json"
    assert json.loads(request.data) == {"text": "\n".join(a.text() for a in found)}


def test_a_failed_send_never_shows_the_webhook() -> None:
    errors = [
        urllib.error.HTTPError(SECRET, 404, "Not Found", {}, None),  # type: ignore[arg-type]
        urllib.error.URLError(f"cannot reach {SECRET}"),
        TimeoutError("timed out"),
    ]
    found = []
    for error in errors:
        found += alerts.send([alert()], [alerts.SlackSink(SECRET, opener=Opener(error))])
    assert found == [
        "slack alert not sent: HTTPError 404",
        "slack alert not sent: URLError",
        "slack alert not sent: TimeoutError",
    ]
    assert not any(SECRET in line or "hooks.slack" in line for line in found)


def test_nothing_is_sent_when_every_check_passed() -> None:
    opener = Opener()
    assert alerts.send([], [alerts.SlackSink(SECRET, opener=opener)]) == []
    assert opener.requests == []


def test_the_console_always_hears_and_slack_only_when_configured() -> None:
    lines: list[str] = []
    to, problems = alerts.sinks(lines.append, environ={})
    assert [s.name for s in to] == ["console"] and problems == []
    alerts.send([alert()], to)
    assert lines == [alert().text()]
    to, problems = alerts.sinks(lines.append, environ={alerts.SLACK_ENV: f" {SECRET} "})
    assert [s.name for s in to] == ["console", "slack"] and problems == []
    to, problems = alerts.sinks(lines.append, environ={alerts.SLACK_ENV: "http://plain.example/x"})
    assert [s.name for s in to] == ["console"]
    assert problems == ["slack alerts off: HIRESTREAM_SLACK_WEBHOOK must be an https URL"]
