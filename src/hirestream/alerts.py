"""Alerts (SPEC §12.1, ADR-0030): every DQ warning and failure, and a failed pipeline run
(ADR-0048), go to the console, and to Slack when `HIRESTREAM_SLACK_WEBHOOK` is set. SNS, the
cloud sink, comes with the monitoring stack that creates its topic (Phase 4).

A DQ alert carries the check id, its table, the observed value against the threshold, the run id
and the check's RUNBOOK section; a run's alert, the step that stopped it and its RUNBOOK
section. The webhook URL is a secret: no message includes it, and a
failed send reports only what kind of error it was. A sink that fails never changes the gate's
result.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Protocol

RUNBOOK: Final = "docs/RUNBOOK.md"
SLACK_ENV: Final = "HIRESTREAM_SLACK_WEBHOOK"
TIMEOUT_SECONDS: Final = 10


@dataclass(frozen=True)
class Alert:
    check_id: str
    table: str
    status: str  # warn or fail
    blocking: bool
    observed: float | None
    threshold: float | None
    run_id: str
    description: str

    @property
    def runbook(self) -> str:
        return f"{RUNBOOK}#{self.check_id.lower()}"

    def text(self) -> str:
        observed = "nothing" if self.observed is None else _number(self.observed)
        against = "" if self.threshold is None else f" vs threshold {_number(self.threshold)}"
        blocking = " (blocking)" if self.blocking and self.status == "fail" else ""
        return (
            f"DQ {self.status.upper()}{blocking} {self.check_id} {self.table}: observed "
            f"{observed}{against}; {self.description} · run {self.run_id} · {self.runbook}"
        )


class Message(Protocol):
    """An alert a sink can send: a DQ result's (`Alert`) or a run's."""

    def text(self) -> str: ...


class Sink(Protocol):
    name: str

    def send(self, alerts: Sequence[Message]) -> None: ...


class ConsoleSink:
    name = "console"

    def __init__(self, echo: Callable[[str], None]) -> None:
        self._echo = echo

    def send(self, alerts: Sequence[Message]) -> None:
        for alert in alerts:
            self._echo(alert.text())


class SlackSink:
    """One message per gate (or run) to a Slack incoming webhook, every alert a line of it."""

    name = "slack"

    def __init__(self, url: str, opener: Callable[..., Any] = urllib.request.urlopen) -> None:
        if not url.startswith("https://"):
            raise ValueError(f"{SLACK_ENV} must be an https URL")
        self._url = url
        self._open = opener

    def send(self, alerts: Sequence[Message]) -> None:
        body = json.dumps({"text": "\n".join(a.text() for a in alerts)}).encode("utf-8")
        request = urllib.request.Request(
            self._url, data=body, headers={"Content-Type": "application/json"}, method="POST"
        )
        with self._open(request, timeout=TIMEOUT_SECONDS) as response:
            response.read()


def sinks(
    echo: Callable[[str], None], environ: Mapping[str, str] | None = None
) -> tuple[list[Sink], list[str]]:
    """The console, plus Slack when its webhook is configured; and a line for a webhook that is
    configured wrong, which leaves Slack out instead of stopping the gate."""
    environ = os.environ if environ is None else environ
    found: list[Sink] = [ConsoleSink(echo)]
    problems: list[str] = []
    if url := environ.get(SLACK_ENV, "").strip():
        try:
            found.append(SlackSink(url))
        except ValueError as exc:
            problems.append(f"slack alerts off: {exc}")
    return found, problems


def send(alerts: Sequence[Message], to: Sequence[Sink]) -> list[str]:
    """Send `alerts` to every sink; returns a line for each sink that failed, without its
    address. Nothing is sent when there is nothing to say."""
    problems: list[str] = []
    if not alerts:
        return problems
    for sink in to:
        try:
            sink.send(alerts)
        except (urllib.error.URLError, OSError, ValueError) as exc:
            code = getattr(exc, "code", None)
            detail = f" {code}" if isinstance(code, int) else ""
            problems.append(f"{sink.name} alert not sent: {type(exc).__name__}{detail}")
    return problems


def _number(value: float) -> str:
    return f"{value:,.0f}" if float(value).is_integer() else f"{value:.4g}"
