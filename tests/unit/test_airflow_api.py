"""Airflow's REST API as the live tail uses it (ADR-0053): signing in, triggering a day's run once,
and refusing a day another lake's run holds. A fake transport stands in for Airflow, and a local
HTTP server for the network."""

import json
import threading
from collections.abc import Iterator, Mapping
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from hirestream.airflow_api import (
    Airflow,
    AirflowError,
    Settings,
    Triggered,
    http_transport,
    run_id,
)

SETTINGS = Settings(url="http://airflow:8080", user="admin", password="secret")
DAY = date(2025, 12, 18)
RUN = "live_tail__2025-12-18__20261206T101500Z-dev-s1602"


class Fake:
    """Airflow's answers, in order, after the sign-in; every request recorded."""

    def __init__(self, *answers: tuple[int, Any], tokens: tuple[str, ...] = ("t1",)) -> None:
        self.answers = list(answers)
        self.tokens = list(tokens)
        self.calls: list[tuple[str, str, Any, dict[str, str]]] = []

    def __call__(
        self, method: str, url: str, body: Any, headers: Mapping[str, str]
    ) -> tuple[int, Any]:
        self.calls.append((method, url, body, dict(headers)))
        if url.endswith("/auth/token"):
            return (201, {"access_token": self.tokens.pop(0)}) if self.tokens else (401, "no")
        return self.answers.pop(0)

    def requests(self) -> list[str]:
        return [f"{m} {u.removeprefix(SETTINGS.url)}" for m, u, _, _ in self.calls]


def test_the_settings_come_from_env_without_showing_the_password() -> None:
    s = Settings.from_env({"AIRFLOW_ADMIN_PASSWORD": "pw", "AIRFLOW_PORT": "18080"})
    assert (s.url, s.user, s.password) == ("http://127.0.0.1:18080", "admin", "pw")
    assert "pw" not in repr(s)
    inside = Settings.from_env(
        {
            "AIRFLOW_ADMIN_PASSWORD": "pw",
            "AIRFLOW_ADMIN_USER": "ops",
            "HIRESTREAM_AIRFLOW_URL": "http://airflow-apiserver:8080/",
        }
    )
    assert (inside.url, inside.user) == ("http://airflow-apiserver:8080", "ops")
    with pytest.raises(AirflowError, match="set AIRFLOW_ADMIN_PASSWORD"):
        Settings.from_env({})
    with pytest.raises(AirflowError, match="still change-me"):
        Settings.from_env({"AIRFLOW_ADMIN_PASSWORD": "change-me"})


def test_a_run_is_named_after_its_day_and_generator_run() -> None:
    assert run_id(DAY, "20261206T101500Z-dev-s1602") == RUN
    with pytest.raises(AirflowError, match="which Airflow refuses"):
        run_id(DAY, "my run")


def test_triggering_signs_in_then_creates_the_days_run() -> None:
    fake = Fake((200, {"dag_run_id": RUN, "state": "queued"}))
    airflow = Airflow(SETTINGS, fake)
    assert airflow.trigger("hirestream_daily", DAY, RUN, "a note") == Triggered(RUN, created=True)
    assert fake.requests() == ["POST /auth/token", "POST /api/v2/dags/hirestream_daily/dagRuns"]
    _, _, sign_in, _ = fake.calls[0]
    assert sign_in == {"username": "admin", "password": "secret"}
    _, _, body, headers = fake.calls[1]
    assert body == {
        "dag_run_id": RUN,
        "logical_date": "2025-12-18T00:00:00Z",
        "conf": {},
        "note": "a note",
    }
    assert headers["Authorization"] == "Bearer t1"


def test_a_conflict_with_the_days_own_run_is_an_earlier_try() -> None:
    """A tail that stopped between triggering a day and recording it triggers it again."""
    fake = Fake((409, {"detail": "Unique constraint violation"}), (200, {"dag_run_id": RUN}))
    found = Airflow(SETTINGS, fake).trigger("hirestream_daily", DAY, RUN, "n")
    assert found == Triggered(RUN, created=False)
    assert fake.requests()[-1] == f"GET /api/v2/dags/hirestream_daily/dagRuns/{RUN}"


def test_a_conflict_with_another_run_of_the_day_is_refused() -> None:
    """Another lake's run, or one triggered by hand: the tail's day would go unprocessed."""
    fake = Fake((409, {"detail": "Unique constraint violation"}), (404, {"detail": "not found"}))
    with pytest.raises(AirflowError, match="already has a run for 2025-12-18 that isn't"):
        Airflow(SETTINGS, fake).trigger("hirestream_daily", DAY, RUN, "n")


def test_an_expired_token_signs_in_again_once() -> None:
    fake = Fake((401, "expired"), (200, {}), tokens=("old", "new"))
    airflow = Airflow(SETTINGS, fake)
    assert airflow.trigger("d", DAY, RUN, "n").created
    assert [h.get("Authorization") for _, _, _, h in fake.calls] == [
        None, "Bearer old", None, "Bearer new"
    ]  # fmt: skip
    again = Fake((401, "expired"), (401, "still"), tokens=("a", "b"))
    with pytest.raises(AirflowError, match="HTTP 401"):
        Airflow(SETTINGS, again).trigger("d", DAY, RUN, "n")


def test_a_refused_sign_in_or_a_failed_trigger_is_an_error() -> None:
    with pytest.raises(AirflowError, match="refused admin's sign-in: HTTP 401"):
        Airflow(SETTINGS, Fake(tokens=())).trigger("d", DAY, RUN, "n")
    with pytest.raises(AirflowError, match="triggering d for 2025-12-18: HTTP 400"):
        Airflow(SETTINGS, Fake((400, {"detail": "bad"}))).trigger("d", DAY, RUN, "n")


def test_the_dag_must_exist_and_run() -> None:
    Airflow(SETTINGS, Fake((200, {"dag_id": "d", "is_paused": False}))).check_runnable("d")
    with pytest.raises(AirflowError, match="d is paused"):
        Airflow(SETTINGS, Fake((200, {"is_paused": True}))).check_runnable("d")
    with pytest.raises(AirflowError, match="has no DAG d"):
        Airflow(SETTINGS, Fake((404, {}))).check_runnable("d")
    with pytest.raises(AirflowError, match="reading DAG d: HTTP 500"):
        Airflow(SETTINGS, Fake((500, "boom"))).check_runnable("d")


class _Handler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/auth/token":
            self._send(201, json.dumps({"access_token": body["username"]}).encode())
        else:
            self._send(409, b"not json")

    def do_GET(self) -> None:
        self._send(200, json.dumps({"auth": self.headers["Authorization"]}).encode())

    def _send(self, status: int, data: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args: object) -> None:
        pass


@pytest.fixture
def server() -> Iterator[str]:
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()
    httpd.server_close()


def test_the_transport_speaks_json_over_http(server: str) -> None:
    airflow = Airflow(Settings(url=server, user="u", password="p"))
    assert airflow.call("GET", "/api/v2/dags/d") == (200, {"auth": "Bearer u"})
    assert http_transport("POST", f"{server}/api/v2/x", {}, {}) == (409, "not json")


def test_an_unreachable_airflow_is_an_error() -> None:
    with pytest.raises(AirflowError, match=r"can't reach Airflow at http://127\.0\.0\.1:9"):
        http_transport("GET", "http://127.0.0.1:9/api/v2/dags/d", None, {})
