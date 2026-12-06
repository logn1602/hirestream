"""Airflow's REST API, as the live tail uses it: a run of a DAG for a simulated day (ADR-0053).

Airflow 3 takes a JWT from `POST /auth/token` (the FAB auth manager's route, a user's name and
password in the body) and creates a run on `POST /api/v2/dags/<dag_id>/dagRuns`. It keeps one run
per run id and per logical date, and answers a second with 409. The tail names each run after the
day and its generator run, so a 409 for a run of that name is one it triggered before: a tail that
stopped between triggering a day and recording it triggers the day again when it lands it again.

Standard library only, like the Metabase client (`hirestream.dashboards.metabase`).
"""

from __future__ import annotations

import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Final

ENV_URL: Final = "HIRESTREAM_AIRFLOW_URL"
ENV_USER: Final = "AIRFLOW_ADMIN_USER"
ENV_PASSWORD: Final = "AIRFLOW_ADMIN_PASSWORD"
# Airflow's default `[scheduler] allowed_run_id_pattern`: a run id it would refuse, checked here.
RUN_ID: Final = re.compile(r"^[A-Za-z0-9_.~:+-]+$")
RUN_PREFIX: Final = "live_tail"


class AirflowError(RuntimeError):
    pass


@dataclass(frozen=True)
class Settings:
    """Where Airflow's API server is and who the tail signs in as: the admin from `.env`. Inside
    the scheduler, `HIRESTREAM_AIRFLOW_URL` names the API server's service; on the laptop it
    defaults to the published port."""

    url: str
    user: str
    password: str = field(repr=False)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env
        password = env.get(ENV_PASSWORD, "")
        if not password:
            raise AirflowError(
                f"set {ENV_PASSWORD} (and {ENV_USER}) to trigger Airflow runs: in .env, run with "
                "`uv run --env-file .env`; the scheduler gets them from docker-compose.airflow.yml"
            )
        if password == "change-me":
            raise AirflowError(f"{ENV_PASSWORD} is still change-me: Airflow refuses it")
        port = env.get("AIRFLOW_PORT") or "8080"
        return cls(
            url=(env.get(ENV_URL) or f"http://127.0.0.1:{port}").rstrip("/"),
            user=env.get(ENV_USER) or "admin",
            password=password,
        )


Transport = Callable[[str, str, Any, Mapping[str, str]], tuple[int, Any]]


def http_transport(method: str, url: str, body: Any, headers: Mapping[str, str]) -> tuple[int, Any]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers=dict(headers))
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        text = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(text)
        except ValueError:
            return exc.code, text[:500]
    except OSError as exc:  # URLError, a refused connection, a timeout
        reason = getattr(exc, "reason", exc)
        raise AirflowError(f"can't reach Airflow at {url.split('/api/')[0]}: {reason}") from exc


def run_id(day: date, generator_run: str) -> str:
    """The id of the run the tail triggers for `day` of a generator run, such as
    `live_tail__2025-12-18__20261206T101500Z-dev-s1602`: the same for every try at that day, and
    different for another lake's."""
    found = f"{RUN_PREFIX}__{day.isoformat()}__{generator_run}"
    if not RUN_ID.match(found):
        raise AirflowError(
            f"generator run {generator_run!r} makes the Airflow run id {found!r}, which Airflow "
            f"refuses: run ids match {RUN_ID.pattern}"
        )
    return found


@dataclass(frozen=True)
class Triggered:
    run_id: str
    created: bool  # False: the run was there already, triggered by an earlier try at the day


class Airflow:
    def __init__(self, settings: Settings, transport: Transport = http_transport) -> None:
        self.settings = settings
        self.transport = transport
        self._token: str | None = None

    def call(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        """One request with the token, signing in first, and again once if the token expired."""
        for attempt in range(2):
            if self._token is None:
                self._token = self._sign_in()
            headers = {"Content-Type": "application/json", "Authorization": f"Bearer {self._token}"}
            status, out = self.transport(method, self.settings.url + path, body, headers)
            if status == 401 and attempt == 0:
                self._token = None
                continue
            return status, out
        raise AssertionError("unreachable")

    def check_runnable(self, dag_id: str) -> None:
        """The DAG exists and isn't paused: a run triggered for a paused DAG waits in the queue
        until someone unpauses it, which would leave the tail's days unprocessed, silently."""
        status, out = self.call("GET", f"/api/v2/dags/{_quote(dag_id)}")
        if status == 404:
            raise AirflowError(f"Airflow at {self.settings.url} has no DAG {dag_id}")
        if status != 200 or not isinstance(out, dict):
            raise AirflowError(f"reading DAG {dag_id}: HTTP {status}: {out}")
        if out.get("is_paused"):
            raise AirflowError(
                f"{dag_id} is paused, so the runs the tail triggers would wait in the queue: "
                f"unpause it (make airflow-live-tail does)"
            )

    def trigger(self, dag_id: str, day: date, run_id: str, note: str) -> Triggered:
        """A run of `dag_id` for `day` (logical date `day` 00:00 UTC) named `run_id`, or the one
        an earlier try created. A run of that day under another name is an error: another
        lake's, or one triggered by hand, which this lake's tail must not take for its own."""
        body = {
            "dag_run_id": run_id,
            "logical_date": f"{day.isoformat()}T00:00:00Z",
            "conf": {},
            "note": note,
        }
        runs = f"/api/v2/dags/{_quote(dag_id)}/dagRuns"
        status, out = self.call("POST", runs, body)
        if status in (200, 201):
            return Triggered(run_id, created=True)
        if status == 409:
            found, _ = self.call("GET", f"{runs}/{_quote(run_id)}")
            if found == 200:
                return Triggered(run_id, created=False)
            raise AirflowError(
                f"{dag_id} already has a run for {day} that isn't {run_id}: another lake's, or "
                "one triggered by hand. Delete it in Airflow (Browse, Dag Runs) and run the tail "
                "again"
            )
        raise AirflowError(f"triggering {dag_id} for {day}: HTTP {status}: {out}")

    def _sign_in(self) -> str:
        s = self.settings
        status, out = self.transport(
            "POST",
            f"{s.url}/auth/token",
            {"username": s.user, "password": s.password},
            {"Content-Type": "application/json"},
        )
        if status not in (200, 201) or not isinstance(out, dict) or "access_token" not in out:
            raise AirflowError(f"Airflow at {s.url} refused {s.user}'s sign-in: HTTP {status}")
        return str(out["access_token"])


def _quote(part: str) -> str:
    return urllib.parse.quote(part, safe="")
