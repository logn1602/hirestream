"""What every HireStream DAG shares (SPEC §15, ADR-0044).

A task runs one `hirestream` command: the CLI from the image's own virtualenv, in
`HIRESTREAM_HOME`. Airflow's Python never imports the package, so the DAGs hold no pipeline
logic. Each task retries twice with exponential backoff and has a timeout of its own, and a DAG
runs one run at a time.
"""

from __future__ import annotations

import hashlib
import json
import os
import shlex
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk.exceptions import AirflowFailException

HOME = os.environ.get("HIRESTREAM_HOME", "/opt/hirestream")
RETRIES = 2
RETRY_DELAY = timedelta(minutes=1)
BACKOFF = 2.0  # each wait doubles: 1 minute, then 2 (Airflow 3 takes the multiplier)
MAX_RETRY_DELAY = timedelta(minutes=10)

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "hirestream",
    "retries": RETRIES,
    "retry_delay": RETRY_DELAY,
    "retry_exponential_backoff": BACKOFF,
    "max_retry_delay": MAX_RETRY_DELAY,
}
DAG_DEFAULTS: dict[str, Any] = {
    "default_args": DEFAULT_ARGS,
    "max_active_runs": 1,
    "catchup": False,
    "tags": ["hirestream"],
}


def run_hash(run_id: str) -> str:
    """Eight hex digits of a DAG run's id. A run's tasks, retries and clears included, share
    them, and two runs don't, even after Airflow's database is reset, since Airflow's id holds
    the moment it was triggered (ADR-0046)."""
    return hashlib.sha256(run_id.encode()).hexdigest()[:8]


def simulated_day(logical_date: datetime | None, form: str = "%Y-%m-%d") -> str:
    """The simulated day a run processes: its logical date's, in UTC (ADR-0046). Airflow 3 can
    trigger a run without one; such a run fails as its first tasks render, without retries,
    since there is no day to process."""
    if logical_date is None:
        raise AirflowFailException(
            "this DAG runs for a simulated day: trigger it with a logical date, such as "
            "2025-03-31T00:00:00+00:00 (make airflow-daily DATE=2025-03-31)"
        )
    return logical_date.astimezone(UTC).strftime(form)


def step_states(found: Mapping[str, Mapping[str, str | None]], run_id: str, own: str) -> str:
    """The run's task states as `hirestream run summary --states` takes them (ADR-0048): JSON of
    each step, a task's id with hyphens, to its state; the summary's own task left out. `found`
    is what `ti.get_task_states(run_ids=[run_id])` returns, by run id then task id."""
    tasks = found.get(run_id, {})
    states = {task.replace("_", "-"): state for task, state in tasks.items() if task != own}
    return json.dumps(dict(sorted(states.items())), separators=(",", ":"))


def utc(moment: datetime) -> str:
    """A moment as ISO-8601 in UTC, such as a DAG run's start."""
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


# A DAG's user_defined_filters
FILTERS: dict[str, Any] = {
    "run_hash": run_hash,
    "simulated_day": simulated_day,
    "step_states": step_states,
    "utc": utc,
}


def hirestream(task_id: str, *args: str, timeout: timedelta, **kwargs: Any) -> BashOperator:
    """A task that runs `hirestream <args>`, each argument quoted. An argument may be a Jinja
    template, such as `{{ ds }}`: Airflow renders it inside the quotes."""
    return BashOperator(
        task_id=task_id,
        bash_command=" ".join(["hirestream", *(shlex.quote(arg) for arg in args)]),
        cwd=HOME,
        execution_timeout=timeout,
        skip_on_exit_code=None,  # exit 99 would skip the task: any failure is a failure here
        **kwargs,
    )
