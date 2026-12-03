"""What every HireStream DAG shares (SPEC §15, ADR-0044).

A task runs one `hirestream` command: the CLI from the image's own virtualenv, in
`HIRESTREAM_HOME`. Airflow's Python never imports the package, so the DAGs hold no pipeline
logic. Each task retries twice with exponential backoff and has a timeout of its own, and a DAG
runs one run at a time.
"""

from __future__ import annotations

import os
import shlex
from datetime import timedelta
from typing import Any

from airflow.providers.standard.operators.bash import BashOperator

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
