"""`hirestream_check` (manual, ADR-0044): can the image run the pipeline? One task runs
`hirestream doctor --databases` as the scheduler runs any task: Java 17, the pinned pyspark, the
shipped files, the mounted lake, a Spark job, and both databases."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.sdk import DAG
from hirestream_common import DAG_DEFAULTS, hirestream

with DAG(
    dag_id="hirestream_check",
    description="Check that the image can run the pipeline (hirestream doctor)",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    **DAG_DEFAULTS,
):
    hirestream("doctor", "doctor", "--databases", timeout=timedelta(minutes=5))
