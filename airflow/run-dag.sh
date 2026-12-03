#!/usr/bin/env bash
# Triggers a DAG through the scheduler, as the UI's Trigger button does, and waits for the run:
# `make airflow-check` (ADR-0044). Runs inside the scheduler's container, fed on stdin:
#   docker compose ... exec -T airflow-scheduler bash -s <dag_id> [timeout s] < airflow/run-dag.sh
# Prints each task's state, and the logs of any that did not succeed. Exits 1 unless the run
# succeeds within the timeout.
set -euo pipefail

dag="${1:?usage: run-dag.sh <dag_id> [timeout seconds]}"
timeout="${2:-900}"
run_id="manual__check_$(date -u +%Y%m%dT%H%M%SZ)"

airflow dags unpause "${dag}" >/dev/null
airflow dags trigger "${dag}" --run-id "${run_id}" >/dev/null
echo "${dag}: triggered ${run_id}"

state=queued
deadline=$(($(date +%s) + timeout))
while [[ "${state}" != success && "${state}" != failed ]]; do
  if (($(date +%s) > deadline)); then
    echo "${dag}: still ${state} after ${timeout} s" >&2
    break
  fi
  sleep 5
  state=$(airflow dags list-runs "${dag}" -o json 2>/dev/null | python -c '
import json, sys
runs = [run for run in json.load(sys.stdin) if run["run_id"] == sys.argv[1]]
print(runs[0]["state"] if runs else "queued")
' "${run_id}")
done

echo "${dag}: ${state}"
airflow tasks states-for-dag-run "${dag}" "${run_id}" -o plain 2>/dev/null || true
if [[ "${state}" != success ]]; then
  logs="/opt/airflow/logs/dag_id=${dag}/run_id=${run_id}"
  find "${logs}" -name '*.log' -print -exec tail -n 60 {} \; 2>/dev/null || true
  exit 1
fi
