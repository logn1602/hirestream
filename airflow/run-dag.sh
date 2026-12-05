#!/usr/bin/env bash
# Triggers a DAG through the scheduler, as the UI's Trigger button does, and waits for the run:
# `make airflow-check`, `make airflow-daily` and `make airflow-backfill` (ADR-0044, ADR-0046,
# ADR-0049). Runs inside the scheduler's container, fed on stdin:
#   docker compose ... exec -T airflow-scheduler bash -s <dag_id> [options] < airflow/run-dag.sh
# Options:
#   --date D      the run's logical date, D 00:00 UTC (the simulated day of hirestream_daily
#                 and hirestream_backfill)
#   --conf JSON   the run's params, as JSON
#   --clear       instead of a new run, clear the run for --date and wait for it to run again
#   --timeout S   how long to wait, in seconds (default 900)
# Prints each task's state, and the logs of any that did not succeed. Exits 1 unless the run
# succeeds within the timeout.
set -euo pipefail

usage="usage: run-dag.sh <dag_id> [--date YYYY-MM-DD] [--conf JSON] [--clear] [--timeout S]"
dag="${1:?${usage}}"
shift
day="" conf="" clear=false timeout=900
while (($#)); do
  case "$1" in
    --date) day="${2:?${usage}}" && shift 2 ;;
    --conf) conf="${2:?${usage}}" && shift 2 ;;
    --clear) clear=true && shift ;;
    --timeout) timeout="${2:?${usage}}" && shift 2 ;;
    *) echo "run-dag.sh: unknown option $1; ${usage}" >&2 && exit 2 ;;
  esac
done

runs() {
  airflow dags list-runs "${dag}" -o json 2>/dev/null
}

airflow dags unpause "${dag}" >/dev/null
if [[ "${clear}" == true ]]; then
  [[ -n "${day}" ]] || { echo "run-dag.sh: --clear needs --date" >&2 && exit 2; }
  run_id=$(runs | python -c '
import json, sys
found = [r["run_id"] for r in json.load(sys.stdin) if r["logical_date"].startswith(sys.argv[1])]
print(found[0] if found else "")
' "${day}T00:00:00")
  [[ -n "${run_id}" ]] || { echo "${dag}: no run for ${day} to clear" >&2 && exit 1; }
  airflow dags clear "${dag}" --run-id "${run_id}" --yes >/dev/null
  echo "${dag}: cleared ${run_id}"
else
  run_id="manual__$(date -u +%Y%m%dT%H%M%SZ)"
  args=(--run-id "${run_id}")
  if [[ -n "${day}" ]]; then args+=(--logical-date "${day}T00:00:00+00:00"); fi
  if [[ -n "${conf}" ]]; then args+=(--conf "${conf}"); fi
  airflow dags trigger "${dag}" "${args[@]}" >/dev/null
  echo "${dag}: triggered ${run_id}${day:+ for ${day}}"
fi

state=queued
started=$(date +%s)
deadline=$((started + timeout))
while [[ "${state}" != success && "${state}" != failed ]]; do
  if (($(date +%s) > deadline)); then
    echo "${dag}: still ${state} after ${timeout} s" >&2
    break
  fi
  sleep 5
  state=$(runs | python -c '
import json, sys
found = [r["state"] for r in json.load(sys.stdin) if r["run_id"] == sys.argv[1]]
print(found[0] if found else "queued")
' "${run_id}")
done

echo "${dag}: ${state} in $(($(date +%s) - started)) s"
airflow tasks states-for-dag-run "${dag}" "${run_id}" -o plain 2>/dev/null || true
if [[ "${state}" != success ]]; then
  logs="/opt/airflow/logs/dag_id=${dag}/run_id=${run_id}"
  find "${logs}" -name '*.log' -print -exec tail -n 60 {} \; 2>/dev/null || true
  exit 1
fi
