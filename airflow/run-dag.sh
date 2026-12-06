#!/usr/bin/env bash
# Triggers a DAG through the scheduler, as the UI's Trigger button does, and waits for the run:
# `make airflow-check`, `make airflow-daily`, `make airflow-backfill` and `make airflow-live-tail`
# (ADR-0044, ADR-0046, ADR-0049, ADR-0053). Runs inside the scheduler's container, fed on stdin:
#   docker compose ... exec -T airflow-scheduler bash -s <dag_id> [options] < airflow/run-dag.sh
# Options:
#   --date D      the run's logical date, D 00:00 UTC (the simulated day of hirestream_daily
#                 and hirestream_backfill), or later on D with --rerun
#   --conf JSON   the run's params, as JSON
#   --clear       instead of a new run, clear the latest run for --date's day and wait for it to
#                 run again: only the latest run may run again (ADR-0054)
#   --rerun       a new run for --date under a run id of its own: its logical date is the day at
#                 the current time of day (UTC), which Airflow takes as another logical date and
#                 the DAG as the same simulated day (ADR-0055)
#   --unpause D   unpause DAG D too, first: a DAG whose runs this one triggers
#   --then-wait D once the run succeeds, wait for DAG D's runs created since it was triggered
#                 (the live tail's hirestream_daily runs), and fail unless every one succeeds
#   --logs        print the run's task logs even when it succeeds
#   --timeout S   how long to wait for all of it, in seconds (default 900)
# Prints each task's state, and the logs of any that did not succeed. Exits 1 unless the run
# succeeds within the timeout.
set -euo pipefail

usage="usage: run-dag.sh <dag_id> [--date YYYY-MM-DD] [--conf JSON] [--clear | --rerun]"
usage+=" [--unpause D] [--then-wait D] [--logs] [--timeout S]"
dag="${1:?${usage}}"
shift
day="" conf="" clear=false rerun=false timeout=900 then_wait="" show_logs=false unpause=()
while (($#)); do
  case "$1" in
    --date) day="${2:?${usage}}" && shift 2 ;;
    --conf) conf="${2:?${usage}}" && shift 2 ;;
    --clear) clear=true && shift ;;
    --rerun) rerun=true && shift ;;
    --unpause) unpause+=("${2:?${usage}}") && shift 2 ;;
    --then-wait) then_wait="${2:?${usage}}" && shift 2 ;;
    --logs) show_logs=true && shift ;;
    --timeout) timeout="${2:?${usage}}" && shift 2 ;;
    *) echo "run-dag.sh: unknown option $1; ${usage}" >&2 && exit 2 ;;
  esac
done

if [[ "${rerun}" == true ]]; then
  [[ -n "${day}" ]] || { echo "run-dag.sh: --rerun needs --date" >&2 && exit 2; }
  [[ "${clear}" == false ]] || { echo "run-dag.sh: --clear or --rerun, not both" >&2 && exit 2; }
fi

runs() {
  airflow dags list-runs "${dag}" -o json 2>/dev/null
}

for other in "${unpause[@]}"; do
  airflow dags unpause "${other}" >/dev/null
done
airflow dags unpause "${dag}" >/dev/null
since=$(date -u +%Y-%m-%dT%H:%M:%S+00:00)
if [[ "${clear}" == true ]]; then
  [[ -n "${day}" ]] || { echo "run-dag.sh: --clear needs --date" >&2 && exit 2; }
  # list-runs puts the newest first, so this is the day's latest run, whatever its time of day.
  run_id=$(runs | python -c '
import json, sys
found = [r["run_id"] for r in json.load(sys.stdin) if r["logical_date"].startswith(sys.argv[1])]
print(found[0] if found else "")
' "${day}T")
  [[ -n "${run_id}" ]] || { echo "${dag}: no run for ${day} to clear" >&2 && exit 1; }
  airflow dags clear "${dag}" --run-id "${run_id}" --yes >/dev/null
  echo "${dag}: cleared ${run_id}"
else
  now=$(date -u +%Y%m%dT%H%M%SZ)
  run_id="manual__${now}" at="00:00:00" again=""
  if [[ "${rerun}" == true ]]; then
    run_id="rerun__${day}__${now}" at="${now:9:2}:${now:11:2}:${now:13:2}"
    [[ "${at}" != 00:00:00 ]] || at=00:00:01 # 00:00 is the day's first run
    again=" again, at ${at} UTC: a run id of its own"
  fi
  args=(--run-id "${run_id}")
  if [[ -n "${day}" ]]; then args+=(--logical-date "${day}T${at}+00:00"); fi
  if [[ -n "${conf}" ]]; then args+=(--conf "${conf}"); fi
  airflow dags trigger "${dag}" "${args[@]}" >/dev/null
  echo "${dag}: triggered ${run_id}${day:+ for ${day}}${again}"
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
logs="/opt/airflow/logs/dag_id=${dag}/run_id=${run_id}"
if [[ "${state}" != success ]]; then
  find "${logs}" -name '*.log' -print -exec tail -n 60 {} \; 2>/dev/null || true
  exit 1
fi
if [[ "${show_logs}" == true ]]; then
  find "${logs}" -name '*.log' -print -exec tail -n 200 {} \; 2>/dev/null || true
fi
[[ -n "${then_wait}" ]] || exit 0

# The runs of ${then_wait} created since the trigger: how many are still to finish, then a line
# per run (logical date, state, seconds from start to end).
created() {
  airflow dags list-runs "${then_wait}" -o json 2>/dev/null | python -c '
import json, sys
from datetime import datetime
since, report = datetime.fromisoformat(sys.argv[1]), sys.argv[2] == "report"
runs = sorted(
    (r for r in json.load(sys.stdin) if datetime.fromisoformat(r["run_after"]) >= since),
    key=lambda r: r["logical_date"],
)
if not report:
    print(sum(r["state"] not in ("success", "failed") for r in runs), len(runs))
for r in runs if report else ():
    took = ""
    if r["start_date"] and r["end_date"]:
        seconds = datetime.fromisoformat(r["end_date"]) - datetime.fromisoformat(r["start_date"])
        took = f"{seconds.total_seconds():.0f} s"
    print(r["logical_date"][:10], r["state"], took, r["run_id"])
' "${since}" "$1"
}
echo "${then_wait}: waiting for the runs ${dag} triggered"
shown=""
while :; do
  read -r open total < <(created count) || {
    echo "${then_wait}: can't list its runs" >&2 && exit 1
  }
  if [[ "${open} ${total}" != "${shown}" ]]; then
    echo "${then_wait}: $((total - open)) of ${total} runs finished"
    shown="${open} ${total}"
  fi
  ((open == 0)) && break
  if (($(date +%s) > deadline)); then
    echo "${then_wait}: ${open} of ${total} runs still unfinished after ${timeout} s" >&2
    break
  fi
  sleep 10
done
report=$(created report)
[[ -z "${report}" ]] || echo "${report}"
if ((open > 0)) || { ((total > 0)) && grep -qv " success " <<<"${report}"; }; then
  echo "${then_wait}: not every run ${dag} triggered succeeded" >&2
  exit 1
fi
