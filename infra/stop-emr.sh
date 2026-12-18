#!/usr/bin/env bash
# Stop HirestreamCompute's EMR Serverless application and wait until it has stopped, so that
# `cdk destroy` can delete it: CloudFormation refuses to delete a started application, and one
# stays started for its idle timeout (15 minutes) after a job (T4.3b). EMR refuses to stop an
# application with a job still running, and so does this script: cancel the job first.
# Exits 0 when there is no application to stop. Usage: infra/stop-emr.sh [profile]
set -uo pipefail

PROFILE="${1:-${AWS_PROFILE:-hirestream}}"
POLL_SECONDS="${STOP_EMR_POLL_SECONDS:-10}"
POLLS="${STOP_EMR_POLLS:-60}" # ten minutes at the default pace
aws_() { aws --profile "$PROFILE" --region us-east-1 "$@"; }
state() { aws_ emr-serverless get-application --application-id "$1" --query application.state \
  --output text 2>/dev/null; }

app=$(aws_ cloudformation describe-stacks --stack-name HirestreamCompute \
  --query "Stacks[0].Outputs[?OutputKey=='ApplicationId'].OutputValue | [0]" --output text \
  2>/dev/null) || exit 0 # no stack, nothing to stop
if [ -z "$app" ] || [ "$app" = None ]; then exit 0; fi

asked=""
for _ in $(seq "$POLLS"); do
  now=$(state "$app") || exit 0 # the application is gone
  case "$now" in
    CREATED | STOPPED | TERMINATED)
      if [ -n "$asked" ]; then echo "EMR application $app is $now"; fi
      exit 0
      ;;
    STARTED)
      if [ -z "$asked" ]; then
        if ! aws_ emr-serverless stop-application --application-id "$app" >/dev/null; then
          echo "could not stop EMR application $app: is a job still running?" >&2
          exit 1
        fi
        echo "stopping EMR application $app"
        asked=1
      fi
      ;;
  esac
  sleep "$POLL_SECONDS"
done
echo "EMR application $app is still $now; cdk destroy would fail on it" >&2
exit 1
