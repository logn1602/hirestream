#!/usr/bin/env bash
# Delete the log groups a session stack's Lambdas made at run time, once the stack is gone:
# CloudFormation never made them, so `cdk destroy` leaves them behind (T4.3b: the lake's
# auto-delete handler, one log group per deploy). A retention period would only empty them.
# A stack that still exists keeps its log groups. Exits 1 when it can't tell whether a stack
# exists or a delete fails. Usage: infra/sweep-logs.sh [profile]
set -uo pipefail

PROFILE="${1:-${AWS_PROFILE:-hirestream}}"
SESSION="HirestreamLake HirestreamStreaming HirestreamCompute HirestreamWarehouse"
aws_() { aws --profile "$PROFILE" --region us-east-1 "$@"; }
errors=$(mktemp)
trap 'rm -f "$errors"' EXIT

status=0
for stack in $SESSION; do
  if aws_ cloudformation describe-stacks --stack-name "$stack" --query 'Stacks[0].StackName' \
    --output text >/dev/null 2>"$errors"; then
    continue # still deployed: its Lambdas may write again
  fi
  if ! grep -q "does not exist" "$errors"; then
    echo "could not tell whether $stack exists: $(tail -1 "$errors")" >&2
    status=1
    continue
  fi
  if ! groups=$(aws_ logs describe-log-groups --log-group-name-prefix "/aws/lambda/$stack-" \
    --query 'logGroups[].logGroupName' --output text 2>"$errors"); then
    echo "could not list $stack's log groups: $(tail -1 "$errors")" >&2
    status=1
    continue
  fi
  for group in $groups; do # Lambda log group names hold no spaces
    [ "$group" = None ] && continue
    if aws_ logs delete-log-group --log-group-name "$group" 2>"$errors"; then
      echo "deleted log group $group"
    elif grep -q ResourceNotFound "$errors"; then
      : # gone since the listing
    else
      echo "could not delete log group $group: $(tail -1 "$errors")" >&2
      status=1
    fi
  done
done
exit "$status"
