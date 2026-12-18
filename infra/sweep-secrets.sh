#!/usr/bin/env bash
# Delete the warehouse's admin secret once HirestreamWarehouse is gone (ADR-0062). Redshift made
# it for the namespace (ManageAdminPassword), so CloudFormation never held it, and a deleted
# namespace's secret can wait out a recovery window, which `make aws-status` lists as left
# behind. So it is deleted here at once, with no recovery. While the stack exists the secret is
# its namespace's and stays. Exits 1 when it can't tell whether the stack exists, can't list the
# secrets or a delete fails. Usage: infra/sweep-secrets.sh [profile]
set -uo pipefail

PROFILE="${1:-${AWS_PROFILE:-hirestream}}"
STACK=HirestreamWarehouse
# Redshift names it redshift!<namespace>-<admin user>, and owns it.
FILTERS=("Key=owning-service,Values=redshift" "Key=name,Values=redshift!hirestream")
aws_() { aws --profile "$PROFILE" --region us-east-1 "$@"; }
errors=$(mktemp)
trap 'rm -f "$errors"' EXIT

if aws_ cloudformation describe-stacks --stack-name "$STACK" --query 'Stacks[0].StackName' \
  --output text >/dev/null 2>"$errors"; then
  exit 0 # still deployed: the secret is its namespace's
fi
if ! grep -q "does not exist" "$errors"; then
  echo "could not tell whether $STACK exists: $(tail -1 "$errors")" >&2
  exit 1
fi
if ! names=$(aws_ secretsmanager list-secrets --include-planned-deletion --filters "${FILTERS[@]}" \
  --query 'SecretList[].Name' --output text 2>"$errors"); then
  echo "could not list the warehouse's secrets: $(tail -1 "$errors")" >&2
  exit 1
fi
status=0
for name in $names; do # Redshift's secret names hold no spaces
  [ "$name" = None ] && continue
  if aws_ secretsmanager delete-secret --secret-id "$name" --force-delete-without-recovery \
    >/dev/null 2>"$errors"; then
    echo "deleted secret $name"
  elif grep -q ResourceNotFound "$errors"; then
    : # gone since the listing
  else
    echo "could not delete secret $name: $(tail -1 "$errors")" >&2
    status=1
  fi
done
exit "$status"
