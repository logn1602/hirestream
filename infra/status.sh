#!/usr/bin/env bash
# What HireStream has in the AWS account, and whether a cloud session left anything behind
# (ADR-0059). Read-only: list, describe and get calls, none of them billed. Every 12-digit
# account id is masked. Exits 1 when a session's stacks or resources remain, 2 when it can't
# sign in. Usage: infra/status.sh [profile]   (default: $AWS_PROFILE, else hirestream)
set -uo pipefail

PROFILE="${1:-${AWS_PROFILE:-hirestream}}"
HOME_REGION=us-east-1
PERSISTENT="HirestreamMonitoring HirestreamGithubOidc CDKToolkit"
SESSION="HirestreamLake HirestreamStreaming HirestreamCompute HirestreamWarehouse"
STACK_TAG="Tags[?Key=='aws:cloudformation:stack-name'].Value | [0]"

errors=$(mktemp)
unchecked=$(mktemp)
trap 'rm -f "$errors" "$unchecked"' EXIT
mask() { sed -E 's/[0-9]{12}/<account>/g'; }
# A call's output; on an error, nothing, and the error is noted as a place not checked. Calls run
# in subshells, so the notes go to a file.
call() {
  if ! aws --profile "$PROFILE" "$@" 2>"$errors"; then
    local what="$*"
    echo "${what%% --query*}: $(tail -1 "$errors")" | mask >>"$unchecked"
  fi
}

account=$(aws --profile "$PROFILE" sts get-caller-identity --query Account --output text \
  2>/dev/null) || {
  echo "not signed in: aws login --profile $PROFILE"
  exit 2
}
left=()
emr_seen="" # "<region> <application id> <state>" lines, one lookup per application

echo "== identity"
call sts get-caller-identity --query Arn --output text | mask

echo "== budgets: limit and actual spend so far (credits excluded)"
call budgets describe-budgets --account-id "$account" --output text \
  --query 'Budgets[].[BudgetName,TimeUnit,BudgetLimit.Amount,CalculatedSpend.ActualSpend.Amount]'

echo "== stacks in $HOME_REGION"
stacks=$(call cloudformation list-stacks --region "$HOME_REGION" --output text \
  --query "StackSummaries[?StackStatus!='DELETE_COMPLETE'].[StackName,StackStatus]")
echo "${stacks:-none}" | mask
for name in $SESSION; do
  if grep -qw "$name" <<<"$stacks"; then left+=("$HOME_REGION stack $name"); fi
done

regions=$(call ec2 describe-regions --region "$HOME_REGION" --query 'Regions[].RegionName' \
  --output text)
echo "== each enabled Region: tagged project=hirestream outside the persistent stacks"
echo "   ($PERSISTENT), and the services a session runs"
for region in $regions; do
  found=()
  # CloudFormation tags what it makes with its stack's name; the persistent stacks' are expected.
  tagged=$(call resourcegroupstaggingapi get-resources --region "$region" \
    --tag-filters Key=project,Values=hirestream --output text \
    --query "ResourceTagMappingList[].[ResourceARN, $STACK_TAG]")
  while IFS=$'\t' read -r arn stack; do
    [ -z "$arn" ] && continue
    # A stack tagged as a whole (`cdk bootstrap --tags` tags CDKToolkit) is listed by its own ARN,
    # which carries no stack-name tag: take the name from the ARN.
    case "$arn" in
      arn:aws:cloudformation:*:stack/*) stack=${arn#*:stack/} && stack=${stack%%/*} ;;
    esac
    case " $PERSISTENT " in *" $stack "*) continue ;; esac
    case "$arn" in arn:aws:budgets::*) continue ;; esac
    # The PII salt (`make cloud-salt`, ADR-0060): a standard parameter, free, kept between
    # sessions like the budgets, since a lake keeps one salt forever.
    case "$arn" in arn:aws:ssm:*:parameter/hirestream/pii-salt) continue ;; esac
    # GitHub's OIDC provider, HirestreamGithubOidc's (ADR-0063). CloudFormation gives IAM resources
    # no stack-name tag, so it is known by its ARN, and only while its stack is up: a provider that
    # outlives the stack is left behind.
    case "$arn" in
      arn:aws:iam::*:oidc-provider/token.actions.githubusercontent.com)
        if grep -qw HirestreamGithubOidc <<<"$stacks"; then continue; fi
        ;;
    esac
    # A deleted EMR Serverless application stays listed, TERMINATED, with its job runs, for a
    # while after `cdk destroy` (T4.3b); neither costs anything. One lookup per application; an
    # error other than not found keeps the resource listed.
    case "$arn" in
      arn:aws:emr-serverless:*:/applications/*)
        app=${arn#*:/applications/} && app=${app%%/*}
        state=$(grep -m1 "^$region $app " <<<"$emr_seen" | cut -d' ' -f3)
        if [ -z "$state" ]; then
          if state=$(aws --profile "$PROFILE" --region "$region" emr-serverless get-application \
            --application-id "$app" --query application.state --output text 2>"$errors"); then
            :
          elif grep -q ResourceNotFound "$errors"; then
            state=TERMINATED
          else
            state=unknown
          fi
          emr_seen+="$region $app $state"$'\n'
        fi
        if [ "$state" = TERMINATED ]; then continue; fi
        ;;
    esac
    # A deleted VPC's parts can stay listed for an hour or more after `cdk destroy` (T4.4b: the
    # warehouse's endpoint and a subnet). One describe each: EC2 answering not found means gone;
    # any other error keeps the resource listed.
    case "$arn" in
      arn:aws:ec2:*:vpc-endpoint/* | arn:aws:ec2:*:subnet/* | arn:aws:ec2:*:vpc/* | \
        arn:aws:ec2:*:security-group/*)
        part=${arn##*:} && id=${part#*/}
        case "${part%%/*}" in
          vpc-endpoint) describe=(describe-vpc-endpoints --vpc-endpoint-ids) ;;
          subnet) describe=(describe-subnets --subnet-ids) ;;
          vpc) describe=(describe-vpcs --vpc-ids) ;;
          *) describe=(describe-security-groups --group-ids) ;;
        esac
        if ! aws --profile "$PROFILE" --region "$region" ec2 "${describe[@]}" "$id" \
          --output text >/dev/null 2>"$errors" && grep -q '\.NotFound' "$errors"; then
          continue
        fi
        ;;
    esac
    found+=("tagged: $arn ($stack)")
  done <<<"$tagged"
  for service in \
    "emr-serverless list-applications --query applications[?state!='TERMINATED'].[name,state]" \
    "redshift-serverless list-workgroups --query workgroups[].[workgroupName,status]" \
    "redshift-serverless list-namespaces --query namespaces[].[namespaceName,status]" \
    "redshift-serverless list-snapshots --query snapshots[].snapshotName" \
    "kinesis list-streams --query StreamNames" \
    "firehose list-delivery-streams --query DeliveryStreamNames" \
    "ec2 describe-nat-gateways --query NatGateways[?State!='deleted'].NatGatewayId" \
    "ec2 describe-addresses --query Addresses[].PublicIp" \
    "ec2 describe-vpc-endpoints --query VpcEndpoints[].VpcEndpointId" \
    "secretsmanager list-secrets --include-planned-deletion --query SecretList[].Name"; do
    # shellcheck disable=SC2086  # each entry is split into its words on purpose
    out=$(call --region "$region" $service --output text)
    if [ -n "$out" ] && [ "$out" != "None" ]; then found+=("${service%% --query*}: $out"); fi
  done
  # Log groups a Lambda made at run time outlive their stack. A session stack's count as left
  # behind (`make cloud-destroy` sweeps them, infra/sweep-logs.sh); a persistent stack's are
  # listed, since its Lambdas may write again.
  logs=$(call logs describe-log-groups --region "$region" \
    --log-group-name-prefix /aws/lambda/Hirestream --query 'logGroups[].logGroupName' --output text)
  session_logs=()
  other_logs=()
  for group in $logs; do # Lambda log group names hold no spaces
    [ "$group" = None ] && continue
    owner=${group#/aws/lambda/} && owner=${owner%%-*}
    case " $SESSION " in
      *" $owner "*) session_logs+=("$group") ;;
      *) other_logs+=("$group") ;;
    esac
  done
  if [ ${#session_logs[@]} -gt 0 ]; then found+=("log groups: ${session_logs[*]}"); fi
  if [ ${#other_logs[@]} -gt 0 ]; then echo "-- $region: log groups: ${other_logs[*]}"; fi
  if [ ${#found[@]} -gt 0 ]; then
    echo "-- $region"
    for line in "${found[@]}"; do
      echo "   $line" | mask
      left+=("$region $line")
    done
  fi
done

if [ -s "$unchecked" ]; then
  count=$(wc -l <"$unchecked" | tr -d ' ')
  echo "== not checked ($count): an error, often a service a Region doesn't offer"
  sed 's/^/   /' "$unchecked"
fi
if [ ${#left[@]} -gt 0 ]; then
  echo "== LEFT BEHIND (${#left[@]}): make cloud-destroy, then check again"
  exit 1
fi
echo "== nothing of a session left; what stays: $PERSISTENT and the PII salt parameter, free while idle"
