#!/usr/bin/env bash
# Warn when the last destroy.yml run created before this deploy didn't succeed: one still waiting
# would run after this deploy and destroy what it makes; one cancelled (by hand, or rejected) or
# failed may have left a session's stacks up. deploy.yml runs this first. It only warns, as an
# annotation and in the job's summary, and never stops the deploy (ADR-0063). One GitHub API call
# for this run's creation time and one for destroy.yml's recent runs.
# Needs GH_TOKEN (actions: read), GITHUB_REPOSITORY and GITHUB_RUN_ID. Always exits 0.
# Usage: infra/check-last-destroy.sh
set -uo pipefail

warn() {
  echo "::warning title=destroy.yml::$1"
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    printf '> [!WARNING]\n> %s\n\n' "$1" >>"$GITHUB_STEP_SUMMARY"
  fi
}

runs="repos/$GITHUB_REPOSITORY/actions"
if ! created=$(gh api "$runs/runs/$GITHUB_RUN_ID" --jq .created_at 2>&1) ||
  ! [[ "$created" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]]; then
  warn "could not read when this run was created ($created): check make aws-status before trusting the last destroy"
  exit 0
fi
# ISO 8601 times in one format compare as text.
filter="[.workflow_runs[] | select(.created_at < \"$created\")] | max_by(.created_at) // empty
  | [.id, .status, (.conclusion // \"none\"), .html_url] | @tsv"
if ! last=$(gh api "$runs/workflows/destroy.yml/runs?per_page=20" --jq "$filter" 2>&1); then
  warn "could not list destroy.yml's runs ($last): check make aws-status before trusting the last destroy"
  exit 0
fi
[ -z "$last" ] && exit 0 # never destroyed from GitHub: nothing to say
IFS=$'\t' read -r id status conclusion url <<<"$last"
if [ "$status" != completed ]; then
  warn "destroy.yml run $id is $status ($url): it may run after this deploy and destroy what it deploys"
elif [ "$conclusion" != success ]; then
  warn "the last destroy.yml run, $id, ended $conclusion ($url): its stacks may still be up; check make aws-status"
fi
exit 0
