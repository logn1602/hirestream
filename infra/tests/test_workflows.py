"""deploy.yml and destroy.yml (SPEC §17, ADR-0063): started by hand only, in the aws-demo
environment only, with AWS credentials only through OIDC and the account id only from the
environment's secret, running the same make targets the laptop runs. GitHub doesn't check a
workflow that only `workflow_dispatch` starts until it is on main, so these tests are the check a
pull request gets."""

import json
import os
import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from infra.config import GITHUB_DEPLOY_ROLE, GITHUB_ENVIRONMENT, REGION, SESSION_STACKS
from infra.tests.conftest import STACKS

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"
NAMES = ("deploy", "destroy")
CREDENTIALS = "aws-actions/configure-aws-credentials"


def _text(name: str) -> str:
    return (WORKFLOWS / f"{name}.yml").read_text()


def _workflow(name: str) -> dict[str, Any]:
    found: dict[str, Any] = yaml.safe_load(_text(name))
    return found


def _triggers(workflow: dict[Any, Any]) -> dict[str, Any]:
    # YAML 1.1, which PyYAML reads, takes a bare `on` for true.
    found: dict[str, Any] = workflow["on"] if "on" in workflow else workflow[True]
    return found


def _job(workflow: dict[str, Any]) -> dict[str, Any]:
    jobs: dict[str, dict[str, Any]] = workflow["jobs"]
    (job,) = jobs.values()
    return job


def _step(workflow: dict[str, Any], uses: str) -> dict[str, Any]:
    steps: list[dict[str, Any]] = _job(workflow)["steps"]
    (step,) = [s for s in steps if s.get("uses", "").startswith(f"{uses}@")]
    return step


def _make_variable(name: str) -> str:
    makefile = (ROOT / "Makefile").read_text()
    match = re.search(rf"^{name} [:?]?= (.+)$", makefile, re.MULTILINE)
    assert match, name
    return match.group(1).strip()


@pytest.mark.parametrize("name", NAMES)
def test_started_by_hand_only(name: str) -> None:
    triggers = _triggers(_workflow(name))
    assert set(triggers) == {"workflow_dispatch"}


def test_permissions_are_oidc_and_reading_only() -> None:
    base = {"id-token": "write", "contents": "read"}
    # deploy.yml also reads destroy.yml's runs (infra/check-last-destroy.sh).
    assert _workflow("deploy")["permissions"] == {**base, "actions": "read"}
    assert _workflow("destroy")["permissions"] == base
    for name in NAMES:
        assert "permissions" not in _job(_workflow(name))


@pytest.mark.parametrize("name", NAMES)
def test_one_job_in_the_aws_demo_environment(name: str) -> None:
    job = _job(_workflow(name))
    assert job["environment"] == GITHUB_ENVIRONMENT == "aws-demo"
    assert job["runs-on"] == "ubuntu-latest"
    # Under the deploy role's one-hour session (HirestreamGithubOidc).
    assert job["timeout-minutes"] <= 55


@pytest.mark.parametrize("name", NAMES)
def test_one_shared_queue_that_cancels_nothing(name: str) -> None:
    # `queue: max`: GitHub's default would cancel a pending destroy when a deploy queues.
    assert _workflow(name)["concurrency"] == {
        "group": "aws-demo",
        "cancel-in-progress": False,
        "queue": "max",
    }


@pytest.mark.parametrize("name", NAMES)
def test_every_action_is_pinned_to_a_commit(name: str) -> None:
    lines = [line for line in _text(name).splitlines() if re.match(r"\s*- uses: ", line)]
    assert len(lines) == 4
    for line in lines:
        assert re.fullmatch(r"\s*- uses: [\w.-]+/[\w.-]+@[0-9a-f]{40} # v\d+\.\d+\.\d+", line), line


@pytest.mark.parametrize("name", NAMES)
def test_checkout_keeps_no_token(name: str) -> None:
    assert _step(_workflow(name), "actions/checkout")["with"] == {"persist-credentials": False}


@pytest.mark.parametrize("name", NAMES)
def test_credentials_come_from_oidc_into_the_targets_profile(name: str) -> None:
    assert _step(_workflow(name), CREDENTIALS)["with"] == {
        "aws-region": REGION,
        # The account id from the environment's secret, so GitHub masks it in every log line.
        "role-to-assume": ("arn:aws:iam::${{ secrets.AWS_ACCOUNT_ID }}:role/" + GITHUB_DEPLOY_ROLE),
        "role-session-name": f"hirestream-{name}-${{{{ github.run_id }}}}",
        "aws-profile": _make_variable("CLOUD_PROFILE"),
        "mask-aws-account-id": True,
    }


@pytest.mark.parametrize("name", NAMES)
def test_no_variables_and_no_expressions_in_scripts(name: str) -> None:
    text = _text(name)
    # A variable is printed, expanded, in every step that uses it: the logs are public.
    assert "vars." not in text
    assert set(re.findall(r"secrets\.\w+", text)) == {"secrets.AWS_ACCOUNT_ID"}
    # Inputs and contexts reach a script through `env`, never pasted into its text.
    for step in _job(_workflow(name))["steps"]:
        assert "${{" not in step.get("run", ""), step


def test_deploy_offers_only_session_stacks() -> None:
    stacks = _triggers(_workflow("deploy"))["workflow_dispatch"]["inputs"]["stacks"]
    assert stacks["type"] == "choice"
    assert stacks["default"] in stacks["options"]
    for option in stacks["options"]:
        named = option.split()
        assert named[0] == "HirestreamLake"
        assert set(named) <= set(SESSION_STACKS)
    assert " ".join(SESSION_STACKS) in stacks["options"]  # the T4.6 demo deploys all four


def test_deploy_runs_make_cloud_deploy_with_the_stacks_through_env() -> None:
    steps = _job(_workflow("deploy"))["steps"]
    (deploy,) = [s for s in steps if s.get("name") == "Deploy"]
    assert deploy["run"] == 'make cloud-deploy STACKS="$STACKS"'
    assert deploy["env"] == {"STACKS": "${{ inputs.stacks }}"}


def test_deploy_checks_the_last_destroy_before_it_has_credentials() -> None:
    steps = _job(_workflow("deploy"))["steps"]
    check = next(i for i, s in enumerate(steps) if s.get("run") == "./infra/check-last-destroy.sh")
    signin = next(i for i, s in enumerate(steps) if s.get("uses", "").startswith(CREDENTIALS))
    assert check < signin
    assert steps[check]["env"] == {"GH_TOKEN": "${{ github.token }}"}
    assert os.access(ROOT / "infra" / "check-last-destroy.sh", os.X_OK)


def test_destroy_takes_no_input_and_removes_all_four() -> None:
    assert _triggers(_workflow("destroy"))["workflow_dispatch"] is None
    runs = [s["run"] for s in _job(_workflow("destroy"))["steps"] if "run" in s]
    # No STACKS: `make cloud-destroy` defaults to the four session stacks.
    assert runs[-1] == "make cloud-destroy"


def test_session_stacks_are_named_alike_everywhere() -> None:
    assert set(SESSION_STACKS) <= set(STACKS)
    assert _make_variable("SESSION_STACKS").split() == list(SESSION_STACKS)
    for script in ("status.sh", "sweep-logs.sh"):
        text = (ROOT / "infra" / script).read_text()
        match = re.search(r'^SESSION="(.+)"$', text, re.MULTILINE)
        assert match and match.group(1).split() == list(SESSION_STACKS), script
    status = (ROOT / "infra" / "status.sh").read_text()
    persistent = re.search(r'^PERSISTENT="(.+)"$', status, re.MULTILINE)
    assert persistent
    assert set(persistent.group(1).split()) == set(STACKS) - set(SESSION_STACKS) | {"CDKToolkit"}


def test_the_environment_waits_for_the_owner_and_admits_only_main() -> None:
    settings = json.loads((ROOT / ".github" / "environments" / "aws-demo.json").read_text())
    assert settings == {
        "wait_timer": 0,
        # The only reviewer starts every run, so they must be able to approve their own.
        "prevent_self_review": False,
        "reviewers": [{"type": "User", "id": 90748064}],  # logn1602
        "deployment_branch_policy": {"protected_branches": False, "custom_branch_policies": True},
    }
    policy = json.loads(
        (ROOT / ".github" / "environments" / "aws-demo.branch-policy.json").read_text()
    )
    assert policy == {"name": "main", "type": "branch"}
