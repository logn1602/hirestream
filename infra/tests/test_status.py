"""infra/status.sh (`make aws-status`) on what a destroyed stack leaves behind: an EMR Serverless
application, TERMINATED, and its job runs in the tagging index, and the log groups its Lambdas made
(T4.3b); a deleted VPC's parts in the tagging index (T4.4b); GitHub's OIDC provider, which
carries no stack-name tag (T4.5b). A stub `aws` on PATH answers the calls; every other service
reports nothing."""

import os
import subprocess
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "status.sh"
ACCOUNT = "000000000000"
STUB = """#!/usr/bin/env bash
app=""
prev=""
ec2=""
for arg in "$@"; do
  [ "$prev" = --application-id ] && app=$arg
  case "$prev" in --vpc-endpoint-ids | --subnet-ids | --vpc-ids | --group-ids) ec2=$arg ;; esac
  prev=$arg
done
case "$*" in
  *"sts get-caller-identity"*"--query Account"*) echo "$STUB_ACCOUNT" ;;
  *"sts get-caller-identity"*) echo "arn:aws:iam::$STUB_ACCOUNT:user/test" ;;
  *"ec2 describe-regions"*) echo us-east-1 ;;
  *"cloudformation list-stacks"*) cat "$STUB_STACKS" ;;
  *"get-resources"*) cat "$STUB_TAGGED" ;;
  *"describe-log-groups"*) cat "$STUB_LOGS" ;;
  *"secretsmanager list-secrets --include-planned-deletion"*) cat "$STUB_SECRETS" ;;
  *"ec2 describe-"*"-ids "*)
    state=$(sed -n "s/^$ec2 //p" "$STUB_EC2")
    case "$state" in
      "") echo "An error occurred (InvalidVpcEndpointId.NotFound): no $ec2" >&2; exit 254 ;;
      denied) echo "An error occurred (UnauthorizedOperation)" >&2; exit 254 ;;
      *) echo "$state" ;;
    esac ;;
  *"emr-serverless get-application"*)
    state=$(sed -n "s/^$app //p" "$STUB_APPS")
    case "$state" in
      "") echo "An error occurred (ResourceNotFoundException): no $app" >&2; exit 254 ;;
      denied) echo "An error occurred (AccessDeniedException)" >&2; exit 254 ;;
      *) echo "$state" ;;
    esac ;;
  *) ;;
esac
"""


def app_arn(app: str, run: str | None = None) -> str:
    arn = f"arn:aws:emr-serverless:us-east-1:{ACCOUNT}:/applications/{app}"
    return arn if run is None else f"{arn}/jobruns/{run}"


def status(
    tmp_path: Path,
    tagged: list[str],
    apps: dict[str, str],
    logs: tuple[str, ...] = (),
    secrets: tuple[str, ...] = (),
    ec2: dict[str, str] | None = None,
    stacks: tuple[str, ...] = (),
) -> tuple[int, str]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "aws").write_text(STUB)
    (bin_dir / "aws").chmod(0o755)
    (tmp_path / "tagged").write_text("".join(f"{arn}\tNone\n" for arn in tagged))
    (tmp_path / "apps").write_text("".join(f"{a} {s}\n" for a, s in apps.items()))
    (tmp_path / "logs").write_text("\t".join(logs) or "None")
    (tmp_path / "secrets").write_text("\t".join(secrets) or "None")
    (tmp_path / "ec2").write_text("".join(f"{i} {s}\n" for i, s in (ec2 or {}).items()))
    (tmp_path / "stacks").write_text("".join(f"{s}\tCREATE_COMPLETE\n" for s in stacks))
    env = {
        **os.environ,
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "STUB_ACCOUNT": ACCOUNT,
        "STUB_TAGGED": str(tmp_path / "tagged"),
        "STUB_APPS": str(tmp_path / "apps"),
        "STUB_LOGS": str(tmp_path / "logs"),
        "STUB_SECRETS": str(tmp_path / "secrets"),
        "STUB_EC2": str(tmp_path / "ec2"),
        "STUB_STACKS": str(tmp_path / "stacks"),
    }
    done = subprocess.run(
        ["bash", str(SCRIPT), "test-profile"], env=env, capture_output=True, text=True, check=False
    )
    return done.returncode, done.stdout + done.stderr


def test_a_destroyed_application_and_its_job_runs_are_not_left_behind(tmp_path: Path) -> None:
    tagged = [app_arn("00gone"), app_arn("00gone", "jr1"), app_arn("00gone", "jr2")]
    tagged += [app_arn("00forgotten", "jr3")]  # EMR no longer knows the application
    code, out = status(tmp_path, tagged, {"00gone": "TERMINATED"})
    assert code == 0, out
    assert "== nothing of a session left" in out
    assert ACCOUNT not in out


def test_a_live_application_and_one_it_cannot_look_up_are_left_behind(tmp_path: Path) -> None:
    tagged = [app_arn("00live"), app_arn("00live", "jr1"), app_arn("00hidden", "jr2")]
    code, out = status(tmp_path, tagged, {"00live": "STOPPED", "00hidden": "denied"})
    assert code == 1
    assert "== LEFT BEHIND (3)" in out
    assert "tagged: arn:aws:emr-serverless:us-east-1:<account>:/applications/00live " in out
    assert ACCOUNT not in out


def test_a_session_stacks_log_groups_are_left_behind_and_a_persistent_ones_listed(
    tmp_path: Path,
) -> None:
    lake = "/aws/lambda/HirestreamLake-CustomS3AutoDeleteObjectsCustomReso-abc"
    oidc = "/aws/lambda/HirestreamGithubOidc-CustomAWSCDKOpenIdConnect-def"
    code, out = status(tmp_path, [], {}, logs=(lake, oidc))
    assert code == 1
    assert f"   log groups: {lake}\n" in out
    assert f"-- us-east-1: log groups: {oidc}\n" in out
    assert "== LEFT BEHIND (1)" in out


def test_a_persistent_stacks_log_groups_alone_leave_nothing_behind(tmp_path: Path) -> None:
    oidc = "/aws/lambda/HirestreamGithubOidc-CustomAWSCDKOpenIdConnect-def"
    code, out = status(tmp_path, [], {}, logs=(oidc,))
    assert code == 0, out
    assert "== nothing of a session left" in out


def test_a_secret_waiting_to_be_deleted_is_left_behind(tmp_path: Path) -> None:
    """A deleted namespace's admin secret can wait out a recovery window; `make cloud-destroy`
    deletes it at once (infra/sweep-secrets.sh), so one still listed is left behind."""
    code, out = status(tmp_path, [], {}, secrets=("redshift!hirestream-hirestream_admin",))
    assert code == 1
    assert (
        "   secretsmanager list-secrets --include-planned-deletion: "
        "redshift!hirestream-hirestream_admin\n" in out
    )


def ec2_arn(part: str) -> str:
    return f"arn:aws:ec2:us-east-1:{ACCOUNT}:{part}"


def test_a_deleted_vpcs_parts_still_in_the_tagging_index_are_not_left_behind(
    tmp_path: Path,
) -> None:
    tagged = [ec2_arn("vpc-endpoint/vpce-gone"), ec2_arn("subnet/subnet-gone")]
    tagged += [ec2_arn("vpc/vpc-gone"), ec2_arn("security-group/sg-gone")]
    code, out = status(tmp_path, tagged, {})
    assert code == 0, out
    assert "== nothing of a session left" in out


def test_a_vpc_part_that_exists_or_cannot_be_described_is_left_behind(tmp_path: Path) -> None:
    tagged = [ec2_arn("subnet/subnet-live"), ec2_arn("vpc-endpoint/vpce-hidden")]
    tagged += [ec2_arn("vpc-endpoint/vpce-gone")]
    code, out = status(
        tmp_path, tagged, {}, ec2={"subnet-live": "subnet-live", "vpce-hidden": "denied"}
    )
    assert code == 1
    assert "== LEFT BEHIND (2)" in out
    assert "tagged: arn:aws:ec2:us-east-1:<account>:subnet/subnet-live " in out
    assert "vpce-hidden" in out and "vpce-gone" not in out
    assert ACCOUNT not in out


GITHUB_PROVIDER = f"arn:aws:iam::{ACCOUNT}:oidc-provider/token.actions.githubusercontent.com"
PERSISTENT = ("HirestreamMonitoring", "HirestreamGithubOidc", "CDKToolkit")


def test_githubs_oidc_provider_is_not_left_behind_while_its_stack_is_up(tmp_path: Path) -> None:
    """IAM resources get no `aws:cloudformation:stack-name` tag, so the tagging index lists the
    provider with the project's tags only (T4.5b: `destroy.yml` failed on it)."""
    code, out = status(tmp_path, [GITHUB_PROVIDER], {}, stacks=PERSISTENT)
    assert code == 0, out
    assert "== nothing of a session left" in out
    assert ACCOUNT not in out


def test_an_oidc_provider_without_its_stack_or_another_one_is_left_behind(tmp_path: Path) -> None:
    other = f"arn:aws:iam::{ACCOUNT}:oidc-provider/accounts.example.com"
    code, out = status(tmp_path, [GITHUB_PROVIDER, other], {}, stacks=PERSISTENT)
    assert code == 1
    assert "== LEFT BEHIND (1)" in out
    assert "tagged: arn:aws:iam::<account>:oidc-provider/accounts.example.com " in out

    orphan = tmp_path / "orphan"
    orphan.mkdir()
    code, out = status(orphan, [GITHUB_PROVIDER], {}, stacks=("HirestreamMonitoring", "CDKToolkit"))
    assert code == 1
    assert (
        "tagged: arn:aws:iam::<account>:oidc-provider/token.actions.githubusercontent.com " in out
    )
