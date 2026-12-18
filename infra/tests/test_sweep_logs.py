"""infra/sweep-logs.sh, which `make cloud-destroy` runs after `cdk destroy`: the log groups a
session stack's Lambdas made outlive the stack (T4.3b). A stub `aws` on PATH plays the stacks
and the log groups."""

import os
import subprocess
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "sweep-logs.sh"
STUB = """#!/usr/bin/env bash
echo "$*" >>"$STUB_LOG"
arg() { local prev=""; for a in "$@"; do [ "$prev" = "$want" ] && echo "$a"; prev=$a; done; }
case "$*" in
  *"describe-stacks"*)
    want=--stack-name; stack=$(arg "$@")
    case " $STUB_STACKS " in
      *" $stack "*) echo "$stack" ;;
      *) if [ "$stack" = "$STUB_UNKNOWN" ]; then echo "An error occurred (ExpiredToken)" >&2
         else echo "An error occurred (ValidationError): Stack with id $stack does not exist" >&2
         fi; exit 254 ;;
    esac ;;
  *"describe-log-groups"*)
    want=--log-group-name-prefix; prefix=$(arg "$@")
    found=$(grep "^$prefix" "$STUB_GROUPS" | tr '\\n' '\\t')
    echo "${found:-None}" ;;
  *"delete-log-group"*)
    want=--log-group-name; group=$(arg "$@")
    if [ "$group" = "$STUB_STUCK" ]; then echo "An error occurred (AccessDenied)" >&2; exit 254; fi
    grep -vx "$group" "$STUB_GROUPS" >"$STUB_GROUPS.next"; mv "$STUB_GROUPS.next" "$STUB_GROUPS" ;;
  *) exit 99 ;;
esac
"""
LAKE = "/aws/lambda/HirestreamLake-CustomS3AutoDeleteObjectsCustomReso-abc"
LAKE_2 = "/aws/lambda/HirestreamLake-CustomS3AutoDeleteObjectsCustomReso-def"
COMPUTE = "/aws/lambda/HirestreamCompute-Handler-ghi"
OIDC = "/aws/lambda/HirestreamGithubOidc-CustomAWSCDKOpenIdConnect-jkl"


def sweep(
    tmp_path: Path, groups: list[str], stacks: str = "", unknown: str = "", stuck: str = ""
) -> tuple[int, str, list[str], list[str]]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "aws").write_text(STUB)
    (bin_dir / "aws").chmod(0o755)
    (tmp_path / "groups").write_text("".join(f"{g}\n" for g in groups))
    log = tmp_path / "calls"
    log.touch()
    env = {
        **os.environ,
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "STUB_LOG": str(log),
        "STUB_STACKS": stacks,
        "STUB_UNKNOWN": unknown,
        "STUB_STUCK": stuck,
        "STUB_GROUPS": str(tmp_path / "groups"),
    }
    done = subprocess.run(
        ["bash", str(SCRIPT), "test-profile"], env=env, capture_output=True, text=True, check=False
    )
    left = (tmp_path / "groups").read_text().splitlines()
    return done.returncode, done.stdout + done.stderr, left, log.read_text().splitlines()


def test_a_destroyed_stacks_log_groups_are_deleted(tmp_path: Path) -> None:
    code, out, left, calls = sweep(tmp_path, [LAKE, LAKE_2, COMPUTE, OIDC])
    assert code == 0, out
    assert out == "".join(f"deleted log group {g}\n" for g in (LAKE, LAKE_2, COMPUTE))
    assert left == [OIDC]  # a persistent stack's are not the sweep's
    assert all(c.startswith("--profile test-profile --region us-east-1 ") for c in calls)


def test_a_stack_still_deployed_keeps_its_log_groups(tmp_path: Path) -> None:
    code, out, left, _ = sweep(tmp_path, [LAKE, COMPUTE], stacks="HirestreamCompute")
    assert (code, out) == (0, f"deleted log group {LAKE}\n")
    assert left == [COMPUTE]


def test_nothing_to_sweep(tmp_path: Path) -> None:
    code, out, left, _ = sweep(tmp_path, [OIDC])
    assert (code, out, left) == (0, "", [OIDC])


def test_a_stack_it_cannot_look_up_is_left_alone_and_fails_the_sweep(tmp_path: Path) -> None:
    code, out, left, _ = sweep(tmp_path, [LAKE, COMPUTE], unknown="HirestreamLake")
    assert code == 1
    assert "could not tell whether HirestreamLake exists: An error occurred (ExpiredToken)" in out
    assert f"deleted log group {COMPUTE}" in out
    assert left == [LAKE]


def test_a_failed_delete_fails_the_sweep_after_the_rest(tmp_path: Path) -> None:
    code, out, left, _ = sweep(tmp_path, [LAKE, LAKE_2], stuck=LAKE)
    assert code == 1
    assert f"could not delete log group {LAKE}: An error occurred (AccessDenied)" in out
    assert left == [LAKE]
