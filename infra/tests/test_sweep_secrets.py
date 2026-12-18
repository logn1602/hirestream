"""infra/sweep-secrets.sh, which `make cloud-destroy` runs after `cdk destroy`: the warehouse's
admin secret, which Redshift made for the namespace, is deleted at once when the stack is gone,
even while it waits out a recovery window (ADR-0062). A stub `aws` on PATH plays the stack and
the secrets."""

import os
import subprocess
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "sweep-secrets.sh"
STUB = """#!/usr/bin/env bash
echo "$*" >>"$STUB_LOG"
arg() { local prev=""; for a in "$@"; do [ "$prev" = "$want" ] && echo "$a"; prev=$a; done; }
case "$*" in
  *"describe-stacks"*)
    case "$STUB_STACK" in
      deployed) echo HirestreamWarehouse ;;
      unknown) echo "An error occurred (ExpiredToken)" >&2; exit 254 ;;
      *) echo "An error occurred (ValidationError): Stack with id X does not exist" >&2
         exit 254 ;;
    esac ;;
  *"list-secrets"*)
    for want in --include-planned-deletion Key=owning-service,Values=redshift \\
      'Key=name,Values=redshift!hirestream'; do
      case " $* " in *" $want "*) ;; *) echo "listed without $want" >&2; exit 99 ;; esac
    done
    found=$(tr '\\n' '\\t' <"$STUB_SECRETS")
    echo "${found:-None}" ;;
  *"delete-secret"*)
    case "$*" in *"--force-delete-without-recovery"*) ;; *) exit 98 ;; esac
    want=--secret-id; name=$(arg "$@")
    if [ "$name" = "$STUB_STUCK" ]; then echo "An error occurred (AccessDenied)" >&2; exit 254; fi
    if [ "$name" = "$STUB_GONE" ]; then
      echo "An error occurred (ResourceNotFoundException)" >&2; exit 254
    fi
    grep -vx "$name" "$STUB_SECRETS" >"$STUB_SECRETS.next"; mv "$STUB_SECRETS.next" "$STUB_SECRETS"
    echo '{"ARN": "arn:aws:secretsmanager:us-east-1:000000000000:secret:x"}' ;;
  *) exit 99 ;;
esac
"""
ADMIN = "redshift!hirestream-hirestream_admin"


def sweep(
    tmp_path: Path, secrets: list[str], stack: str = "gone", stuck: str = "", gone: str = ""
) -> tuple[int, str, list[str], list[str]]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "aws").write_text(STUB)
    (bin_dir / "aws").chmod(0o755)
    (tmp_path / "secrets").write_text("".join(f"{s}\n" for s in secrets))
    log = tmp_path / "calls"
    log.touch()
    env = {
        **os.environ,
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "STUB_LOG": str(log),
        "STUB_STACK": stack,
        "STUB_STUCK": stuck,
        "STUB_GONE": gone,
        "STUB_SECRETS": str(tmp_path / "secrets"),
    }
    done = subprocess.run(
        ["bash", str(SCRIPT), "test-profile"], env=env, capture_output=True, text=True, check=False
    )
    left = (tmp_path / "secrets").read_text().splitlines()
    return done.returncode, done.stdout + done.stderr, left, log.read_text().splitlines()


def test_a_destroyed_warehouses_secret_is_deleted_without_recovery(tmp_path: Path) -> None:
    code, out, left, calls = sweep(tmp_path, [ADMIN])
    assert (code, out, left) == (0, f"deleted secret {ADMIN}\n", [])
    assert all(c.startswith("--profile test-profile --region us-east-1 ") for c in calls)
    assert "000000000000" not in out  # names only, never an ARN


def test_a_deployed_warehouse_keeps_its_secret(tmp_path: Path) -> None:
    code, out, left, calls = sweep(tmp_path, [ADMIN], stack="deployed")
    assert (code, out, left) == (0, "", [ADMIN])
    assert len(calls) == 1  # only the stack was looked up


def test_nothing_to_sweep(tmp_path: Path) -> None:
    code, out, left, _ = sweep(tmp_path, [])
    assert (code, out, left) == (0, "", [])


def test_a_stack_it_cannot_look_up_fails_the_sweep(tmp_path: Path) -> None:
    code, out, left, _ = sweep(tmp_path, [ADMIN], stack="unknown")
    assert code == 1
    assert "could not tell whether HirestreamWarehouse exists: An error occurred (Expired" in out
    assert left == [ADMIN]


def test_a_failed_delete_fails_the_sweep_after_the_rest(tmp_path: Path) -> None:
    other = "redshift!hirestream-old_admin"
    code, out, left, _ = sweep(tmp_path, [ADMIN, other], stuck=ADMIN)
    assert code == 1
    assert f"could not delete secret {ADMIN}: An error occurred (AccessDenied)" in out
    assert f"deleted secret {other}" in out
    assert left == [ADMIN]


def test_a_secret_gone_since_the_listing_is_no_failure(tmp_path: Path) -> None:
    code, out, _, _ = sweep(tmp_path, [ADMIN], gone=ADMIN)
    assert (code, out) == (0, "")
