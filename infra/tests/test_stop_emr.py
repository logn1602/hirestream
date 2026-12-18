"""infra/stop-emr.sh, which `make cloud-destroy` runs first: CloudFormation can't delete a started
EMR Serverless application (T4.3b). A stub `aws` on PATH plays the application's states."""

import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "stop-emr.sh"
STUB = """#!/usr/bin/env bash
echo "$*" >>"$STUB_LOG"
case "$*" in
  *"cloudformation describe-stacks"*) [ -n "$STUB_APP" ] || exit 254; echo "$STUB_APP" ;;
  *"get-application"*)
    head -1 "$STUB_STATES"
    if [ "$(wc -l <"$STUB_STATES")" -gt 1 ]; then tail -n +2 "$STUB_STATES" >"$STUB_STATES.next"
      mv "$STUB_STATES.next" "$STUB_STATES"; fi ;;
  *"stop-application"*) exit "${STUB_STOP_EXIT:-0}" ;;
  *) exit 99 ;;
esac
"""


def run(tmp_path: Path, app: str, states: list[str], stop_exit: int = 0) -> tuple[int, str, str]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "aws").write_text(STUB)
    (bin_dir / "aws").chmod(0o755)
    (tmp_path / "states").write_text("".join(f"{s}\n" for s in states))
    log = tmp_path / "calls"
    log.touch()
    env = {
        **os.environ,
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "STUB_LOG": str(log),
        "STUB_APP": app,
        "STUB_STATES": str(tmp_path / "states"),
        "STUB_STOP_EXIT": str(stop_exit),
        "STOP_EMR_POLL_SECONDS": "0",
        "STOP_EMR_POLLS": "5",
    }
    done = subprocess.run(
        ["bash", str(SCRIPT), "test-profile"], env=env, capture_output=True, text=True, check=False
    )
    return done.returncode, done.stdout + done.stderr, log.read_text()


def test_nothing_to_stop_without_the_stack(tmp_path: Path) -> None:
    code, out, calls = run(tmp_path, app="", states=["STARTED"])
    assert (code, out) == (0, "")
    assert "stop-application" not in calls


@pytest.mark.parametrize("state", ["CREATED", "STOPPED", "TERMINATED"])
def test_a_stopped_application_is_left_alone(tmp_path: Path, state: str) -> None:
    code, out, calls = run(tmp_path, app="00app", states=[state])
    assert (code, out) == (0, "")
    assert "stop-application" not in calls


def test_a_started_application_is_stopped_and_waited_for(tmp_path: Path) -> None:
    code, out, calls = run(tmp_path, "00app", ["STARTING", "STARTED", "STOPPING", "STOPPED"])
    assert code == 0
    assert out == "stopping EMR application 00app\nEMR application 00app is STOPPED\n"
    stops = [c for c in calls.splitlines() if "stop-application" in c]
    assert stops == [
        "--profile test-profile --region us-east-1 emr-serverless stop-application "
        "--application-id 00app"
    ]


def test_a_running_job_stops_the_destroy(tmp_path: Path) -> None:
    code, out, _ = run(tmp_path, "00app", ["STARTED"], stop_exit=254)
    assert code == 1
    assert "could not stop EMR application 00app: is a job still running?" in out


def test_an_application_that_never_stops_stops_the_destroy(tmp_path: Path) -> None:
    code, out, calls = run(tmp_path, "00app", ["STARTED", "STOPPING"])
    assert code == 1
    assert "EMR application 00app is still STOPPING; cdk destroy would fail on it" in out
    assert calls.count("stop-application") == 1
