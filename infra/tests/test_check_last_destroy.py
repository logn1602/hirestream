"""infra/check-last-destroy.sh, deploy.yml's first step: it warns, never fails, when the last
destroy.yml run before the deploy didn't succeed (ADR-0063). A stub `gh` serves canned API
answers through the real jq, as `gh api --jq` would."""

import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "check-last-destroy.sh"
STUB = """#!/usr/bin/env bash
endpoint=$2
shift 2
filter=.
while [ $# -gt 0 ]; do
  case "$1" in --jq) filter=$2 && shift 2 ;; *) shift ;; esac
done
case "$endpoint" in
  */actions/runs/*) file=$STUB_RUN ;;
  */workflows/destroy.yml/runs?per_page=20) file=$STUB_DESTROYS ;;
  *) echo "unexpected endpoint $endpoint" >&2 && exit 99 ;;
esac
[ -f "$file" ] || { echo "HTTP 403: Resource not accessible by integration" >&2 && exit 1; }
jq -r "$filter" "$file"
"""
NOW = "2026-12-21T15:00:00Z"


def _run(
    created_at: str, status: str = "completed", conclusion: str | None = "success", n: int = 1
) -> dict[str, Any]:
    return {
        "id": 900 + n,
        "status": status,
        "conclusion": conclusion,
        "created_at": created_at,
        "html_url": f"https://github.com/logn1602/hirestream/actions/runs/{900 + n}",
    }


def check(
    tmp_path: Path, destroys: list[dict[str, Any]] | None, *, run_readable: bool = True
) -> tuple[int, str, str]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "gh").write_text(STUB)
    (bin_dir / "gh").chmod(0o755)
    run, listing, summary = tmp_path / "run.json", tmp_path / "destroys.json", tmp_path / "sum.md"
    if run_readable:
        run.write_text(json.dumps({"id": 1000, "created_at": NOW}))
    if destroys is not None:
        # The API lists the newest first.
        newest_first = sorted(destroys, key=lambda r: r["created_at"], reverse=True)
        body = {"total_count": len(destroys), "workflow_runs": newest_first}
        listing.write_text(json.dumps(body))
    env = {
        **os.environ,
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "STUB_RUN": str(run),
        "STUB_DESTROYS": str(listing),
        "GITHUB_REPOSITORY": "logn1602/hirestream",
        "GITHUB_RUN_ID": "1000",
        "GITHUB_STEP_SUMMARY": str(summary),
        "GH_TOKEN": "test-token",
    }
    done = subprocess.run(
        ["bash", str(SCRIPT)], env=env, capture_output=True, text=True, check=False
    )
    written = summary.read_text() if summary.exists() else ""
    return done.returncode, done.stdout + done.stderr, written


def test_no_destroy_run_says_nothing(tmp_path: Path) -> None:
    assert check(tmp_path, []) == (0, "", "")


def test_a_last_destroy_that_succeeded_says_nothing(tmp_path: Path) -> None:
    older = [_run("2026-12-19T10:00:00Z", conclusion="cancelled", n=1)]
    assert check(tmp_path, [*older, _run("2026-12-20T10:00:00Z", n=2)]) == (0, "", "")


@pytest.mark.parametrize("conclusion", ["cancelled", "failure", "timed_out"])
def test_a_last_destroy_that_did_not_succeed_warns(tmp_path: Path, conclusion: str) -> None:
    code, out, summary = check(tmp_path, [_run("2026-12-21T14:50:00Z", conclusion=conclusion)])
    assert code == 0
    warning = f"::warning title=destroy.yml::the last destroy.yml run, 901, ended {conclusion}"
    assert out.startswith(warning)
    assert "check make aws-status" in out
    assert summary.startswith("> [!WARNING]\n> the last destroy.yml run, 901, ended")
    assert "actions/runs/901" in summary


@pytest.mark.parametrize("status", ["waiting", "pending", "queued", "in_progress"])
def test_a_destroy_still_to_run_warns(tmp_path: Path, status: str) -> None:
    code, out, _ = check(tmp_path, [_run("2026-12-21T14:59:00Z", status=status, conclusion=None)])
    assert code == 0
    assert f"destroy.yml run 901 is {status}" in out
    assert "may run after this deploy and destroy what it deploys" in out


def test_destroy_runs_after_this_one_are_not_its_business(tmp_path: Path) -> None:
    runs = [_run("2026-12-20T10:00:00Z", n=1), _run("2026-12-21T15:00:05Z", "queued", None, 2)]
    assert check(tmp_path, runs) == (0, "", "")


def test_an_unreadable_listing_warns_and_never_fails(tmp_path: Path) -> None:
    code, out, _ = check(tmp_path, None)
    assert code == 0
    assert "could not list destroy.yml's runs (HTTP 403" in out


def test_an_unreadable_run_warns_and_never_fails(tmp_path: Path) -> None:
    code, out, _ = check(tmp_path, [], run_readable=False)
    assert code == 0
    assert "could not read when this run was created (HTTP 403" in out
