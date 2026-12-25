"""The daily chain's steps on AWS (ADR-0064): the local chain's, each with its cloud command."""

from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from hirestream import pipeline
from hirestream.cloud import chain
from hirestream.pipeline import PipelineError, Step

DAY = date(2025, 12, 31)
LAKE = Path("/lakes/cloud-dev")
RUN = ("--as-of", "2026-01-01T00:00:00Z", "--run-id", "r1")


def test_a_bulk_runs_commands() -> None:
    found = chain.steps(DAY, "bulk", "r1", LAKE)
    assert {s.name: s.args for s in found} == {
        "ingest-ats": ("ingest", "ats", "--full", "--run-id", "r1"),
        "ingest-hris": ("ingest", "hris", "--date", "2025-12-31"),
        "upload": ("cloud", "upload", "--lake", "/lakes/cloud-dev"),
        **{
            f"silver-{s}": ("cloud", "submit", "silver", "--source", s, "--mode", "bulk", *RUN)
            for s in pipeline.SILVER_SOURCES
        },
        "dq-silver": ("cloud", "submit", "dq", "--layer", "silver", *RUN),
        "gold": ("cloud", "submit", "gold", "--mode", "full", *RUN),
        "dq-gold": ("cloud", "submit", "dq", "--layer", "gold", *RUN),
        "load": ("cloud", "load", "--full", "--run-id", "r1"),
        "dq-warehouse": ("cloud", "submit", "dq", "--layer", "warehouse", *RUN),
        "metrics": ("cloud", "metrics", "refresh"),
    }


@pytest.mark.parametrize("mode", pipeline.MODES)
def test_the_cloud_chain_is_the_local_one_with_an_upload(mode: pipeline.Mode) -> None:
    local = [s.name for s in pipeline.steps(DAY, mode, "r1")]
    names = [s.name for s in chain.steps(DAY, mode, "r1", LAKE)]
    assert names[2] == "upload"  # once both landings are done, before the first job reads
    assert [n for n in names if n != "upload"] == local


def test_flex_goes_to_every_emr_job_and_nothing_else() -> None:
    for step in chain.steps(DAY, "incremental", "r1", LAKE, flex=True):
        assert ("--flex" in step.args) == (step.args[:2] == ("cloud", "submit")), step.shown()


def test_only_an_incremental_stream_silver_lists_by_arrival() -> None:
    arrived = datetime(2026, 12, 27, 15, 42, 10, tzinfo=UTC)
    found = chain.steps(DAY, "incremental", "r1", LAKE, arrived_by=arrived)
    plain = chain.steps(DAY, "incremental", "r1", LAKE)
    extra = {
        new.name: new.args[len(old.args) :]
        for new, old in zip(found, plain, strict=True)
        if new != old
    }
    listing = ("--arrived-by", "2026-12-27T15:42:10Z")
    assert extra == {"silver-scheduling": listing, "silver-jobboard": listing}
    assert chain.steps(DAY, "bulk", "r1", LAKE, arrived_by=arrived) == chain.steps(
        DAY, "bulk", "r1", LAKE
    )


def test_only_the_extract_starts_spark_here() -> None:
    assert [s.name for s in chain.steps(DAY, "bulk", "r1", LAKE) if s.spark] == ["ingest-ats"]


def test_the_rest_of_a_run_starts_at_the_step_named() -> None:
    steps = chain.steps(DAY, "bulk", "r1", LAKE)
    assert [s.name for s in chain.resume(steps, "load")] == ["load", "dq-warehouse", "metrics"]
    with pytest.raises(PipelineError, match="no step 'summary': choose from"):
        chain.resume(steps, "summary")


def test_the_summary_is_the_local_ones_as_a_cloud_command() -> None:
    started = datetime(2026, 12, 27, 15, 0, tzinfo=UTC)
    states = {"gold": "failed"}
    found = chain.summary(DAY, "bulk", "r1", states, started)
    local = pipeline.summary(DAY, "bulk", "r1", states, started)
    assert found.args == ("cloud", "summary", *local.args[2:]) and found.name == "summary"
    assert """--states '{"gold":"failed"}' --started-at 2026-12-27T15:00:00Z""" in found.shown()


def test_a_step_without_a_cloud_command_is_an_error() -> None:
    with pytest.raises(PipelineError, match="step report has no cloud command: hirestream report"):
        chain._on_aws(Step("report", ("report",)), flex=False)
