from pathlib import Path

import pytest

from hirestream.config import (
    PipelineConfigError,
    load_dq_checks,
    load_pii_key,
    load_pipeline_config,
)
from hirestream.generator.config import load_config

REPO_CONFIG = Path(__file__).parents[2] / "config" / "pipeline"


def write(directory: Path, env: str, text: str) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{env}.yaml").write_text(text)
    return directory


def test_local_config_runs_spark_locally_on_the_local_lake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    config = load_pipeline_config(config_dir=REPO_CONFIG, environ={})
    assert config.env == "local"
    assert (config.reprocess_days, config.listing_window_hours) == (7, 48)
    assert config.lake_paths().root == f"file:{tmp_path}/data/lake"
    settings = config.spark_settings(app_name="silver-scheduling")
    assert (settings.mode, settings.master, settings.app_name) == (
        "local",
        "local[*]",
        "silver-scheduling",
    )


def test_cloud_config_needs_its_lake_root_from_the_environment() -> None:
    with pytest.raises(PipelineConfigError, match="set HIRESTREAM_LAKE_ROOT"):
        load_pipeline_config("cloud", config_dir=REPO_CONFIG, environ={})
    environ = {"HIRESTREAM_ENV": "cloud", "HIRESTREAM_LAKE_ROOT": "s3a://lake-bucket"}
    config = load_pipeline_config(config_dir=REPO_CONFIG, environ=environ)
    assert config.env == "cloud"
    assert config.spark_settings().mode == "emr"
    assert config.lake_paths().root == "s3a://lake-bucket"


def test_lake_root_override_applies_locally_too(tmp_path: Path) -> None:
    environ = {"HIRESTREAM_LAKE_ROOT": str(tmp_path / "elsewhere")}
    config = load_pipeline_config(config_dir=REPO_CONFIG, environ=environ)
    assert config.lake_paths().root == f"file:{tmp_path}/elsewhere"


def test_unknown_environment_is_rejected() -> None:
    with pytest.raises(PipelineConfigError, match="HIRESTREAM_ENV must be one of"):
        load_pipeline_config(config_dir=REPO_CONFIG, environ={"HIRESTREAM_ENV": "staging"})


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("lake_root: /lake\ndq_checks: x.yaml\nspark:\n  shufle_partitions: 4\n", "shufle"),
        (
            "lake_root: /lake\ndq_checks: x.yaml\nspark:\n  conf:\n"
            "    spark.sql.ansi.enabled: 'false'\n",
            "may not override",
        ),
        ("lake_root: /lake\ndq_checks: x.yaml\nenv: cloud\n", "must not set env"),
        ("lake_root: s3a://\ndq_checks: x.yaml\n", "names no bucket"),
        ("- a list\n", "must be a mapping"),
    ],
)
def test_bad_files_are_rejected(tmp_path: Path, text: str, message: str) -> None:
    config_dir = write(tmp_path, "local", text)
    with pytest.raises(PipelineConfigError, match=message):
        load_pipeline_config("local", config_dir=config_dir, environ={})


def test_missing_file_is_a_config_error(tmp_path: Path) -> None:
    with pytest.raises(PipelineConfigError, match="cannot read"):
        load_pipeline_config("local", config_dir=tmp_path, environ={})


SALT = "a-salt-that-is-long-enough-0123456789"


def test_the_pii_key_comes_from_the_environment() -> None:
    assert load_pii_key({"HIRESTREAM_PII_SALT": SALT}).salt == SALT


@pytest.mark.parametrize(
    ("environ", "message"),
    [
        ({}, "HIRESTREAM_PII_SALT is not set: generate one with"),
        ({"HIRESTREAM_PII_SALT": ""}, "is not set"),
        ({"HIRESTREAM_PII_SALT": "change-me"}, "placeholder 'change-me', which is public"),
        ({"HIRESTREAM_PII_SALT": "short-salt"}, "10 characters; use at least 32"),
    ],
)
def test_unusable_salts_stop_the_run(environ: dict[str, str], message: str) -> None:
    with pytest.raises(PipelineConfigError, match=message) as caught:
        load_pii_key(environ)
    assert "secrets.token_hex(32)" in str(caught.value)
    assert "short-salt" not in str(caught.value)  # a message never repeats the salt


@pytest.mark.parametrize("env", ["local", "cloud"])
def test_the_interviewer_soft_cap_is_the_schedulers(env: str) -> None:
    """fct_interview's `is_overloaded` and the generator's HT1 labels must use one cap."""
    environ = {"HIRESTREAM_LAKE_ROOT": "s3a://bucket"} if env == "cloud" else {}
    config = load_pipeline_config(env, config_dir=REPO_CONFIG, environ=environ)
    base = Path(__file__).parents[2] / "config" / "generator" / "base.yaml"
    generator = load_config(base, "dev")
    assert (
        config.interviewer_weekly_soft_cap
        == generator.scheduling.interviewer_selection.weekly_soft_cap
    )


def test_the_dq_checks_load() -> None:
    config = load_pipeline_config("local", config_dir=REPO_CONFIG, environ={})
    specs = load_dq_checks(Path(__file__).parents[2] / config.dq_checks)
    assert {s.layer for s in specs} == {"silver", "gold", "warehouse"}
    assert len({s.id for s in specs}) == 35  # all of SPEC §12.2


GOOD_CHECK = """
- id: S-JB-01
  layer: silver
  table: silver.jobboard_events
  type: unique
  params: { columns: [event_id] }
  severity: error
  blocking: true
  description: event_id is unique
"""


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("{id: S-JB-01}", "must be a list of checks"),
        (GOOD_CHECK.replace("  blocking: true\n", ""), "(?s)S-JB-01: .*blocking"),
        (GOOD_CHECK.replace("blocking: true", "blocking: 'yes'"), "(?s)S-JB-01: .*blocking"),
        (GOOD_CHECK + "  owner: me\n", "(?s)S-JB-01: .*owner"),
        (GOOD_CHECK.replace("type: unique", "type: unique_ish"), "S-JB-01: unknown check type"),
        (GOOD_CHECK.replace("columns: [event_id]", "column: event_id"), "unique needs columns"),
        (GOOD_CHECK + GOOD_CHECK, "S-JB-01 is declared twice for silver.jobboard_events"),
        ("- just a string", "entry 1: "),
    ],
)
def test_bad_dq_checks_are_rejected(tmp_path: Path, text: str, message: str) -> None:
    path = tmp_path / "checks.yaml"
    path.write_text(text)
    with pytest.raises(PipelineConfigError, match=message):
        load_dq_checks(path)
    with pytest.raises(PipelineConfigError, match="cannot read"):
        load_dq_checks(tmp_path / "missing.yaml")
