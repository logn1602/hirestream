import itertools
import re
import tempfile
from collections.abc import Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml
from pyspark.sql import SparkSession

from hirestream import airflow_api, cli
from hirestream.cli import app
from hirestream.config import PipelineConfig, SparkConfig
from hirestream.generator.calibration import Check
from hirestream.generator.manifest import read_manifest
from hirestream.generator.run import SeedChecks, make_run_id
from hirestream.transforms.common.lake import Lake, LakePaths
from tests.cli import cli_runner, plain
from tests.pii import TEST_SALT
from tests.unit.transforms.ats_bronze import candidate, land, requisition
from tests.unit.transforms.bronze import event_at, put_object, view_at
from tests.unit.transforms.hris_bronze import employee, put_snapshot

REPO = Path(__file__).parents[2]
CONFIG = REPO / "config" / "generator" / "base.yaml"


@pytest.fixture(scope="module")
def quiet_config(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """base.yaml with almost no job-board traffic, for runs that only check CLI behaviour."""
    raw = yaml.safe_load(CONFIG.read_text())
    raw["jobboard"]["external"]["base_daily_views_per_open_req"] = 0.001
    raw["jobboard"]["internal"]["p_employee_browses_per_day"] = 0.0
    path = tmp_path_factory.mktemp("cfg") / "config" / "generator" / "base.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(yaml.safe_dump(raw))
    return path


runner = cli_runner()


def _backfill(
    lake: Path, *args: str, config: Path = CONFIG, ats_db: bool = False
) -> tuple[int, str]:
    """Run backfill; the ATS Postgres load is skipped unless a test asks for it."""
    flags = [] if ats_db else ["--skip-ats-db"]
    result = runner.invoke(
        app,
        ["generate", "backfill", "--config", str(config), "--lake-root", str(lake), *flags, *args],
    )
    return result.exit_code, result.output


def test_backfill_tiny_writes_a_manifest(tmp_path: Path) -> None:
    code, out = _backfill(tmp_path, "--preset", "tiny", "--run-id", "t1")
    assert code == 0, out
    assert "run_id=t1 preset=tiny seed=1602" in out
    assert "world: 3 orgs, 7 teams, 300 employees (41 managers, 2 on leave)" in out
    assert "workforce: 12 terminations, 2 leave starts, 7 promotions" in out
    assert ", 6 hires, 2 transfers" in out  # the ATS's hires join the workforce (and shift draws)
    assert "requisitions: 7 open at go-live, 13 opened (10 backfill, 3 growth), 6 filled" in out
    assert "jobboard: 175,375 events (13.2% bots) in 21,166 sessions; 3,064 applications" in out
    assert "ats: 4,151 applications (2,990 career site, 74 internal, 1,087 referral" in out
    assert "; 55 offers; 8 hires (2 internal); 1 no-starts" in out
    assert "scheduling: 1,545 interviews (176 panels), 1,211 completed, 194 cancelled" in out
    assert "timezone bug: 266 naive starts, 4 without a timezone" in out
    assert "bronze: 3,586 stream files, 182,615 lines from 179,894 events (2,721 duplicates" in out
    assert "hris: 89 files, 26,768 rows" in out
    assert "calibration: 12/18 within target; warn: req_fill_rate, offer_acceptance_rate" in out
    run_dir = tmp_path / "_runs" / "t1"
    for name in ("manifest", "ground_truth"):
        assert f"{name}={run_dir / name}.json" in out
    assert f"report={run_dir / 'generation_report.md'}" in out
    manifest = read_manifest(run_dir / "manifest.json")
    assert manifest.preset == "tiny"
    assert manifest.window.n_days == 90
    hris = [f for f in manifest.files if f.path.startswith("bronze/hris/")]
    assert len(hris) == 89  # 90 days minus the missing snapshot
    assert len(manifest.files) == 89 + 3_586  # plus the stream parts
    assert all((tmp_path / f.path).exists() for f in manifest.files)
    assert "chaos.scheduling_tz_bug" in manifest.calendar


def test_seed_and_incidents_are_recorded(tmp_path: Path, quiet_config: Path) -> None:
    code, out = _backfill(
        tmp_path,
        "--preset", "tiny", "--seed", "42", "--run-id", "t2",
        "--incident", "late_burst", "--incident", "duplicate_storm", "--incident", "late_burst",
        config=quiet_config,
    )  # fmt: skip
    assert code == 0, out
    manifest = read_manifest(tmp_path / "_runs" / "t2" / "manifest.json")
    assert manifest.seed == 42
    assert manifest.incidents == ["duplicate_storm", "late_burst"]
    assert "incidents.late_burst" in manifest.calendar


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--preset", "huge"], "choose from ['dev', 'full', 'tiny']"),
        (["--preset", "tiny", "--incident", "meteor"], "unknown ['meteor']"),
        (["--preset", "tiny", "--seed", "-1"], "--seed"),
    ],
)
def test_bad_arguments_exit_2(tmp_path: Path, args: list[str], message: str) -> None:
    code, out = _backfill(tmp_path, *args)
    assert code == 2
    assert message in plain(out)
    assert not (tmp_path / "_runs").exists()


def test_unbuildable_world_exits_2_and_touches_nothing(tmp_path: Path) -> None:
    stale = _stale_file(tmp_path)
    raw = yaml.safe_load(CONFIG.read_text())
    raw["presets"]["tiny"]["scale"]["initial_headcount"] = 20  # teams too small for a manager
    config = tmp_path / "small.yaml"
    config.write_text(yaml.safe_dump(raw))
    result = runner.invoke(
        app,
        ["generate", "backfill", "--config", str(config), "--lake-root", str(tmp_path),
         "--preset", "tiny", "--overwrite", "--skip-ats-db"],
    )  # fmt: skip
    assert result.exit_code == 2
    assert "can't have a manager" in plain(result.output)
    assert not (tmp_path / "_runs").exists()
    assert stale.exists()  # the config is checked before --overwrite deletes anything


def test_same_seed_runs_write_identical_files(tmp_path: Path, quiet_config: Path) -> None:
    """SPEC §6.11: two tiny runs with the same seed produce identical file hashes."""
    for run_id in ("a", "b"):
        code, _ = _backfill(
            tmp_path / run_id, "--preset", "tiny", "--run-id", run_id, config=quiet_config
        )
        assert code == 0
    a = read_manifest(tmp_path / "a" / "_runs" / "a" / "manifest.json")
    b = read_manifest(tmp_path / "b" / "_runs" / "b" / "manifest.json")
    assert a.run_id != b.run_id
    assert a.files and a.deterministic_view() == b.deterministic_view()  # ground truth included
    reports = [
        (tmp_path / r / "_runs" / r / "generation_report.md").read_text().splitlines()
        for r in ("a", "b")
    ]
    varying = ("# Generation report:", "| Created |", "| Runtime |", "| Peak RSS |")
    assert [line for line in reports[0] if not line.startswith(varying)] == [
        line for line in reports[1] if not line.startswith(varying)
    ]  # the report is unhashed only because of its run identity, runtime and memory


def _stale_file(lake: Path, prefix: str = "hris/snapshot_date=1999-01-01") -> Path:
    stale = lake / "bronze" / prefix / "old.gz"
    stale.parent.mkdir(parents=True)
    stale.write_bytes(b"old")
    return stale


@pytest.mark.parametrize("prefix", ["scheduling/yyyy=1999", "jobboard/yyyy=1999"])
def test_stream_folders_are_generated_data_too(tmp_path: Path, prefix: str) -> None:
    stale = _stale_file(tmp_path, prefix)
    code, out = _backfill(tmp_path, "--preset", "tiny")
    assert code == 2 and "pass --overwrite" in plain(out) and stale.exists()


def test_refuses_to_mix_runs_without_overwrite(tmp_path: Path) -> None:
    stale = _stale_file(tmp_path)
    code, out = _backfill(tmp_path, "--preset", "tiny")
    assert code == 2
    assert "already holds generated data; pass --overwrite" in plain(out)
    assert stale.exists() and not (tmp_path / "_runs").exists()


def test_overwrite_replaces_generated_data(tmp_path: Path, quiet_config: Path) -> None:
    stale = _stale_file(tmp_path)
    stream_stale = _stale_file(tmp_path, "jobboard/yyyy=1999")
    code, out = _backfill(
        tmp_path, "--preset", "tiny", "--overwrite", "--run-id", "o", config=quiet_config
    )
    assert code == 0, out
    assert not stale.exists() and not stream_stale.exists()
    files = read_manifest(tmp_path / "_runs" / "o" / "manifest.json").files
    assert len([f for f in files if f.path.startswith("bronze/hris/")]) == 89


def test_overwrite_replaces_earlier_runs_too(tmp_path: Path, quiet_config: Path) -> None:
    """A run folder describes the data it came with, and gold reads the window from the lake's
    one run (ADR-0025), so replacing the data replaces the run before it (ADR-0037)."""
    old = tmp_path / "_runs" / "old" / "manifest.json"
    old.parent.mkdir(parents=True)
    old.write_text("{}")
    refused, out = _backfill(tmp_path, "--preset", "tiny", "--run-id", "new", config=quiet_config)
    assert refused == 2 and "_runs already holds generated data" in plain(out) and old.exists()
    code, out = _backfill(
        tmp_path, "--preset", "tiny", "--overwrite", "--run-id", "new", config=quiet_config
    )
    assert code == 0, out
    assert sorted(p.name for p in (tmp_path / "_runs").iterdir()) == ["new"]


def test_lake_root_defaults_to_env_var(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, quiet_config: Path
) -> None:
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.chdir(quiet_config.parents[2])  # default --config is config/generator/base.yaml
    result = runner.invoke(
        app, ["generate", "backfill", "--preset", "tiny", "--run-id", "e", "--skip-ats-db"]
    )
    assert result.exit_code == 0, result.output
    assert (tmp_path / "lake" / "_runs" / "e" / "manifest.json").exists()


def test_hold_back_then_live_tail_to_the_end(tmp_path: Path, quiet_config: Path) -> None:
    """ADR-0052: the backfill stops early, and the live tail lands the rest, then the truth."""
    code, out = _backfill(
        tmp_path, "--preset", "tiny", "--run-id", "h", "--hold-back-days", "3", config=quiet_config
    )
    assert code == 0, out
    assert "held back: landed through 2025-03-28" in plain(out)
    assert "ground_truth=" not in out
    tail = ["generate", "live-tail", "--config", str(quiet_config), "--lake-root", str(tmp_path)]
    tail += ["--seconds-per-day", "0"]
    refused = runner.invoke(app, [*tail, "--days", "4"])
    assert refused.exit_code == 1
    assert "1 to 3 days are left to land, not 4" in plain(refused.output)
    result = runner.invoke(app, [*tail, "--days", "3"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert re.search(r"landed 2025-03-29: [\d,]+ stream lines in [\d,]+ files, hris", out)
    assert "landed 2025-03-31" in out and "no hris file" in out  # the window's end: lag tail
    assert "landed 3 days through 2025-03-31" in out and "complete: ground_truth=" in out
    again = runner.invoke(app, [*tail, "--days", "1"])
    assert again.exit_code == 1 and "has landed its whole window" in plain(again.output)


class FakeAirflow:
    """Airflow's API server as the live tail's client sees it (ADR-0053)."""

    def __init__(self, paused: bool = False) -> None:
        self.paused = paused
        self.triggered: list[dict[str, Any]] = []

    def __call__(
        self, method: str, url: str, body: Any, headers: Mapping[str, str]
    ) -> tuple[int, Any]:
        if url.endswith("/auth/token"):
            return 201, {"access_token": "t"}
        if method == "GET" and url.endswith("/api/v2/dags/hirestream_daily"):
            return 200, {"dag_id": "hirestream_daily", "is_paused": self.paused}
        if method == "POST" and url.endswith("/dagRuns"):
            self.triggered.append(body)
            return 200, {"dag_run_id": body["dag_run_id"]}
        return 404, {"detail": "not found"}


@pytest.fixture
def fake_airflow(monkeypatch: pytest.MonkeyPatch) -> FakeAirflow:
    fake = FakeAirflow()
    real = airflow_api.Airflow
    monkeypatch.setattr(airflow_api, "Airflow", lambda settings: real(settings, fake))
    monkeypatch.setenv("AIRFLOW_ADMIN_PASSWORD", "secret")
    return fake


def test_the_tail_through_a_day_triggers_a_run_for_each_day_it_lands(
    tmp_path: Path, fake_airflow: FakeAirflow
) -> None:
    """ADR-0053: a run of the DAG for each landed day, and after the window's last day one for
    each later day its late lines arrive on (the job board's traffic, so not the quiet config);
    landing through the same day again lands nothing."""
    code, out = _backfill(tmp_path, "--preset", "tiny", "--run-id", "h", "--hold-back-days", "2")
    assert code == 0, out
    tail = ["generate", "live-tail", "--config", str(CONFIG), "--lake-root", str(tmp_path)]
    tail += ["--seconds-per-day", "0", "--through", "2025-03-31"]
    tail += ["--trigger-dag", "hirestream_daily"]
    result = runner.invoke(app, tail)
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    days = [date.fromisoformat(b["logical_date"][:10]) for b in fake_airflow.triggered]
    assert days[:2] == [date(2025, 3, 30), date(2025, 3, 31)] and len(days) > 2
    assert all((b - a).days == 1 for a, b in itertools.pairwise(days))
    first = fake_airflow.triggered[0]
    assert first["dag_run_id"] == "live_tail__2025-03-30__h"
    assert first["note"] == "Triggered by the live tail of generator run h, landing 2025-03-30"
    assert "triggered hirestream_daily for 2025-03-30: live_tail__2025-03-30__h" in out
    assert f"triggered hirestream_daily for {days[-1]}: live_tail__{days[-1]}__h" in out
    assert "complete: ground_truth=" in out

    again = runner.invoke(app, tail)
    assert again.exit_code == 0, again.output
    assert "landed through 2025-03-31 already, so nothing to land" in plain(again.output)
    assert len(fake_airflow.triggered) == len(days)


def test_the_tail_wont_trigger_a_paused_dag_or_take_two_targets(
    tmp_path: Path, quiet_config: Path, fake_airflow: FakeAirflow
) -> None:
    code, out = _backfill(
        tmp_path, "--preset", "tiny", "--run-id", "h", "--hold-back-days", "2", config=quiet_config
    )
    assert code == 0, out
    tail = ["generate", "live-tail", "--config", str(quiet_config), "--lake-root", str(tmp_path)]
    fake_airflow.paused = True
    paused = runner.invoke(app, [*tail, "--days", "1", "--trigger-dag", "hirestream_daily"])
    assert paused.exit_code == 1 and "hirestream_daily is paused" in plain(paused.output)
    assert read_manifest(tmp_path / "_runs" / "h" / "manifest.json").landed_through == date(
        2025, 3, 29
    )  # refused before anything landed
    both = runner.invoke(app, [*tail, "--days", "1", "--through", "2025-03-30"])
    assert both.exit_code == 2 and "give --days or --through" in plain(both.output)
    neither = runner.invoke(app, tail)
    assert neither.exit_code == 2 and "give --days or --through" in plain(neither.output)
    bad = runner.invoke(app, [*tail, "--through", "31/03/2025"])
    assert bad.exit_code == 2 and "not a YYYY-MM-DD date" in plain(bad.output)


def test_a_hold_back_leaves_a_day_on_each_side(tmp_path: Path, quiet_config: Path) -> None:
    code, out = _backfill(
        tmp_path, "--preset", "tiny", "--hold-back-days", "90", config=quiet_config
    )
    assert code == 2 and "hold back 1 to 89 days of the 90-day window" in plain(out)
    assert not (tmp_path / "_runs").exists()  # refused before anything was written


def test_make_run_id() -> None:
    now = datetime(2026, 9, 24, 1, 2, 3, tzinfo=UTC)
    assert make_run_id("dev", 1602, now) == "20260924T010203Z-dev-s1602"


def _no_ats_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("HIRESTREAM_ATS_DSN", "ATS_DB_NAME", "ATS_DB_USER", "ATS_DB_PASSWORD"):
        monkeypatch.delenv(key, raising=False)


def test_backfill_needs_an_ats_db_or_skip(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _no_ats_env(monkeypatch)
    code, out = _backfill(tmp_path, "--preset", "tiny", ats_db=True)
    assert code == 2
    assert "no ats-db configured" in plain(out) and not (tmp_path / "_runs").exists()


def test_unreachable_ats_db_fails_before_simulating(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _no_ats_env(monkeypatch)
    monkeypatch.setenv(
        "HIRESTREAM_ATS_DSN", "host=127.0.0.1 port=1 dbname=ats user=x password=hunter2"
    )
    code, out = _backfill(tmp_path, "--preset", "tiny", ats_db=True)
    assert code == 2
    text = plain(out)
    assert "cannot reach the ats-db at 127.0.0.1:1/ats" in text
    assert "hunter2" not in text  # never print credentials
    assert not (tmp_path / "_runs").exists() and not (tmp_path / "bronze").exists()


def test_calibrate_runs_each_seed_in_a_throwaway_lake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, quiet_config: Path
) -> None:
    scratch = tmp_path / "tmp"
    scratch.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(scratch))
    monkeypatch.chdir(tmp_path)
    args = ["--preset", "tiny", "--seed", "3", "--seed", "4", "--seed", "3"]
    result = runner.invoke(app, ["generate", "calibrate", "--config", str(quiet_config), *args])
    assert result.exit_code == 0, result.output
    seeds = [line.split(":")[0] for line in result.output.splitlines() if line.startswith("seed ")]
    assert seeds == ["seed 3", "seed 4"]  # in order, each once
    assert "## Calibration sweep: tiny, 2 seeds" in result.output
    assert "| Metric | Target | s3 | s4 | Min | Max | Result |" in result.output
    assert not any(scratch.iterdir())  # every throwaway lake is gone
    assert not (tmp_path / "data").exists()  # and data/lake was never touched


def test_calibrate_defaults_to_five_seeds_from_meta_seed(monkeypatch: pytest.MonkeyPatch) -> None:
    ran: list[int] = []

    def fake(config: object, seeds: list[int], **_: object) -> list[SeedChecks]:
        ran.extend(seeds)
        return [SeedChecks(s, [Check("req_fill_rate", 0.85, 0.8, 0.92)], 1.0) for s in seeds]

    monkeypatch.setattr(cli, "run_calibration", fake)
    result = runner.invoke(
        app, ["generate", "calibrate", "--config", str(CONFIG), "--preset", "dev"]
    )
    assert result.exit_code == 0, result.output
    assert ran == [1602, 1603, 1604, 1605, 1606]
    assert "1 of 1 within target on every seed." in result.output


def test_calibrate_rejects_an_unknown_preset() -> None:
    result = runner.invoke(app, ["generate", "calibrate", "--config", str(CONFIG), "--preset", "x"])
    assert result.exit_code == 2
    assert "choose from ['dev', 'full', 'tiny']" in plain(result.output)


@pytest.fixture
def silver_lake(spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Lake:
    """A lake with one scheduling and one job board object, and a pipeline config that points at
    it and sizes Spark like the shared test session, which the command joins instead of starting
    its own."""
    config = PipelineConfig(
        env="local",
        lake_root=str(tmp_path),
        dq_checks=Path("config/dq/checks.yaml"),
        spark=SparkConfig(master="local[2]", shuffle_partitions=2),
    )
    monkeypatch.setattr("hirestream.config.load_pipeline_config", lambda: config)
    lake = Lake(spark, LakePaths.from_root(tmp_path))
    hour = datetime(2025, 3, 1, 10, tzinfo=UTC)
    put_object(lake, hour, [event_at(hour), '{"broken'])
    put_object(lake, hour, [view_at(hour), view_at(hour), view_at(hour)], source="jobboard")
    return lake


SILVER = ["run", "silver", "--source", "scheduling", "--as-of", "2025-03-02T00:00:00Z"]


def test_run_silver_builds_scheduling_and_skips_a_finished_run(silver_lake: Lake) -> None:
    result = runner.invoke(app, [*SILVER, "--mode", "bulk", "--run-id", "cli-1"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert "run_id=cli-1 source=scheduling mode=bulk as_of=2025-03-02T00:00:00Z" in out
    assert "lines: 2 · written: 1 · duplicates: 0 · quarantined: 1 (MALFORMED_JSON 1)" in out
    assert "touched: 1 event_date partition (2025-03-01 .. 2025-03-01)" in out
    assert re.search(r"dedup: \d+ partitions for 0\.0 MiB of bronze", out)
    assert "version: cli-1 (published)" in out  # a bulk run publishes its own version
    again = plain(runner.invoke(app, [*SILVER, "--mode", "bulk", "--run-id", "cli-1"]).output)
    assert "(already finished: nothing to do)" in again and "dedup:" not in again
    assert silver_lake.exists("state/touched_partitions/cli-1/scheduling.json")


def test_run_silver_names_its_own_runs(silver_lake: Lake) -> None:
    result = runner.invoke(app, [*SILVER, "--mode", "incremental"])
    assert result.exit_code == 0, result.output
    run_id = plain(result.output).split()[0].removeprefix("run_id=")
    assert re.fullmatch(r"[0-9]{8}T[0-9]{6}Z-silver-scheduling-[0-9a-f]{4}", run_id)
    assert "objects: 1 · lines: 2 · written: 1" in plain(result.output)  # inside the 48 h


def test_run_silver_builds_the_job_board(silver_lake: Lake) -> None:
    args = ["run", "silver", "--source", "jobboard", "--as-of", "2025-03-02T00:00:00Z"]
    result = runner.invoke(app, [*args, "--mode", "bulk", "--run-id", "cli-2"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert "run_id=cli-2 source=jobboard mode=bulk as_of=2025-03-02T00:00:00Z" in out
    assert "lines: 3 · written: 3 · duplicates: 0 · quarantined: 0" in out
    assert "version: cli-2 (published)" in out
    assert silver_lake.exists("silver/jobboard_events/_v_cli-2")
    assert silver_lake.exists("state/touched_partitions/cli-2/jobboard.json")


ATS = ["run", "silver", "--source", "ats", "--as-of", "2025-03-03T00:00:00Z"]
EXTRACTED = datetime(2025, 3, 2, tzinfo=UTC)


def test_run_silver_builds_the_ats_tables(
    silver_lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HIRESTREAM_PII_SALT", TEST_SALT)
    land(
        silver_lake,
        EXTRACTED,
        {"candidates": [candidate("c1", "ann@x.example", datetime(2025, 3, 1))]},
        mode="full",
    )
    result = runner.invoke(app, [*ATS, "--run-id", "ats-1"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert "run_id=ats-1 source=ats mode=incremental as_of=2025-03-03T00:00:00Z" in out
    assert "baseline 20250302T000000Z: 1 extract (1 new, a new baseline); rebuilt" in out
    assert "ats_candidates: 1 row (1 read, 0 superseded)" in out
    assert "ats_offers: 0 rows (0 read, 0 superseded)" in out
    assert "touched: 1 date (2025-03-01 .. 2025-03-01)" in out
    quiet = plain(runner.invoke(app, [*ATS, "--run-id", "ats-2"]).output)
    assert "(0 new); nothing new: tables unchanged" in quiet and "touched: 0 dates" in quiet
    again = plain(runner.invoke(app, [*ATS, "--run-id", "ats-1"]).output)
    assert "(already finished: nothing to do)" in again
    assert silver_lake.exists("state/touched_partitions/ats-1/ats.json")


@pytest.mark.parametrize(
    ("salt", "message"),
    [(None, "HIRESTREAM_PII_SALT is not set"), ("change-me", "placeholder")],
)
def test_run_silver_ats_needs_a_real_salt(
    silver_lake: Lake, monkeypatch: pytest.MonkeyPatch, salt: str | None, message: str
) -> None:
    if salt is None:
        monkeypatch.delenv("HIRESTREAM_PII_SALT", raising=False)
    else:
        monkeypatch.setenv("HIRESTREAM_PII_SALT", salt)
    result = runner.invoke(app, ATS)
    assert result.exit_code == 2 and message in plain(result.output)
    assert not silver_lake.exists("state/pii")  # refused before anything ran


def test_run_silver_ats_without_an_extract(
    silver_lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HIRESTREAM_PII_SALT", TEST_SALT)
    result = runner.invoke(app, ATS)
    assert result.exit_code == 1
    assert "run `hirestream ingest ats` first" in plain(result.output)


HRIS = ["run", "silver", "--source", "hris", "--as-of", "2025-03-05T00:00:00Z"]


def test_run_silver_builds_hris_snapshots(
    silver_lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HIRESTREAM_PII_SALT", TEST_SALT)
    day = date(2025, 3, 3)
    row = employee(day, "E1")
    put_snapshot(silver_lake, day, [row, row, employee(day, "E2", employment_status="gone")])
    result = runner.invoke(app, [*HRIS, "--run-id", "hris-1"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert "run_id=hris-1 source=hris mode=incremental as_of=2025-03-05T00:00:00Z" in out
    assert (
        "files: 1 new, 1 read, 0 superseded · lines: 3 · written: 1 · collapsed: 1 · "
        "quarantined: 1 (INVALID_ENUM 1)"
    ) in out
    assert "touched: 1 snapshot_date partition (2025-03-03 .. 2025-03-03)" in out
    put_snapshot(silver_lake, day, [row], revision=2)
    fixed = plain(runner.invoke(app, [*HRIS, "--run-id", "hris-2"]).output)
    assert "files: 1 new, 1 read, 1 superseded · lines: 1 · written: 1" in fixed
    again = plain(runner.invoke(app, [*HRIS, "--run-id", "hris-1"]).output)
    assert "(already finished: nothing to do)" in again
    assert silver_lake.exists("state/touched_partitions/hris-1/hris.json")


def test_run_silver_hris_needs_the_salt(silver_lake: Lake, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIRESTREAM_PII_SALT", raising=False)
    result = runner.invoke(app, HRIS)
    assert result.exit_code == 2 and "HIRESTREAM_PII_SALT is not set" in plain(result.output)


def test_run_silver_hris_reports_a_bad_file(
    silver_lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HIRESTREAM_PII_SALT", TEST_SALT)
    put_snapshot(silver_lake, date(2025, 3, 3), [], raw_header="")
    result = runner.invoke(app, HRIS)
    assert result.exit_code == 1 and "it has no header" in plain(result.output)


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--source", "nope"], "choose from scheduling"),
        (["--source", "scheduling", "--mode", "sideways"], "choose from incremental, bulk"),
        (["--source", "scheduling", "--as-of", "yesterday"], "not an ISO-8601 time"),
    ],
)
def test_run_silver_rejects_bad_arguments(args: list[str], message: str) -> None:
    result = runner.invoke(app, ["run", "silver", *args])
    assert result.exit_code == 2 and message in plain(result.output)


GOLD = ["run", "gold", "--as-of", "2025-03-03T00:00:00Z"]


def test_run_gold_builds_the_dimensions_and_skips_a_finished_run(
    silver_lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HIRESTREAM_PII_SALT", TEST_SALT)
    rows = {
        "candidates": [candidate("c1", "ann@x.example", datetime(2025, 3, 1))],
        "requisitions": [requisition("r1", datetime(2025, 3, 1))],
    }
    land(silver_lake, EXTRACTED, rows, mode="full")
    assert runner.invoke(app, [*ATS, "--run-id", "ats-1"]).exit_code == 0
    put_snapshot(silver_lake, date(2025, 3, 3), [employee(date(2025, 3, 3), "E1")])
    assert runner.invoke(app, [*HRIS, "--run-id", "hris-1"]).exit_code == 0
    assert runner.invoke(app, [*SILVER, "--mode", "bulk", "--run-id", "sched-1"]).exit_code == 0
    board = ["run", "silver", "--source", "jobboard", "--as-of", "2025-03-02T00:00:00Z"]
    assert runner.invoke(app, [*board, "--mode", "bulk", "--run-id", "board-1"]).exit_code == 0
    window = {"sim_start": "2025-01-01", "sim_end": "2025-03-31"}
    silver_lake.write_new_json("_runs/backfill/manifest.json", {"window": window})
    monkeypatch.delenv("HIRESTREAM_PII_SALT")  # gold reads silver only: it needs no salt
    result = runner.invoke(app, [*GOLD, "--run-id", "gold-1"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert "run_id=gold-1 mode=incremental as_of=2025-03-03T00:00:00Z" in out
    assert "dim_date: 486 rows · version gold-1 (published)" in out  # 30 + 90 + 365 + unknown
    assert "dim_source_channel: 6 rows · version gold-1 (published)" in out
    assert "dim_requisition: 2 rows · version gold-1 (published)" in out
    assert "dim_candidate: 2 rows · version gold-1 (published)" in out
    assert "dim_employee: 2 rows · version gold-1 (published)" in out  # E1 and unknown
    # E1 was hired before the window and never changed: no movement.
    assert "fct_employee_movement: 0 rows · version gold-1 (published)" in out
    assert "hris silver: version hris-1, 1 run" in out
    assert "employee versions: a full build; 0 clamped effective dates" in out
    assert "movements: none" in out
    # No application yet, and no interview: an empty pipeline, built in full the first time.
    assert "fct_application_pipeline: 0 rows · version gold-1 (published)" in out
    assert "scheduling silver: version sched-1" in out
    assert "applications: 0 recomputed (every application), 0 updated" in out
    assert "outcomes: none" in out
    assert "fct_interview: 0 rows · version gold-1 (published)" in out
    assert "interviews: 0, 0 unresolved interviewer keys" in out
    assert "final status: none" in out
    # The fixture's three job views name a requisition ATS silver doesn't have.
    assert "fct_jobboard_event: 3 rows · version gold-1 (published)" in out
    assert "agg_jobboard_req_daily: 1 row · version gold-1 (published)" in out
    assert "job board: every date, a new version; 0 suspected bot events" in out
    assert "bot rules: none; unresolved requisition keys 3, employee keys 0" in out
    assert "window: 2025-01-01 .. 2025-03-31" in out
    assert (
        "ats silver: version ats-1, extract 20250302T000000Z, data as of 2025-03-01T00:00:00Z"
        in out
    )
    again = plain(runner.invoke(app, [*GOLD, "--run-id", "gold-1"]).output)
    assert "(already finished: nothing to do)" in again and "(published)" not in again
    assert silver_lake.exists("state/gold_runs/gold-1.json")


def test_run_gold_builds_only_the_tables_asked_for(silver_lake: Lake) -> None:
    result = runner.invoke(app, [*GOLD, "--tables", "dim_source_channel, dim_source_channel"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    run_id = out.split()[0].removeprefix("run_id=")
    assert re.fullmatch(r"[0-9]{8}T[0-9]{6}Z-gold-[0-9a-f]{4}", run_id)
    assert out.count("dim_source_channel: 6 rows") == 1
    assert "window:" not in out and "ats silver:" not in out  # it read neither


@pytest.mark.parametrize(
    ("table", "message"),
    [
        ("dim_requisition", "run `hirestream run silver --source ats` first"),
        ("dim_date", "exactly one generator run in _runs/, found none"),
        ("dim_employee", "run `hirestream run silver --source hris` first"),
        ("fct_application_pipeline", "run `hirestream run silver --source ats` first"),
    ],
)
def test_run_gold_without_its_inputs(silver_lake: Lake, table: str, message: str) -> None:
    result = runner.invoke(app, [*GOLD, "--tables", table])
    assert result.exit_code == 1 and message in plain(result.output)
    assert not silver_lake.exists(f"state/current/gold/{table}.json")


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--tables", "dim_date,dim_colour"], "no such gold table: dim_colour"),
        (["--mode", "bulk"], "choose from incremental, full"),
        (["--as-of", "yesterday"], "not an ISO-8601 time"),
        (["--reprocess-days", "-1"], "-1 is not in the range x>=0"),
    ],
)
def test_run_gold_rejects_bad_arguments(args: list[str], message: str) -> None:
    result = runner.invoke(app, ["run", "gold", *args])
    assert result.exit_code == 2 and message in plain(result.output)


DQ = ["dq", "run", "--layer", "silver", "--as-of", "2025-03-02T00:00:00Z"]
FAILING_CHECKS = """
- id: S-JB-01
  layer: silver
  table: silver.jobboard_events
  type: unique
  params: { columns: [event_id] }
  severity: error
  blocking: true
  description: event_id is unique after dedupe
- id: S-JB-90
  layer: silver
  table: silver.jobboard_events
  type: row_count_min
  params: { fail: 10 }
  severity: error
  blocking: true
  description: at least ten events
- id: S-JB-91
  layer: silver
  table: silver.jobboard_events
  type: freshness
  params: { column: _arrival_ts, fail: 1 }
  severity: warn
  blocking: false
  description: the newest arrival is within an hour of the logical date's end
"""


@pytest.fixture
def board_lake(silver_lake: Lake, monkeypatch: pytest.MonkeyPatch) -> Lake:
    """silver_lake with its job board silver built, and no Slack webhook from the environment."""
    monkeypatch.delenv("HIRESTREAM_SLACK_WEBHOOK", raising=False)
    board = ["run", "silver", "--source", "jobboard", "--as-of", "2025-03-02T00:00:00Z"]
    assert runner.invoke(app, [*board, "--mode", "bulk", "--run-id", "board-1"]).exit_code == 0
    window = {"sim_start": "2025-01-01", "sim_end": "2025-03-31"}  # S-JB-04 reads :sim_start
    silver_lake.write_new_json("_runs/backfill/manifest.json", {"window": window})
    return silver_lake


def test_dq_run_checks_a_gate_and_records_it(board_lake: Lake) -> None:
    result = runner.invoke(app, [*DQ, "--run-id", "dq-1", "--checks", "S-JB-01, S-JB-04"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    attempt = re.search(r"attempt=([0-9]{8}T[0-9]{12}Z)", out)
    assert attempt is not None
    assert "run_id=dq-1 layer=silver as_of=2025-03-02T00:00:00Z logical_date=2025-03-01" in out
    assert "S-JB-01 silver.jobboard_events: pass 0 (threshold 0)" in out
    assert "S-JB-04 silver.jobboard_events: pass 0 (threshold 0)" in out
    results = f"ops/dq_results/dq-1/silver/{attempt[1]}"
    assert f"checks: 2 · pass 2 · warn 0 · fail 0 · results: {results}" in out
    assert "DQ " not in out  # no alerts
    assert board_lake.exists(results)
    assert board_lake.exists(f"state/dq_runs/dq-1/silver/{attempt[1]}.json")


def test_dq_run_names_its_own_runs(board_lake: Lake) -> None:
    result = runner.invoke(app, [*DQ, "--checks", "S-JB-01"])
    assert result.exit_code == 0, result.output
    run_id = plain(result.output).split()[0].removeprefix("run_id=")
    assert re.fullmatch(r"[0-9]{8}T[0-9]{6}Z-dq-[0-9a-f]{4}", run_id)


def test_dq_run_fails_a_gate_whose_blocking_check_failed(
    board_lake: Lake, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checks = tmp_path / "checks.yaml"
    checks.write_text(FAILING_CHECKS)
    config = cli_config(board_lake, checks)
    monkeypatch.setattr("hirestream.config.load_pipeline_config", lambda: config)
    hook = "http://hooks.example/services/secret-token"  # not https: Slack is left out, loudly
    monkeypatch.setenv("HIRESTREAM_SLACK_WEBHOOK", hook)
    result = runner.invoke(app, [*DQ, "--run-id", "dq-2"])
    assert result.exit_code == 1
    out = plain(result.output)
    assert "S-JB-90 silver.jobboard_events: fail 3 (threshold 10)" in out
    assert "S-JB-91 silver.jobboard_events [2025-03-01]: warn" in out
    assert "checks: 3 · pass 1 · warn 1 · fail 1" in out
    assert (
        "DQ FAIL (blocking) S-JB-90 silver.jobboard_events: observed 3 vs threshold 10; at "
        "least ten events · run dq-2 · docs/RUNBOOK.md#s-jb-90"
    ) in out
    assert "DQ WARN S-JB-91 silver.jobboard_events: observed" in out
    assert "dq run: slack alerts off: HIRESTREAM_SLACK_WEBHOOK must be an https URL" in out
    assert "secret-token" not in out
    assert (
        "dq run: 1 blocking check failed: S-JB-90 (silver.jobboard_events); what runs after "
        "the silver gate must not"
    ) in out


def test_dq_run_without_its_inputs_checks_nothing(board_lake: Lake) -> None:
    result = runner.invoke(app, ["dq", "run", "--layer", "gold", "--run-id", "dq-3"])
    assert result.exit_code == 1
    assert "dq run: no live version of gold.dim_employee, " in plain(result.output)
    assert not board_lake.exists("ops/dq_results/dq-3")


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--layer", "bronze"], "choose from silver, gold, warehouse"),
        (["--layer", "silver", "--checks", "S-JB-01,G-JB-01"], "no silver check G-JB-01"),
        (["--layer", "silver", "--as-of", "yesterday"], "not an ISO-8601 time"),
    ],
)
def test_dq_run_rejects_bad_arguments(board_lake: Lake, args: list[str], message: str) -> None:
    result = runner.invoke(app, ["dq", "run", *args])
    assert result.exit_code == 2 and message in plain(result.output)


def cli_config(lake: Lake, checks: Path) -> PipelineConfig:
    return PipelineConfig(
        env="local",
        lake_root=lake.paths.root.removeprefix("file:"),
        dq_checks=checks,
        spark=SparkConfig(master="local[2]", shuffle_partitions=2),
    )


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--target", "redshift"], "choose postgres; Redshift loads with `hirestream cloud load`"),
        (["--tables", "dim_date,dim_colour"], "no such gold table: dim_colour"),
    ],
)
def test_load_rejects_bad_arguments(args: list[str], message: str) -> None:
    result = runner.invoke(app, ["load", *args])
    assert result.exit_code == 2 and message in plain(result.output)


def test_load_reads_only_a_local_lake(monkeypatch: pytest.MonkeyPatch) -> None:
    config = PipelineConfig(env="cloud", lake_root="s3a://bucket/lake", dq_checks=Path("x"))
    monkeypatch.setattr("hirestream.config.load_pipeline_config", lambda: config)
    result = runner.invoke(app, ["load"])
    assert result.exit_code == 2 and "the Postgres load reads a local lake" in plain(result.output)


def test_load_needs_a_warehouse(silver_lake: Lake, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("HIRESTREAM_WAREHOUSE_DSN", "WAREHOUSE_DB_NAME", "WAREHOUSE_DB_USER"):
        monkeypatch.delenv(key, raising=False)
    result = runner.invoke(app, ["load"])
    assert result.exit_code == 1
    assert "load: no warehouse configured: set HIRESTREAM_WAREHOUSE_DSN" in plain(result.output)


def test_dq_run_needs_a_warehouse_to_check_it(
    silver_lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    for key in ("HIRESTREAM_WAREHOUSE_DSN", "WAREHOUSE_DB_NAME", "WAREHOUSE_DB_USER"):
        monkeypatch.delenv(key, raising=False)
    result = runner.invoke(app, ["dq", "run", "--layer", "warehouse"])
    assert result.exit_code == 1
    assert "dq run: no warehouse configured: set HIRESTREAM_WAREHOUSE_DSN" in plain(result.output)


@pytest.mark.parametrize(
    ("root", "dsn"),
    [
        ("s3a://bucket/lake", "dbname=unused"),  # not a local lake
        (None, "host=127.0.0.1 port=1 dbname=x connect_timeout=2"),  # nothing listens there
    ],
)
def test_dq_results_the_warehouse_cant_take_stay_in_the_lake(
    root: str | None, dsn: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The warehouse gate copies its results after sending its alerts; when the copy fails,
    the gate exits 1 and the next load brings them in (ADR-0037)."""
    paths = LakePaths.from_root(root or tmp_path)
    assert cli._copy_dq_results(dsn, paths) is False
    err = capsys.readouterr().err
    assert "dq run: the results stay in the lake, not copied to the warehouse" in err


def test_check_ground_truth_needs_one_run_and_a_warehouse(
    silver_lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    for key in ("HIRESTREAM_WAREHOUSE_DSN", "WAREHOUSE_DB_NAME", "WAREHOUSE_DB_USER"):
        monkeypatch.delenv(key, raising=False)
    none = runner.invoke(app, ["metrics", "check-ground-truth"])
    assert none.exit_code == 1 and "name the run with --run-id; _runs/ holds none" in plain(
        none.output
    )
    silver_lake.write_new_json("_runs/gt1/ground_truth.json", {"version": 4})
    silver_lake.write_new_json("_runs/gt1/manifest.json", {"preset": "tiny"})
    missing = runner.invoke(app, ["metrics", "check-ground-truth", "--run-id", "gt9"])
    assert missing.exit_code == 1 and "no ground truth for run gt9" in plain(missing.output)
    nowhere = runner.invoke(app, ["metrics", "check-ground-truth"])
    assert nowhere.exit_code == 1
    assert "metrics check-ground-truth: no warehouse configured" in plain(nowhere.output)
    refresh = runner.invoke(app, ["metrics", "refresh"])
    assert refresh.exit_code == 1 and "metrics refresh: no warehouse configured" in plain(
        refresh.output
    )


def test_check_ground_truth_explains_a_held_back_run(silver_lake: Lake) -> None:
    window = {"sim_start": "2025-01-01", "sim_end": "2025-03-31"}
    manifest = {"window": window, "landed_through": "2025-03-26"}
    silver_lake.write_new_json("_runs/h1/manifest.json", manifest)
    held = runner.invoke(app, ["metrics", "check-ground-truth"])
    assert held.exit_code == 1
    assert "run h1 has landed through 2025-03-26 of a window that ends 2025-03-31" in plain(
        held.output
    )
