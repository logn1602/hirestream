"""The local pipeline's steps, runner and measurements (ADR-0037)."""

from __future__ import annotations

import json
import os
import re
import sys
from collections.abc import Mapping
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from hirestream import pipeline
from hirestream.pipeline import Heap, Step, StepResult

DAY = date(2025, 12, 31)
AS_OF = "2026-01-01T00:00:00Z"

GC_LOG = """\
[0.003s][info][gc] Using G1
[0.004s][info][gc,init] Heap Region Size: 1M
[0.004s][info][gc,init] Heap Initial Capacity: 384M
[0.004s][info][gc,init] Heap Max Capacity: 1G
[0.130s][info][gc     ] GC(0) Pause Young (Normal) (G1 Evacuation Pause) 31M->20M(386M) 1.921ms
[0.577s][info][gc     ] GC(3) Pause Young (Concurrent Start) (Metadata) 36M->29M(386M) 1.3ms
[0.580s][info][gc     ] GC(4) Pause Remark 30M->30M(110M) 0.655ms
[0.580s][info][gc     ] GC(4) Pause Cleanup 30M->30M(110M) 0.033ms
[5.250s][info][gc     ] GC(9) Pause Young (Normal) (G1 Evacuation Pause) 905M->610M(1024M) 12.212ms
[6.100s][info][gc     ] GC(11) Pause Young (Mixed) (G1 Evacuation Pause) 700M->480M(1024M) 9.5ms
[9.000s][info][gc     ] GC(15) Pause Full (G1 Compaction Pause) 1010M->530M(1024M) 812.4ms
[9.900s][info][gc     ] GC(16) Pause Remark 990M->990M(1024M) 2.1ms
[9.901s][info][gc     ] GC(16) Pause Cleanup 992M->992M(1024M) 0.4ms
"""
LAUNCHER_LOG = """\
[0.003s][info][gc,init] Heap Max Capacity: 128M
[0.200s][info][gc     ] GC(0) Pause Young (Normal) (G1 Evacuation Pause) 12M->3M(128M) 0.9ms
"""


def names(chain: list[Step]) -> list[str]:
    return [s.name for s in chain]


def test_a_run_for_a_day_is_as_of_the_next_midnight() -> None:
    assert pipeline.as_of(DAY) == datetime(2026, 1, 1, tzinfo=UTC)
    assert pipeline.as_of(date(2024, 2, 28)) == datetime(2024, 2, 29, tzinfo=UTC)


def test_the_chain_is_spec_15s_order_under_one_run_id() -> None:
    chain = pipeline.steps(DAY, "incremental", "r1")
    assert names(chain) == [
        "ingest-ats",
        "ingest-hris",
        "silver-scheduling",
        "silver-jobboard",
        "silver-ats",
        "silver-hris",
        "dq-silver",
        "gold",
        "dq-gold",
        "load",
        "dq-warehouse",
        "metrics",
    ]
    for step in chain:
        if step.name not in {"ingest-hris", "metrics"}:  # a check of a file, and views
            assert step.args[step.args.index("--run-id") + 1] == "r1", step.name
    for step in chain:
        if "--as-of" in step.args:
            assert step.args[step.args.index("--as-of") + 1] == AS_OF
    by = {s.name: s for s in chain}
    assert by["silver-hris"].args[:6] == (
        "run",
        "silver",
        "--source",
        "hris",
        "--mode",
        "incremental",
    )
    assert "--full" not in by["ingest-ats"].args and "--full" not in by["load"].args
    assert by["gold"].args[:4] == ("run", "gold", "--mode", "incremental")
    assert by["ingest-hris"].args == ("ingest", "hris", "--date", "2025-12-31")
    assert [s.name for s in chain if not s.spark] == ["ingest-hris", "load", "metrics"]


def test_bulk_rebuilds_everything() -> None:
    by = {s.name: s for s in pipeline.steps(DAY, "bulk", "r1")}
    assert by["ingest-ats"].args == ("ingest", "ats", "--full", "--run-id", "r1")
    assert by["ingest-hris"].args == ("ingest", "hris", "--date", "2025-12-31")
    assert all(by[f"silver-{s}"].args[5] == "bulk" for s in pipeline.SILVER_SOURCES)
    assert by["gold"].args[:4] == ("run", "gold", "--mode", "full")
    assert by["load"].args == ("load", "--target", "postgres", "--full", "--run-id", "r1")


def test_gold_can_be_split_by_table() -> None:
    chain = pipeline.steps(DAY, "bulk", "r1", gold_tables=["dim_date", "fct_interview"])
    gold = [s for s in chain if s.name.startswith("gold")]
    assert names(gold) == ["gold-dim_date", "gold-fct_interview"]
    assert gold[1].args == (
        "run", "gold", "--tables", "fct_interview", "--mode", "full",
        "--as-of", AS_OF, "--run-id", "r1-fct_interview",
    )  # fmt: skip
    assert names(chain).index("dq-silver") < names(chain).index("gold-dim_date")


def test_the_summary_runs_after_the_chain_with_each_steps_state() -> None:
    chain = pipeline.steps(DAY, "incremental", "r1")
    results = [pipeline.StepResult(chain[0], 0, 1.0), pipeline.StepResult(chain[1], 1, 1.0)]
    states = pipeline.states(chain, results)
    assert list(states) == names(chain)
    assert (states["ingest-ats"], states["ingest-hris"], states["metrics"]) == (
        "success", "failed", "upstream_failed"
    )  # fmt: skip
    started = datetime(2026, 1, 1, 1, 2, 3, tzinfo=UTC)
    step = pipeline.summary(DAY, "incremental", "r1", {"gold": "success"}, started)
    assert (step.name, step.spark) == ("summary", False)
    assert step.args == (
        "run", "summary", "--date", "2025-12-31", "--mode", "incremental", "--run-id", "r1",
        "--states", '{"gold":"success"}', "--started-at", "2026-01-01T01:02:03Z",
    )  # fmt: skip


def test_a_step_is_selected_by_name() -> None:
    chain = pipeline.steps(DAY, "incremental", "r1")
    assert pipeline.select(chain, "dq-gold") is chain[8]
    with pytest.raises(pipeline.PipelineError, match="no step 'gold-facts': choose from ingest"):
        pipeline.select(chain, "gold-facts")


def test_an_unknown_mode_is_refused() -> None:
    with pytest.raises(ValueError, match="mode must be one of"):
        pipeline.steps(DAY, "weekly", "r1")  # type: ignore[arg-type]


def test_a_step_is_this_interpreters_cli() -> None:
    step = Step("metrics", ("metrics", "refresh"), spark=False)
    assert step.command() == [sys.executable, "-m", "hirestream", "metrics", "refresh"]
    assert step.shown() == "hirestream metrics refresh"


def manifest(lake: Path, run: str, sim_end: str, landed_through: str | None = None) -> None:
    folder = lake / "_runs" / run
    folder.mkdir(parents=True)
    window = {"sim_start": "2025-01-01", "sim_end": sim_end}
    (folder / "manifest.json").write_text(
        json.dumps({"window": window, "landed_through": landed_through})
    )


def test_the_default_day_is_the_generator_runs_last(tmp_path: Path) -> None:
    with pytest.raises(pipeline.PipelineError, match="holds none"):
        pipeline.window_end(tmp_path)
    manifest(tmp_path, "a", "2025-03-31")
    assert pipeline.window_end(tmp_path) == date(2025, 3, 31)
    manifest(tmp_path, "b", "2025-12-31")
    with pytest.raises(pipeline.PipelineError, match="holds a, b"):
        pipeline.window_end(tmp_path)


def test_the_default_day_is_the_last_landed_one(tmp_path: Path) -> None:
    """ADR-0052: a backfill holding days back stops early, and the live tail moves it on."""
    manifest(tmp_path, "a", "2025-03-31", landed_through="2025-03-17")
    assert pipeline.window_end(tmp_path) == date(2025, 3, 17)


class Fake:
    """Steps that succeed unless named in `fail`; each records the environment it got and,
    when asked to log GC, writes a log where JAVA_TOOL_OPTIONS points."""

    def __init__(self, fail: str | None = None, logs: Mapping[str, str] | None = None) -> None:
        self.fail = fail
        self.logs = logs or {}
        self.seen: list[tuple[str, dict[str, str]]] = []

    def __call__(self, step: Step, env: Mapping[str, str]) -> tuple[int, float | None]:
        self.seen.append((step.name, dict(env)))
        options = env.get("JAVA_TOOL_OPTIONS", "")
        if found := re.search(r"file=(\S+)", options):
            for pid, text in self.logs.items():
                Path(found[1].replace("%p", pid)).write_text(text)
        return (1 if step.name == self.fail else 0), 42.0


def test_run_stops_at_the_first_failure() -> None:
    chain = pipeline.steps(DAY, "incremental", "r1")
    fake, started, ended = Fake(fail="dq-silver"), [], []
    ticks = iter(range(100))
    results = pipeline.run(
        chain,
        {"PATH": "x"},
        execute=fake,
        on_start=lambda s: started.append(s.name),
        on_end=lambda r: ended.append((r.step.name, r.exit_code)),
        clock=lambda: float(next(ticks)),
    )
    upto = names(chain).index("dq-silver") + 1
    assert [r.step.name for r in results] == names(chain)[:upto]
    assert ended[-1] == ("dq-silver", 1) and started == names(chain)[:upto]
    assert [r.ok for r in results] == [True] * (upto - 1) + [False]
    assert all(r.seconds == 1.0 and r.heap is None for r in results)
    assert all("JAVA_TOOL_OPTIONS" not in env for _, env in fake.seen)


def test_run_measures_each_spark_step_from_its_gc_log(tmp_path: Path) -> None:
    chain = [
        Step("silver-hris", ("run", "silver", "--source", "hris")),
        Step("load", ("load",), spark=False),
    ]
    fake = Fake(logs={"7": GC_LOG, "8": LAUNCHER_LOG})
    results = pipeline.run(chain, {"JAVA_TOOL_OPTIONS": "-Dkeep=1"}, gc_logs=tmp_path, execute=fake)
    silver, load = results
    # 610 after the young pause, 530 after the full one; never the remark's 990: it copies nothing
    assert silver.heap == Heap(max_mib=1024, peak_after_gc_mib=610, peak_after_old_gc_mib=530,
                               full_gcs=1, pauses=9)  # fmt: skip
    assert load.heap is None and silver.max_rss_mib == 42.0
    options = dict(fake.seen)["silver-hris"]["JAVA_TOOL_OPTIONS"]
    assert options == f"-Dkeep=1 -Xlog:gc,gc+init:file={tmp_path / 'silver-hris' / 'gc-%p.log'}"
    assert dict(fake.seen)["load"]["JAVA_TOOL_OPTIONS"] == "-Dkeep=1"


def test_a_gc_log_without_pauses_says_nothing() -> None:
    assert pipeline.parse_gc_log("[0.003s][info][gc,init] Heap Max Capacity: 1G\n") is None
    remark_only = "[0.580s][info][gc     ] GC(4) Pause Remark 30M->30M(110M) 0.655ms\n"
    assert pipeline.parse_gc_log(remark_only) is None  # it copied nothing
    assert pipeline.read_heap(Path("/nonexistent")) is None
    young = pipeline.parse_gc_log(LAUNCHER_LOG)
    assert young == Heap(max_mib=128, peak_after_gc_mib=3, peak_after_old_gc_mib=None,
                         full_gcs=0, pauses=1)  # fmt: skip


PS_LINES = """\
    1     0  9000
  100     1  2048
  101   100  1024000
  102   100   512
  103   102  4096
  200     1   777
  PID  PPID   RSS
"""


def test_a_steps_rss_counts_every_process_it_started() -> None:
    found = pipeline.parse_ps(PS_LINES)
    assert len(found) == 6  # the header is no process
    assert pipeline.tree_kib(found, 100) == 2048 + 1024000 + 512 + 4096  # the JVM, 101, included
    assert pipeline.tree_kib(found, 103) == 4096
    assert pipeline.tree_kib(found, 999) == 0  # gone between the samples


def test_ps_lists_this_process() -> None:
    found = pipeline.processes()
    assert found is not None and found[os.getpid()][0] == os.getppid()


def test_rss_is_bytes_on_macos_and_kibibytes_on_linux() -> None:
    assert pipeline.rss_mib(3 * 2**20, "darwin") == 3.0
    assert pipeline.rss_mib(3 * 2**10, "linux") == 3.0


def test_the_table_lines_up_each_step() -> None:
    step = Step("silver-hris", ())
    heap = Heap(1024, 610, 530, 1, 7)
    results = [StepResult(step, 0, 9.04, 210.4, heap), StepResult(Step("load", ()), 1, 125.6)]
    plain = pipeline.table(results)
    assert plain == [
        "step         exit        time",
        "silver-hris     0       9.0 s",
        "load            1  2 min 06 s",
        "total              2 min 15 s",
    ]
    measured = pipeline.table(results, measured=True)
    assert measured[0].split() == [
        "step", "exit", "time", "peak", "RSS", "heap", "max", "after", "GC", "after", "old",
        "GC", "full", "GCs",
    ]  # fmt: skip
    assert measured[1].split()[4:] == [
        "210",
        "MiB",
        "1,024",
        "MiB",
        "610",
        "MiB",
        "530",
        "MiB",
        "1",
    ]
    assert measured[2].split()[-5:] == ["-", "-", "-", "-", "-"]


def test_execute_runs_the_step_and_reaps_it(capfd: pytest.CaptureFixture[str]) -> None:
    code, rss = pipeline.execute(Step("help", ("run", "--help"), spark=False), os.environ)
    assert code == 0 and rss is not None and rss > 1
    assert "pipeline" in capfd.readouterr().out
    bad, _ = pipeline.execute(Step("bad", ("run", "nonesuch"), spark=False), os.environ)
    assert bad == 2


def test_ctrl_c_waits_for_the_step_to_finish_its_own(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A `cloud submit` cancels its job run on Ctrl-C, which reaches it too: the chain must not
    end before that is done."""
    done = tmp_path / "cancelled"
    script = f"import pathlib, time; time.sleep(0.5); pathlib.Path({str(done)!r}).touch()"
    monkeypatch.setattr(Step, "command", lambda self: [sys.executable, "-c", script])

    def ctrl_c() -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(pipeline, "processes", ctrl_c)
    with pytest.raises(KeyboardInterrupt):
        pipeline.execute(Step("silver-ats", ()), os.environ)
    assert done.exists()
