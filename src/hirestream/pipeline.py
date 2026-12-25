"""The local pipeline: SPEC §5.3's `run pipeline`, the daily chain of §15 (ADR-0037).

Every step is a `hirestream` command in a process of its own, as each is an Airflow task in
`hirestream_daily`, which runs one step at a time through `run pipeline --step` (ADR-0046). They
run in order under one run id, so the checks of a run judge the silver runs that share it
(ADR-0031), and the chain stops at the first step that exits non-zero. A blocking DQ failure
exits 1, so nothing after its gate runs: SPEC §12.1's circuit breaker.

A run for day D is as of the next midnight (UTC), which makes D the gates' logical date. `bulk`
rebuilds everything, for a freshly backfilled lake's first run: an incremental stream run lists
only the 48 hours before its as-of, so it would see two days of a year of bronze.

`run` can also measure each step, for the smoke (`run smoke`): its time, the peak RSS of its
processes (Spark's JVM included, sampled with `ps`), and for a step that starts Spark, the
driver's heap from its GC log (`-Xlog:gc`, through `JAVA_TOOL_OPTIONS`, so no Spark setting
changes).
"""

from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Final, Literal

Mode = Literal["incremental", "bulk"]
MODES: Final = ("incremental", "bulk")
SILVER_SOURCES: Final = ("scheduling", "jobboard", "ats", "hris")  # SPEC §15's order
RUNS: Final = "_runs"  # the generator's run folders (ADR-0015)
GC_LOG: Final = "gc-%p.log"  # %p: the JVM's pid; spark-submit's launcher writes one too
PS: Final = ("ps", "-A", "-o", "pid=,ppid=,rss=")  # RSS in KiB, on macOS and Linux alike
SAMPLE_EVERY: Final = 0.5  # seconds between a running step's RSS samples


class PipelineError(RuntimeError):
    """The pipeline can't start: there is no day to run it for."""


@dataclass(frozen=True)
class Step:
    """One command of the chain: `hirestream <args>`, in a process of its own."""

    name: str
    args: tuple[str, ...]
    spark: bool = True  # starts a JVM, whose heap can be measured

    def command(self) -> list[str]:
        return [sys.executable, "-m", "hirestream", *self.args]

    def shown(self) -> str:
        """The command as a shell takes it: a summary's states are JSON, which needs quotes."""
        return shlex.join(("hirestream", *self.args))


def as_of(day: date) -> datetime:
    """The time a run for `day` is as of: the next midnight, UTC (the gates' logical date is the
    day before their as-of, ADR-0030)."""
    following = day + timedelta(days=1)
    return datetime(following.year, following.month, following.day, tzinfo=UTC)


def steps(
    day: date, mode: Mode, run_id: str, *, gold_tables: Sequence[str] | None = None
) -> list[Step]:
    """The chain for `day`. `bulk` takes a new ATS baseline, rebuilds every silver source from
    all of its bronze and gold in full, and replaces the warehouse's tables from gold.
    `gold_tables` splits gold into a step per table, in that order, so each can be measured on
    its own; each takes a run id of its own, since a gold run's record is per run id."""
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, got {mode!r}")
    moment = as_of(day).isoformat().replace("+00:00", "Z")
    bulk = mode == "bulk"
    full = ("--full",) if bulk else ()
    run = ("--as-of", moment, "--run-id", run_id)
    chain = [Step("ingest-ats", ("ingest", "ats", *full, "--run-id", run_id))]
    landing = ("ingest", "hris", "--date", day.isoformat())
    chain.append(Step("ingest-hris", landing, spark=False))  # a check, in Python (ADR-0047)
    for source in SILVER_SOURCES:
        silver: tuple[str, ...] = ("run", "silver", "--source", source, "--mode", mode, *run)
        chain.append(Step(f"silver-{source}", silver))
    chain.append(Step("dq-silver", ("dq", "run", "--layer", "silver", *run)))
    gold_mode = "full" if bulk else "incremental"
    if gold_tables is None:
        chain.append(Step("gold", ("run", "gold", "--mode", gold_mode, *run)))
    else:
        for table in gold_tables:
            own = ("--as-of", moment, "--run-id", f"{run_id}-{table}")
            args = ("run", "gold", "--tables", table, "--mode", gold_mode, *own)
            chain.append(Step(f"gold-{table}", args))
    chain.append(Step("dq-gold", ("dq", "run", "--layer", "gold", *run)))
    load = ("load", "--target", "postgres", *full, "--run-id", run_id)
    chain.append(Step("load", load, spark=False))  # pyarrow and psycopg (ADR-0032)
    chain.append(Step("dq-warehouse", ("dq", "run", "--layer", "warehouse", *run)))
    chain.append(Step("metrics", ("metrics", "refresh"), spark=False))
    return chain


def summary(
    day: date, mode: Mode, run_id: str, states: Mapping[str, str], started_at: datetime
) -> Step:
    """The run's summary (ADR-0048), which runs after its chain whatever happened to it, as
    `hirestream_daily`'s `publish_run_summary` does: each step's state, as Airflow names them."""
    args = (
        "run", "summary", "--date", day.isoformat(), "--mode", mode, "--run-id", run_id,
        "--states", json.dumps(dict(states), separators=(",", ":")),
        "--started-at", started_at.astimezone(UTC).isoformat().replace("+00:00", "Z"),
    )  # fmt: skip
    return Step("summary", args, spark=False)  # psycopg and the lake's JSON records


def states(chain: Sequence[Step], results: Sequence[StepResult]) -> dict[str, str]:
    """Each step's state after `run`: success or failed for the steps that ran, and
    upstream_failed for those a failure kept from running, as Airflow would call them."""
    ran = {r.step.name: "success" if r.ok else "failed" for r in results}
    return {step.name: ran.get(step.name, "upstream_failed") for step in chain}


def select(chain: Sequence[Step], name: str) -> Step:
    """The step of `chain` called `name`: an Airflow task runs one (ADR-0046)."""
    for step in chain:
        if step.name == name:
            return step
    raise PipelineError(f"no step {name!r}: choose from {', '.join(s.name for s in chain)}")


def window_end(lake_root: Path) -> date:
    """The last landed day of the lake's generator run: the day a backfilled lake's data ends,
    so the default day to run the pipeline for. That is `sim_end`, or the day a backfill that
    held days back stopped at, as the live tail moves it on (ADR-0052). The lake must hold
    exactly one run."""
    runs = lake_root / RUNS
    found = sorted(runs.glob("*/manifest.json")) if runs.is_dir() else []
    if len(found) != 1:
        held = ", ".join(p.parent.name for p in found) or "none"
        raise PipelineError(
            f"pass --date: the default is the last day of the lake's generator run, but "
            f"{runs} holds {held}"
        )
    manifest = json.loads(found[0].read_text(encoding="utf-8"))
    landed = manifest.get("landed_through") or manifest["window"]["sim_end"]
    return date.fromisoformat(landed)


# ------------------------------------------------------------------ running and measuring


@dataclass(frozen=True)
class Heap:
    """The Spark driver's heap over a step, from its G1 GC log."""

    max_mib: int | None  # its maximum size (-Xmx): Spark's default is 1 GiB
    # The most it held after a collection that copies (young, mixed or full): what survived,
    # with the old generation's garbage still in it until a mixed or full one.
    peak_after_gc_mib: int
    peak_after_old_gc_mib: int | None  # after a mixed or full one: close to the live data
    full_gcs: int
    pauses: int  # every pause, the remarks and cleanups of concurrent cycles included


@dataclass(frozen=True)
class StepResult:
    step: Step
    exit_code: int
    seconds: float
    max_rss_mib: float | None = None  # its processes together, the JVM included
    heap: Heap | None = None

    @property
    def ok(self) -> bool:
        return self.exit_code == 0


Execute = Callable[[Step, Mapping[str, str]], tuple[int, float | None]]


def execute(step: Step, env: Mapping[str, str]) -> tuple[int, float | None]:
    """Run the step with this process's stdout and stderr; its exit code and the peak RSS of its
    processes in MiB: the step's own and every one it started, Spark's JVM included, summed in
    each sample. wait4's peak of the step's own process, exact between samples, is the floor:
    it can't see the JVM, which the step never waits for.

    Ctrl-C reaches the step too, which shares this process's group. It is waited for before the
    interrupt goes on, so what it does then is done and seen: a `cloud submit` cancels its job."""
    proc = subprocess.Popen(step.command(), env=dict(env))
    peak_kib = 0
    try:
        while True:
            pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
            if pid:
                break
            if (found := processes()) is not None:
                peak_kib = max(peak_kib, tree_kib(found, proc.pid))
            time.sleep(SAMPLE_EVERY)
    except KeyboardInterrupt:
        proc.wait()
        raise
    proc.returncode = os.waitstatus_to_exitcode(status)  # reaped here, not by Popen
    return proc.returncode, max(peak_kib / 1024, rss_mib(usage.ru_maxrss))


def processes() -> dict[int, tuple[int, int]] | None:
    """Every process's parent and RSS (KiB), from `ps`; None without a working `ps`."""
    try:
        done = subprocess.run(PS, capture_output=True, text=True, check=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return None
    return parse_ps(done.stdout)


def parse_ps(text: str) -> dict[int, tuple[int, int]]:
    """`ps -o pid=,ppid=,rss=` lines as {pid: (parent, RSS)}; other lines are skipped."""
    found = {}
    for line in text.splitlines():
        fields = line.split()
        if len(fields) == 3 and all(f.isdigit() for f in fields):
            pid, parent, rss = (int(f) for f in fields)
            found[pid] = (parent, rss)
    return found


def tree_kib(found: Mapping[int, tuple[int, int]], root: int) -> int:
    """The RSS of `root` and of all its descendants, in KiB."""
    children: dict[int, list[int]] = {}
    for pid, (parent, _) in found.items():
        children.setdefault(parent, []).append(pid)
    total, todo, seen = 0, [root], set()
    while todo:
        pid = todo.pop()
        if pid in seen:
            continue
        seen.add(pid)
        total += found[pid][1] if pid in found else 0
        todo.extend(children.get(pid, ()))
    return total


def rss_mib(max_rss: int, platform: str = sys.platform) -> float:
    """`ru_maxrss` in MiB: macOS counts bytes, Linux kibibytes."""
    return max_rss / 2**20 if platform == "darwin" else max_rss / 2**10


def run(
    chain: Sequence[Step],
    env: Mapping[str, str],
    *,
    gc_logs: Path | None = None,
    execute: Execute = execute,
    on_start: Callable[[Step], None] | None = None,
    on_end: Callable[[StepResult], None] | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> list[StepResult]:
    """Run `chain` in order with `env`, stopping after the first step that fails. With
    `gc_logs`, each Spark step's JVM logs its collections into `gc_logs/<step>/`."""
    results: list[StepResult] = []
    for step in chain:
        step_env = dict(env)
        folder = None
        if gc_logs is not None and step.spark:
            folder = gc_logs / step.name
            folder.mkdir(parents=True, exist_ok=True)
            flag = f"-Xlog:gc,gc+init:file={folder / GC_LOG}"
            step_env["JAVA_TOOL_OPTIONS"] = " ".join(
                o for o in (env.get("JAVA_TOOL_OPTIONS"), flag) if o
            )
        if on_start is not None:
            on_start(step)
        started = clock()
        code, rss = execute(step, step_env)
        result = StepResult(
            step, code, clock() - started, rss, read_heap(folder) if folder else None
        )
        if on_end is not None:
            on_end(result)
        results.append(result)
        if not result.ok:
            break
    return results


_PAUSE = re.compile(  # "GC(7) Pause Young (Mixed) (G1 Evacuation Pause) 96M->41M(1024M) 3.1ms"
    r"Pause (?P<kind>Young|Remark|Cleanup|Full)(?P<detail>.*?) "
    r"(?P<before>\d+)M->(?P<after>\d+)M\((?P<capacity>\d+)M\) (?P<ms>[\d.]+)ms"
)
_MAX = re.compile(r"Heap Max Capacity: (?P<size>\d+)(?P<unit>[MG])")


def started(step: Step) -> str:
    """The line printed before a step runs."""
    return f"== {step.name}: {step.shown()}"


def ended(result: StepResult) -> str:
    """The line printed after a step ran."""
    outcome = "ok" if result.ok else f"failed (exit {result.exit_code})"
    return f"== {result.step.name}: {outcome} in {result.seconds:.1f} s"


def read_heap(folder: Path) -> Heap | None:
    """The driver's heap from the GC logs in `folder`. Each JVM writes its own log; the driver's
    has the largest maximum heap (spark-submit's launcher runs on a small one)."""
    parsed = [
        h for h in (parse_gc_log(p.read_text()) for p in sorted(folder.glob("gc-*.log"))) if h
    ]
    if not parsed:
        return None
    return max(parsed, key=lambda h: (h.max_mib or 0, h.pauses))


def parse_gc_log(text: str) -> Heap | None:
    """A G1 log from `-Xlog:gc,gc+init`: its maximum heap and the most the heap held after the
    collections that copy; None if it logged none (a JVM that barely ran). A concurrent cycle's
    remark and cleanup pauses copy nothing, so the heap they report is merely what was in use
    then, new objects and old garbage alike: they are counted as pauses, not as a level."""
    max_mib = None
    if found := _MAX.search(text):
        size = int(found["size"])
        max_mib = size * 1024 if found["unit"] == "G" else size
    after_any: int | None = None
    after_old: int | None = None
    fulls, pauses = 0, 0
    for match in _PAUSE.finditer(text):
        pauses += 1
        kind, after = match["kind"], int(match["after"])
        if kind not in ("Young", "Full"):
            continue
        after_any = after if after_any is None else max(after_any, after)
        if kind == "Full":
            fulls += 1
        if kind == "Full" or "(Mixed)" in match["detail"]:
            after_old = after if after_old is None else max(after_old, after)
    if after_any is None:
        return None
    return Heap(max_mib, after_any, after_old, fulls, pauses)


def table(results: Sequence[StepResult], *, measured: bool = False) -> list[str]:
    """The run as aligned lines: each step's outcome and time, and with `measured`, its peak
    RSS and its driver's heap."""
    head = ["step", "exit", "time"]
    if measured:
        head += ["peak RSS", "heap max", "after GC", "after old GC", "full GCs"]
    rows = [head]
    for r in results:
        row = [r.step.name, str(r.exit_code), _duration(r.seconds)]
        if measured:
            heap = r.heap
            row += [
                _mib(r.max_rss_mib),
                _mib(heap.max_mib if heap else None),
                _mib(heap.peak_after_gc_mib if heap else None),
                _mib(heap.peak_after_old_gc_mib if heap else None),
                "-" if heap is None else str(heap.full_gcs),
            ]
        rows.append(row)
    rows.append(["total", "", _duration(sum(r.seconds for r in results))] + [""] * (len(head) - 3))
    widths = [max(len(row[i]) for row in rows) for i in range(len(head))]
    return [
        "  ".join(
            cell.ljust(w) if i == 0 else cell.rjust(w)
            for i, (cell, w) in enumerate(zip(row, widths, strict=True))
        ).rstrip()
        for row in rows
    ]


def _duration(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.1f} s"
    minutes, rest = divmod(round(seconds), 60)
    return f"{minutes} min {rest:02d} s"


def _mib(value: float | None) -> str:
    return "-" if value is None else f"{value:,.0f} MiB"
