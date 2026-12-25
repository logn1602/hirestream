"""The live tail (ADR-0052): a backfill that holds days back, continued day by day, ends as the
lake a full backfill writes, and every simulated day's ATS rows stay well inside the extract's
overlap. Through Airflow (ADR-0053): a target day holds across tries, a day is heard before it is
recorded, and the last day names the days its late lines arrive on. The ats-db side is in
tests/integration/test_live_tail.py."""

import filecmp
import gzip
import os
import shutil
import signal
import socket
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from hirestream.generator.ats_sink import (
    CHANGES,
    HOUR_MS,
    TIMED,
    AtsDay,
    AtsTracker,
    RequisitionClock,
    Row,
    check_overlap,
    table_rows,
)
from hirestream.generator.calendar import build_calendar
from hirestream.generator.chaos import Delivery
from hirestream.generator.config import GeneratorConfig, load_config
from hirestream.generator.errors import LiveTailError, OverlapError, ReplayMismatchError
from hirestream.generator.live_tail import (
    LOCK_NAME,
    LandedDay,
    exit_on_sigterm,
    run_live_tail,
    the_run,
)
from hirestream.generator.manifest import (
    TableEntry,
    arrival_day,
    read_manifest,
    write_manifest,
)
from hirestream.generator.run import (
    RUNS_DIR,
    hold_back_backfill,
    requisition_clock,
    run_backfill,
)
from hirestream.generator.seeds import SeedPlan
from hirestream.generator.simulation import Simulation
from hirestream.generator.world import build_world
from hirestream.transforms.common.ats import OVERLAP_HOURS

MARGIN_HOURS = 4  # ADR-0052: the worst day stays a few hours inside the extract's overlap


@pytest.fixture(scope="module")
def tiny(base_config_path: Path) -> GeneratorConfig:
    return load_config(base_config_path, "tiny")


def _manifest_path(lake: Path, run_id: str = "r") -> Path:
    return lake / RUNS_DIR / run_id / "manifest.json"


def _tail(cfg: GeneratorConfig, lake: Path, days: int) -> list[LandedDay]:
    landed: list[LandedDay] = []
    run_live_tail(cfg, lake, days, ats_dsn=None, seconds_per_day=0, on_landed=landed.append)
    return landed


def _files(root: Path) -> dict[str, Path]:
    """Every file the generator wrote but the report, which records runtime and memory."""
    return {
        p.relative_to(root).as_posix(): p
        for p in root.rglob("*")
        if p.is_file() and p.name != "generation_report.md"
    }


def test_hold_back_and_live_tail_write_the_full_backfills_lake(
    tiny: GeneratorConfig, tmp_path: Path
) -> None:
    full, held = tmp_path / "full", tmp_path / "held"
    run_backfill(tiny, full, run_id="r")
    backfill = hold_back_backfill(tiny, held, 5, run_id="r")

    # Held back: landed through sim_end - 5; no truth yet; no stream line from a later day.
    landed = date(2025, 3, 26)
    assert backfill.manifest.landed_through == landed and not backfill.manifest.complete
    run_dir = held / RUNS_DIR / "r"
    assert not (run_dir / "ground_truth.json").exists()
    assert not (run_dir / "generation_report.md").exists()
    end_of_landed = datetime(2025, 3, 27, tzinfo=ZoneInfo("UTC")).timestamp()
    parts = list((held / "bronze").rglob("*.jsonl.gz"))
    assert parts and max(p.stat().st_mtime for p in parts) < end_of_landed
    hris_days = sorted(p.parent.name for p in (held / "bronze" / "hris").rglob("*.csv.gz"))
    assert hris_days[-1] == "snapshot_date=2025-03-27"  # the HRIS runs a day ahead

    # Two tails, so the second replays what the first wrote.
    first = _tail(tiny, held, 2)
    assert [d.day for d in first] == [date(2025, 3, 27), date(2025, 3, 28)]
    assert read_manifest(_manifest_path(held)).landed_through == date(2025, 3, 28)
    second = _tail(tiny, held, 3)
    assert [d.day for d in second] == [date(2025, 3, 29), date(2025, 3, 30), date(2025, 3, 31)]
    assert all(d.stream_lines > 0 and d.ats_rows > 0 for d in [*first, *second][:-1])
    assert second[-1].hris_rows is None and second[-1].ats_rows == 0  # only the lag tail is left

    # The same lake as the full backfill: manifest, truth and every file, mtimes included.
    a, b = read_manifest(_manifest_path(full)), read_manifest(_manifest_path(held))
    assert b.complete and a.deterministic_view() == b.deterministic_view()
    fa, fb = _files(full), _files(held)
    assert fa.keys() == fb.keys()
    different = [k for k in fa if k != "_runs/r/manifest.json" and not filecmp.cmp(fa[k], fb[k])]
    assert different == []
    assert all(fa[k].stat().st_mtime_ns == fb[k].stat().st_mtime_ns for k in fa if "/hh=" in k)
    assert not (held / RUNS_DIR / "r" / LOCK_NAME).exists()


def test_the_live_tail_refuses_what_it_cant_continue(
    tiny: GeneratorConfig, base_config_path: Path, tmp_path: Path
) -> None:
    lake = tmp_path / "lake"
    hold_back_backfill(tiny, lake, 3, run_id="r")
    with pytest.raises(LiveTailError, match="1 to 3 days are left to land, not 4"):
        _tail(tiny, lake, 4)
    dev = load_config(base_config_path, "dev")
    with pytest.raises(LiveTailError, match="generated from preset tiny"):
        _tail(dev, lake, 1)

    (lake / RUNS_DIR / "r" / LOCK_NAME).write_text("1\n")
    with pytest.raises(LiveTailError, match="another live tail is running"):
        _tail(tiny, lake, 1)
    (lake / RUNS_DIR / "r" / LOCK_NAME).unlink()

    # A file the replay reproduces with other contents: someone else wrote this lake.
    path = _manifest_path(lake)
    manifest = read_manifest(path)
    tampered = [
        f.model_copy(update={"records": (f.records or 0) + 1}) if i == 7 else f
        for i, f in enumerate(manifest.files)
    ]
    write_manifest(manifest.model_copy(update={"files": tampered}), path.parent)
    with pytest.raises(ReplayMismatchError, match="another config, seed or generator version"):
        _tail(tiny, lake, 1)
    write_manifest(manifest, path.parent)

    # A run that loaded the ats-db continues there: without one, it would fall behind the lake.
    loaded = {"candidates": TableEntry(rows=1, sha256="0" * 64)}
    write_manifest(manifest.model_copy(update={"ats_tables": loaded}), path.parent)
    with pytest.raises(LiveTailError, match="loaded the ats-db"):
        _tail(tiny, lake, 1)
    write_manifest(manifest, path.parent)

    _tail(tiny, lake, 3)
    with pytest.raises(LiveTailError, match="has landed its whole window"):
        _tail(tiny, lake, 1)


def test_the_live_tail_continues_the_lakes_one_run(tiny: GeneratorConfig, tmp_path: Path) -> None:
    with pytest.raises(LiveTailError, match="holds none"):
        the_run(tmp_path)
    hold_back_backfill(tiny, tmp_path, 3, run_id="r")
    shutil.copytree(tmp_path / RUNS_DIR / "r", tmp_path / RUNS_DIR / "s")
    with pytest.raises(LiveTailError, match="holds r, s"):
        _tail(tiny, tmp_path, 1)


@dataclass
class Day:
    day: date
    tracked: AtsDay
    changed: dict[str, list[Row]]  # each table's rows that differ from the day before
    sizes: dict[str, int]  # each table's rows once the day is done


@pytest.fixture(scope="module")
def days(tiny: GeneratorConfig, tmp_path_factory: pytest.TempPathFactory) -> list[Day]:
    """The whole tiny window, day by day, with the tracker's view of each day and the rows that
    really changed, found by comparing every row with the day before."""
    plan = SeedPlan(tiny.meta.seed)
    lake = tmp_path_factory.mktemp("lake")
    sim = Simulation(tiny, plan, build_calendar(tiny), build_world(tiny, plan), lake)
    clock = requisition_clock(tiny, tiny.meta.seed)
    tracker = AtsTracker(sim.ats, sim.candidates, sim.requisitions, clock)
    before = _rows(sim, clock)
    out = []
    while sim.day <= tiny.window.sim_end:
        day = sim.step()
        now = _rows(sim, clock)
        changed = {
            table: [row for key, row in rows.items() if before[table].get(key) != row]
            for table, rows in now.items()
        }
        sizes = {table: len(rows) for table, rows in now.items()}
        out.append(Day(day, tracker.day(), changed, sizes))
        before = now
    return out


def _rows(sim: Simulation, clock: RequisitionClock) -> dict[str, dict[str, Row]]:
    """Every ATS row, per table, by primary key (each row's first column)."""
    snapshot = sim.result().ats_snapshot
    return {
        table: {_key(row): row for row in rows()}
        for table, rows in table_rows(snapshot, clock).items()
    }


def _key(row: Row) -> str:
    return row[0] or ""


def test_the_tracker_finds_every_row_a_day_changes(days: list[Day]) -> None:
    """Applications change only through a stage change, candidates never after their first day,
    and the rest are compared: the tracker's rows are exactly the rows that differ."""
    assert sum(d.tracked.total for d in days) > 10_000
    for d in days:
        for table, rows in d.changed.items():
            assert sorted(d.tracked.rows[table], key=_key) == sorted(rows, key=_key), (d.day, table)
        # What the tail checks a crashed tail's ats-db against: the tables' sizes, before the
        # day and after it.
        assert d.tracked.counts == d.sizes, d.day
    assert all(a.tracked.counts == b.tracked.counts_before for a, b in pairwise(days))
    assert days[-1].sizes[CHANGES] == sum(len(d.tracked.rows[CHANGES]) for d in days)


def test_a_days_ats_rows_stay_well_inside_the_extracts_overlap(days: list[Day]) -> None:
    """ADR-0052: measured over the tiny window, no day's rows may come within a few hours of
    the overlap. The worst is 12.23 h at tiny, 13.42 h at dev and 13.46 h at full."""
    assert OVERLAP_HOURS == 24
    worst = {t: max(d.tracked.lateness_ms.get(t, -(10**12)) for d in days) / HOUR_MS for t in TIMED}
    assert worst["applications"] > 6  # the day's span: a later day's rows really can be late
    assert max(worst.values()) <= OVERLAP_HOURS - MARGIN_HOURS, worst


@pytest.mark.parametrize("preset", ["tiny", "dev", "full"])
def test_the_locations_keep_a_days_lateness_inside_the_overlap(
    base_config_path: Path, preset: str
) -> None:
    """Every preset: a simulated day's rows fall within that day in each location's own time,
    give or take a session past midnight, so a later day's rows can be late by at most the
    spread of the locations' UTC offsets (13.5 h: Bengaluru +5:30, Seattle -8:00). With an hour
    for sessions, it must stay a few hours inside the overlap. Adding a location further east
    or west would fail here before the live tail's guard refuses a day."""
    cfg = load_config(base_config_path, preset)
    zones = {ZoneInfo(loc.tz) for loc in cfg.org_model.locations}
    worst = 0.0
    day = cfg.window.sim_start
    while day <= cfg.window.sim_end:
        noon = datetime(day.year, day.month, day.day, 12)
        offsets = [noon.replace(tzinfo=z).utcoffset() or timedelta() for z in zones]
        worst = max(worst, (max(offsets) - min(offsets)).total_seconds() / 3600)
        day += timedelta(days=7)
    assert worst + 1 <= OVERLAP_HOURS - MARGIN_HOURS, worst


def test_the_guard_refuses_a_day_the_extract_could_skip() -> None:
    def day(late_hours: float) -> AtsDay:
        late = {"applications": int(late_hours * HOUR_MS)}
        return AtsDay({}, late, {}, {})

    check_overlap(day(23.99), 24)
    with pytest.raises(OverlapError, match=r"applications is 24\.0 h older"):
        check_overlap(day(24), 24)  # equal is lost: the extract keeps updated_at > wm - 24 h


def test_the_live_tail_lands_one_day_every_so_often(tiny: GeneratorConfig, tmp_path: Path) -> None:
    hold_back_backfill(tiny, tmp_path, 4, run_id="r")
    now = [0.0]
    slept: list[float] = []

    def clock() -> float:
        now[0] += 1.0  # every call: a second passes
        return now[0]

    run_live_tail(
        tiny, tmp_path, 3, ats_dsn=None, seconds_per_day=60, sleep=slept.append, clock=clock
    )
    assert len(slept) == 2 and all(50 < s < 60 for s in slept)  # none after the last day
    assert read_manifest(_manifest_path(tmp_path)).landed_through == date(2025, 3, 30)


def test_sigterm_ends_the_tail_as_ctrl_c_does() -> None:
    """Airflow stops a task with SIGTERM: the tail exits through its `with` blocks, so the lock
    file goes and an open transaction rolls back, instead of dying where it stands."""
    before = signal.getsignal(signal.SIGTERM)
    with exit_on_sigterm():
        handler = signal.getsignal(signal.SIGTERM)
        assert callable(handler)
        with pytest.raises(SystemExit) as stopped:
            handler(signal.SIGTERM, None)
        assert stopped.value.code == 143
    assert signal.getsignal(signal.SIGTERM) is before


def _through(
    cfg: GeneratorConfig, lake: Path, day: date, heard: list[LandedDay]
) -> list[LandedDay]:
    found = run_live_tail(
        cfg, lake, through=day, ats_dsn=None, seconds_per_day=0, on_landed=heard.append
    )
    return found.landed


def test_a_tail_lands_through_a_day_and_a_second_try_lands_nothing(
    tiny: GeneratorConfig, tmp_path: Path
) -> None:
    """ADR-0053: Airflow retries a task with the same arguments, so the tail takes the day to
    land through, the run's logical date, and a try after the first finds nothing to land."""
    hold_back_backfill(tiny, tmp_path, 4, run_id="r")
    heard: list[LandedDay] = []
    assert [d.day for d in _through(tiny, tmp_path, date(2025, 3, 29), heard)] == [
        date(2025, 3, 28), date(2025, 3, 29)
    ]  # fmt: skip
    again = run_live_tail(
        tiny, tmp_path, through=date(2025, 3, 29), ats_dsn=None, seconds_per_day=0
    )
    assert (again.landed, again.landed_through, again.replay_s) == ([], date(2025, 3, 29), 0.0)
    assert not again.complete
    past_the_end = r"window ends on 2025-03-31: .* not through 2025-04-01"
    with pytest.raises(LiveTailError, match=past_the_end):
        _through(tiny, tmp_path, date(2025, 4, 1), heard)
    with pytest.raises(ValueError, match="not both"):
        run_live_tail(tiny, tmp_path, 1, through=date(2025, 3, 30), ats_dsn=None, seconds_per_day=0)
    with pytest.raises(ValueError, match="not both"):
        run_live_tail(tiny, tmp_path, ats_dsn=None, seconds_per_day=0)
    assert len(heard) == 2


def test_a_day_is_heard_before_it_is_recorded_and_again_after_a_stop(
    tiny: GeneratorConfig, tmp_path: Path
) -> None:
    """The tail triggers a day's run before the manifest records the day, so a tail that stops
    in between lands the day again and triggers it again: no landed day goes without a run."""
    full, lake = tmp_path / "full", tmp_path / "held"
    run_backfill(tiny, full, run_id="r")
    hold_back_backfill(tiny, lake, 2, run_id="r")
    path = _manifest_path(lake)
    recorded: list[tuple[date, date]] = []

    def airflow_down_on_the_last(day: LandedDay) -> None:
        recorded.append((day.day, read_manifest(path).last_landed))
        if day.day == date(2025, 3, 31):
            raise RuntimeError("Airflow is down")

    with pytest.raises(RuntimeError, match="Airflow is down"):
        run_live_tail(
            tiny, lake, through=date(2025, 3, 31), ats_dsn=None, seconds_per_day=0,
            on_landed=airflow_down_on_the_last,
        )  # fmt: skip
    assert recorded == [
        (date(2025, 3, 30), date(2025, 3, 29)), (date(2025, 3, 31), date(2025, 3, 30))
    ]  # fmt: skip
    assert read_manifest(path).last_landed == date(2025, 3, 30)
    assert not (path.parent / "ground_truth.json").exists()
    assert not (path.parent / LOCK_NAME).exists()

    heard: list[LandedDay] = []
    assert [d.day for d in _through(tiny, lake, date(2025, 3, 31), heard)] == [date(2025, 3, 31)]
    a, b = read_manifest(_manifest_path(full)), read_manifest(path)
    assert b.complete and a.deterministic_view() == b.deterministic_view()


class Wire:
    """A transport (ADR-0065): keeps the lines it gets, and says they arrived at `ARRIVED`,
    unless it is `down`."""

    ARRIVED = datetime(2026, 12, 27, 15, 42, tzinfo=UTC)

    def __init__(self, down: bool = False) -> None:
        self.down = down
        self.lines: list[bytes] = []

    def write(self, deliveries: Sequence[Delivery]) -> None:
        self.lines += [d.line for d in deliveries]

    def close(self) -> None:
        pass

    def settle(self) -> datetime:
        if self.down:
            raise RuntimeError("nothing arrived")
        return self.ARRIVED


def test_a_transport_gets_each_landed_line_and_the_day_waits_for_it(
    tiny: GeneratorConfig, tmp_path: Path
) -> None:
    full, lake = tmp_path / "full", tmp_path / "held"
    run_backfill(tiny, full, run_id="r")
    hold_back_backfill(tiny, lake, 2, run_id="r")
    path, before = _manifest_path(lake), set(_files(lake))

    def land(wire: Wire) -> list[LandedDay]:
        found = run_live_tail(tiny, lake, 1, ats_dsn=None, seconds_per_day=0, transport=wire)
        return found.landed

    stopped = Wire(down=True)
    with pytest.raises(RuntimeError, match="nothing arrived"):
        land(stopped)
    assert read_manifest(path).last_landed == date(2025, 3, 29)  # not landed, so sent again:

    wires = Wire(), Wire()
    days = [day for wire in wires for day in land(wire)]
    assert wires[0].lines == stopped.lines
    assert [len(w.lines) for w in wires] == [d.stream_lines for d in days]
    assert [d.arrived_by for d in days] == [Wire.ARRIVED] * 2
    files = _files(lake)
    written = [files[k] for k in files if "/hh=" in k and k not in before]
    in_files = [line for f in written for line in gzip.decompress(f.read_bytes()).splitlines()]
    assert sorted(in_files) == sorted([*wires[0].lines, *wires[1].lines])

    # The lake is still the one a full backfill writes; the manifest says how the days arrived.
    a, b = read_manifest(_manifest_path(full)), read_manifest(path)
    assert b.arrived_by == {date(2025, 3, 30): Wire.ARRIVED, date(2025, 3, 31): Wire.ARRIVED}
    assert a.deterministic_view() == b.model_copy(update={"arrived_by": {}}).deterministic_view()


def test_the_last_day_names_every_day_its_late_lines_arrive_on(
    tiny: GeneratorConfig, tmp_path: Path
) -> None:
    """A day's lines arrive on that day, but the window's last day writes the lag tail too: the
    lines that arrive in the days after the window. A daily run for each sees every line, as the
    ground truth's job board count needs (ADR-0053)."""
    hold_back_backfill(tiny, tmp_path, 2, run_id="r")
    before, last = _tail(tiny, tmp_path, 2)
    assert before.arrival_days == (date(2025, 3, 30),)
    parts = [p.relative_to(tmp_path).as_posix() for p in (tmp_path / "bronze").rglob("*.jsonl.gz")]
    latest = max(arrival_day(p) for p in parts)
    assert latest > tiny.window.sim_end
    assert last.arrival_days[0] == tiny.window.sim_end and last.arrival_days[-1] == latest
    assert all((b - a).days == 1 for a, b in pairwise(last.arrival_days))


def _ended_pid() -> int:
    done = subprocess.run(
        [sys.executable, "-c", "import os; print(os.getpid())"], capture_output=True, check=True
    )
    return int(done.stdout)


def test_a_lock_left_by_a_killed_tail_on_this_host_is_taken_over(
    tiny: GeneratorConfig, tmp_path: Path
) -> None:
    """ADR-0053: a tail killed outright (an OOM kill, a restarted container) leaves its lock, and
    Airflow's retry runs on the same host: its process is gone, so the lock is taken over. A
    live process's lock, or another host's, which can't be judged from here, is refused."""
    hold_back_backfill(tiny, tmp_path, 3, run_id="r")
    lock = tmp_path / RUNS_DIR / "r" / LOCK_NAME
    host = socket.gethostname()
    lock.write_text(f"{_ended_pid()} {host}\n")
    assert [d.day for d in _tail(tiny, tmp_path, 1)] == [date(2025, 3, 29)]
    assert not lock.exists()

    lock.write_text(f"{os.getpid()} {host}\n")
    with pytest.raises(LiveTailError, match=rf"held by process {os.getpid()} on {host}"):
        _tail(tiny, tmp_path, 1)
    lock.write_text(f"{_ended_pid()} a-recreated-container\n")
    with pytest.raises(LiveTailError, match="on a-recreated-container: another live tail"):
        _tail(tiny, tmp_path, 1)
    assert read_manifest(_manifest_path(tmp_path)).last_landed == date(2025, 3, 29)
