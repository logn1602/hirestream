import csv
import gzip
import hashlib
import io
import math
import os
from collections import Counter
from collections.abc import Callable, Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml

from hirestream.generator.calendar import build_calendar
from hirestream.generator.config import GeneratorConfig, load_config
from hirestream.generator.hris import COLUMNS, HrisExport, _csv_line, _write_gzip, snapshot_path
from hirestream.generator.seeds import SeedPlan
from hirestream.generator.simulation import SimulationResult, simulate
from hirestream.generator.workforce import Workforce, WorkforceEvent
from hirestream.generator.world import Employee, build_world

WriteConfig = Callable[[dict[str, Any]], Path]
Rows = dict[str, list[str]]  # employee_id -> row
ONE = timedelta(days=1)


def _simulate(cfg: GeneratorConfig, lake: Path, incidents: Sequence[str] = ()) -> SimulationResult:
    plan = SeedPlan(1602)
    return simulate(cfg, plan, build_calendar(cfg, incidents), build_world(cfg, plan), lake)


def _read(lake: Path, day: date) -> tuple[list[str], list[list[str]]]:
    with gzip.open(snapshot_path(lake, day), "rt", encoding="utf-8", newline="") as fh:
        header, *rows = list(csv.reader(fh))
    return header, rows


def _by_id(lake: Path, day: date) -> Rows:
    return {row[1]: row for row in _read(lake, day)[1]}


def quiet(raw: dict[str, Any]) -> dict[str, Any]:
    """HRIS output doesn't depend on the job board, so skip generating its traffic here."""
    raw["jobboard"]["external"]["base_daily_views_per_open_req"] = 0.001
    raw["jobboard"]["internal"]["p_employee_browses_per_day"] = 0.0
    return raw


@pytest.fixture(scope="module")
def tiny(
    tmp_path_factory: pytest.TempPathFactory, base_config_path: Path
) -> tuple[GeneratorConfig, Path, SimulationResult]:
    path = tmp_path_factory.mktemp("cfg") / "config.yaml"
    path.write_text(yaml.safe_dump(quiet(yaml.safe_load(base_config_path.read_text()))))
    cfg = load_config(path, "tiny")
    lake = tmp_path_factory.mktemp("lake")
    return cfg, lake, _simulate(cfg, lake)


def _days(cfg: GeneratorConfig) -> list[date]:
    n = cfg.window.n_days
    return [cfg.window.sim_start + timedelta(days=i) for i in range(n)]


def test_one_file_per_day_except_the_missing_one(
    tiny: tuple[GeneratorConfig, Path, SimulationResult],
) -> None:
    cfg, lake, result = tiny
    missing = build_calendar(cfg)["chaos.hris.missing_snapshot.0"].start
    expected = [d for d in _days(cfg) if d != missing]
    assert [e.path for e in result.files] == [
        snapshot_path(lake, d).relative_to(lake).as_posix() for d in expected
    ]
    assert not snapshot_path(lake, missing).exists()
    assert result.hris_truth.missing_days == [missing]  # the ground truth's record of it
    for entry in result.files:
        data = (lake / entry.path).read_bytes()
        assert entry.sha256 == hashlib.sha256(data).hexdigest() and entry.bytes == len(data)
        assert entry.records == gzip.decompress(data).count(b"\n") - 1


def test_header_format_and_rename_day(tiny: tuple[GeneratorConfig, Path, SimulationResult]) -> None:
    cfg, lake, result = tiny
    rename = build_calendar(cfg)["chaos.hris.column_rename"].start
    assert result.hris_truth.renamed_days == [rename]
    late = result.hris_truth
    assert 0 < late.late_exports <= late.deferred_changes  # some were overtaken by a newer change
    assert _read(lake, cfg.window.sim_start)[0] == list(COLUMNS)
    assert _read(lake, rename)[0] == [("mgr_id" if c == "manager_id" else c) for c in COLUMNS]
    raw = snapshot_path(lake, cfg.window.sim_start).read_bytes()
    assert raw[4:8] == b"\x00\x00\x00\x00"  # gzip mtime 0
    assert raw[3] & 0x08 == 0  # no embedded file name
    text = gzip.decompress(raw).decode("utf-8")
    assert "\r" not in text and text.endswith("\n")


def test_first_snapshot_matches_the_initial_world(
    tiny: tuple[GeneratorConfig, Path, SimulationResult], base_config_path: Path
) -> None:
    cfg, lake, result = tiny
    world = build_world(cfg, SeedPlan(1602))
    first_day = cfg.window.sim_start
    changed_on_day_one = {e.employee_id for e in result.events if e.day == first_day}
    rows = _by_id(lake, first_day)
    assert list(rows) == [e.employee_id for e in world.employees]
    for emp in world.employees:
        if emp.employee_id in changed_on_day_one:
            continue
        row = rows[emp.employee_id]
        assert row[0] == first_day.isoformat()
        assert row[2:6] == [
            emp.first_name,
            emp.last_name,
            emp.work_email,
            emp.hire_date.isoformat(),
        ]
        assert row[10] == (emp.manager_id or "") and row[14] == emp.job_effective_date.isoformat()


def test_exactly_one_duplicate_on_the_duplicate_day(
    tiny: tuple[GeneratorConfig, Path, SimulationResult],
) -> None:
    cfg, lake, result = tiny
    duplicate_day = build_calendar(cfg)["chaos.hris.duplicate_row"].start
    counts = Counter(tuple(r) for r in _read(lake, duplicate_day)[1])
    assert sorted(counts.values())[-2:] == [1, 2]
    assert sum(v == 2 for v in counts.values()) == 1
    doubled = next(row for row, n in counts.items() if n == 2)
    assert result.hris_truth.duplicate == (duplicate_day, doubled[1])  # (day, employee_id)
    other = duplicate_day - timedelta(days=1)
    assert max(Counter(tuple(r) for r in _read(lake, other)[1]).values()) == 1


def test_no_row_is_effective_after_its_snapshot(
    tiny: tuple[GeneratorConfig, Path, SimulationResult],
) -> None:
    _, lake, result = tiny
    for entry in result.files:
        for row in _read(lake, date.fromisoformat(entry.path.split("=")[1][:10]))[1]:
            assert row[14] <= row[0]


def _single_change(
    result: SimulationResult, cfg: GeneratorConfig, gap: int
) -> list[tuple[str, date]]:
    """Employees changed exactly once, early enough that the next `gap` days are in the window."""
    per_emp = Counter(e.employee_id for e in result.events)
    missing = build_calendar(cfg)["chaos.hris.missing_snapshot.0"].start
    return [
        (e.employee_id, e.day)
        for e in result.events
        if per_emp[e.employee_id] == 1
        and e.day + timedelta(days=gap) <= cfg.window.sim_end
        and not (e.day <= missing <= e.day + timedelta(days=gap))
    ]


def test_late_exports_carry_their_true_date(
    raw_config: dict[str, Any], write_config: WriteConfig, tmp_path: Path
) -> None:
    raw_config["chaos"]["hris"].update(retro_effective_share=1.0, retro_effective_days=[3, 3])
    cfg = load_config(write_config(quiet(raw_config)), "tiny")
    result = _simulate(cfg, tmp_path)
    cases = _single_change(result, cfg, 3)
    assert len(cases) > 10
    for emp_id, day in cases:
        before = _by_id(tmp_path, day + timedelta(days=2)).get(emp_id)
        after = _by_id(tmp_path, day + timedelta(days=3))[emp_id]
        assert before is not None and before[14] < day.isoformat()  # still the old row
        assert after[14] == day.isoformat()  # appears late, with its true effective date


def test_changes_held_back_past_the_end_are_the_ones_no_file_shows(
    raw_config: dict[str, Any], write_config: WriteConfig, tmp_path: Path
) -> None:
    raw_config["chaos"]["hris"].update(retro_effective_share=1.0, retro_effective_days=[5, 5])
    cfg = load_config(write_config(quiet(raw_config)), "tiny")
    result = _simulate(cfg, tmp_path)
    shown: dict[str, str] = {}  # the latest job_effective_date any file shows for an employee
    for entry in result.files:
        for row in _read(tmp_path, date.fromisoformat(entry.path.split("=")[1][:10]))[1]:
            shown[row[1]] = max(shown.get(row[1], ""), row[14])
    never = sorted(
        (e.day, e.employee_id, e.kind)
        for e in result.events
        if shown.get(e.employee_id, "") < e.day.isoformat()
    )
    assert never  # five days late: the last days' changes come due after sim_end
    assert result.hris_truth.unexported == never
    assert min(day for day, _, _ in never) >= cfg.window.sim_end - timedelta(days=4)


def test_changes_appear_the_same_day_when_nothing_is_late(
    raw_config: dict[str, Any], write_config: WriteConfig, tmp_path: Path
) -> None:
    raw_config["chaos"]["hris"]["retro_effective_share"] = 0.0
    cfg = load_config(write_config(quiet(raw_config)), "tiny")
    result = _simulate(cfg, tmp_path)
    cases = _single_change(result, cfg, 0)
    assert len(cases) > 10
    for emp_id, day in cases:
        assert _by_id(tmp_path, day)[emp_id][14] == day.isoformat()


def test_terminated_rows_stay_for_the_retention_window(
    raw_config: dict[str, Any], write_config: WriteConfig, tmp_path: Path
) -> None:
    raw_config["chaos"]["hris"]["retro_effective_share"] = 0.0
    raw_config["workforce"].update(terminated_retention_days=5, attrition_annual=1.0)
    cfg = load_config(write_config(quiet(raw_config)), "tiny")
    result = _simulate(cfg, tmp_path)
    written = {date.fromisoformat(e.path.split("=")[1][:10]) for e in result.files}
    checked = 0
    for event in (e for e in result.events if e.kind == "termination"):
        window = [event.day + timedelta(days=k) for k in range(6)]
        if window[-1] > cfg.window.sim_end:
            continue
        rows = [_by_id(tmp_path, d).get(event.employee_id) for d in window[:5] if d in written]
        assert rows and all(row is not None and row[12] == "terminated" for row in rows)
        if window[5] in written:
            assert event.employee_id not in _by_id(tmp_path, window[5])
        checked += 1
    assert checked > 10


def test_partial_file_incident_truncates_one_day(
    tiny: tuple[GeneratorConfig, Path, SimulationResult], tmp_path: Path
) -> None:
    cfg, _, result = tiny
    partial = _simulate(cfg, tmp_path, incidents=["hris_partial_file"])
    day = build_calendar(cfg, ["hris_partial_file"])["incidents.hris_partial_file"].start
    full = {e.path: e for e in result.files}
    for entry in partial.files:
        if entry.path == snapshot_path(tmp_path, day).relative_to(tmp_path).as_posix():
            complete = full[entry.path].records
            assert complete is not None and entry.records == math.floor(complete * 0.6)
            assert partial.hris_truth.partial == (day, entry.records, complete - entry.records)
        else:
            assert entry.sha256 == full[entry.path].sha256


def test_same_seed_writes_identical_bytes(
    tiny: tuple[GeneratorConfig, Path, SimulationResult], tmp_path: Path
) -> None:
    cfg, _, result = tiny
    again = _simulate(cfg, tmp_path)
    assert [(e.path, e.sha256) for e in again.files] == [(e.path, e.sha256) for e in result.files]


def test_hris_chaos_never_moves_the_workforce(
    raw_config: dict[str, Any], write_config: WriteConfig, tmp_path: Path,
    tiny: tuple[GeneratorConfig, Path, SimulationResult],
) -> None:  # fmt: skip
    raw_config["chaos"]["hris"]["retro_effective_share"] = 1.0
    changed = _simulate(load_config(write_config(quiet(raw_config)), "tiny"), tmp_path)
    assert changed.events == tiny[2].events
    assert [e.sha256 for e in changed.files] != [e.sha256 for e in tiny[2].files]


def test_csv_quotes_awkward_names() -> None:
    emp = Employee(
        employee_id="E000001",
        first_name='Jo "JJ"',
        last_name="Smith, Jr",
        work_email="jo@halcyon.example",
        hire_date=date(2020, 1, 1),
        org="Commerce",
        team="Payments Platform",
        role_family="design",
        job_level="L4",
        manager_id=None,
        location_city="Seattle",
        employment_status="active",
        termination_date=None,
        job_effective_date=date(2020, 1, 1),
        ats_candidate_id=None,
    )
    parsed = next(csv.reader(io.StringIO(_csv_line(emp))))
    assert parsed[1:3] == ['Jo "JJ"', "Smith, Jr"] and parsed[9] == "" and parsed[14] == ""


def test_failed_write_leaves_no_partial_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def boom(src: str, dst: str) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(os, "replace", boom)
    target = snapshot_path(tmp_path, date(2025, 1, 1))
    with pytest.raises(OSError, match="disk full"):
        _write_gzip(target, b"x\n")
    assert list(target.parent.iterdir()) == []


def test_hires_are_never_exported_late(
    raw_config: dict[str, Any], write_config: WriteConfig, tmp_path: Path
) -> None:
    raw_config["chaos"]["hris"]["retro_effective_share"] = 1.0  # every other change is late
    cfg = load_config(write_config(quiet(raw_config)), "tiny")
    plan = SeedPlan(1602)
    wf = Workforce(build_world(cfg, plan), cfg, plan.rng("workforce"), date(2030, 1, 1))
    hris = HrisExport(cfg, build_calendar(cfg), tmp_path, plan.rng("hris_chaos"), wf)
    day = cfg.window.sim_start
    team = next(t for t in wf.world.teams if not t.is_leadership)
    events = wf.step(day)
    emp = wf.hire(
        day, first_name="Ana", last_name="Lopez", team=team.name, role_family="design",
        job_level="L4", location_city="Austin", manager_id=None, ats_candidate_id="C00000001",
    )  # fmt: skip
    hris.publish(day, [*events, wf.events[-1]])  # today's changes plus the hire
    rows = _by_id(tmp_path, day)
    assert rows[emp.employee_id][5] == day.isoformat()  # hire_date
    assert rows[emp.employee_id][15] == "C00000001"  # ats_candidate_id
    assert list(rows)[-1] == emp.employee_id  # rows stay in id order


# ------------------------------------------------------------------ what a snapshot may not show


def _export(
    raw: dict[str, Any], write_config: WriteConfig, lake: Path, share: float
) -> tuple[GeneratorConfig, dict[str, Any], HrisExport]:
    raw["chaos"]["hris"].update(retro_effective_share=share, retro_effective_days=[3, 3])
    cfg = load_config(write_config(quiet(raw)), "tiny")
    plan = SeedPlan(1602)
    cal = build_calendar(cfg, ["hris_partial_file"])
    wf = Workforce(build_world(cfg, plan), cfg, plan.rng("workforce"), cal["workforce.reorg"].start)
    return cfg, cal, HrisExport(cfg, cal, lake, plan.rng("hris_chaos"), wf)


def _replay(export: HrisExport, start: date, end: date, plan: dict[date, list[Any]]) -> None:
    """Publish each day from `start` to `end`: `plan` holds (employee, kind) changes by day."""
    day = start
    while day <= end:
        events = [WorkforceEvent(day, emp, kind, "hazard") for emp, kind in plan.get(day, [])]
        export.publish(day, events)
        day += timedelta(days=1)
    export.finish()


def test_changes_without_a_transition_of_their_own_are_listed(
    raw_config: dict[str, Any], write_config: WriteConfig, tmp_path: Path
) -> None:
    """ADR-0041: each transfer or promotion that reaches a file with another change of its
    employee, or in the employee's first file, is listed with why and the day gold dates it."""
    cfg, cal, export = _export(raw_config, write_config, tmp_path, share=0.0)
    ids = [e.employee_id for e in export._workforce.world.employees]
    start = cfg.window.sim_start
    missing = cal["chaos.hris.missing_snapshot.0"].start
    partial = cal["incidents.hris_partial_file"].start  # an incident, here enabled
    one, two, three = (start + timedelta(days=n) for n in (1, 2, 3))
    assert len({start, one, two, three, missing, missing + ONE, partial, partial + ONE}) == 8
    _replay(
        export,
        start,
        partial + ONE,
        {
            start: [(ids[0], "promotion")],  # the first file already shows it
            one: [(ids[1], "promotion"), (ids[1], "leave_end")],  # one transition, two changes
            two: [(ids[2], "promotion"), (ids[5], "transfer"), (ids[5], "transfer")],
            three: [(ids[4], "transfer"), (ids[4], "promotion")],  # both listed
            missing: [(ids[3], "promotion")],  # no file that day: the next one has both
            missing + ONE: [(ids[3], "manager_change")],
            partial: [(ids[-1], "promotion")],  # the partial file cuts the last rows
            partial + ONE: [(ids[-1], "manager_change")],
        },
    )
    # ids[2]'s promotion is alone, so gold shows it. ids[5]'s two transfers in a day are a defect
    # (ADR-0040), never listed, so the check fails on them.
    assert export.truth.may_not_show == [
        (start, ids[0], "promotion", "first_snapshot", None),
        (one, ids[1], "promotion", "same_day", one),
        (three, ids[4], "promotion", "same_day", three),
        (three, ids[4], "transfer", "same_day", three),
        (missing, ids[3], "promotion", "missing_snapshot", missing + ONE),
        (partial, ids[-1], "promotion", "missing_snapshot", partial + ONE),
    ]


def test_a_late_export_merged_with_a_newer_change_is_listed(
    raw_config: dict[str, Any], write_config: WriteConfig, tmp_path: Path
) -> None:
    cfg, _, export = _export(raw_config, write_config, tmp_path, share=1.0)  # all late, 3 days
    ids = [e.employee_id for e in export._workforce.world.employees]
    day = cfg.window.sim_start + timedelta(days=5)
    _replay(
        export,
        cfg.window.sim_start,
        day + timedelta(days=10),
        {
            day: [(ids[0], "promotion"), (ids[1], "promotion")],
            day + ONE: [(ids[0], "manager_change")],  # exports the held promotion with it
        },  # ids[1]'s goes out alone three days late, with its true date: gold shows it
    )
    assert export.truth.may_not_show == [(day, ids[0], "promotion", "late_export", day + ONE)]


def test_a_change_no_later_file_shows_is_listed(
    raw_config: dict[str, Any], write_config: WriteConfig, tmp_path: Path
) -> None:
    cfg, cal, export = _export(raw_config, write_config, tmp_path, share=0.0)
    emp = export._workforce.world.employees[0].employee_id
    missing = cal["chaos.hris.missing_snapshot.0"].start  # the run ends on a day without a file
    _replay(export, cfg.window.sim_start, missing, {missing: [(emp, "promotion")]})
    assert export.truth.may_not_show == [(missing, emp, "promotion", "no_snapshot", None)]


def test_the_listed_changes_are_the_ones_the_files_merge(
    raw_config: dict[str, Any], write_config: WriteConfig, tmp_path: Path
) -> None:
    """The files alone, read the way gold reads them, give the same list: each change first
    shows in the first file whose row is effective on or after its day."""
    raw_config["chaos"]["hris"].update(retro_effective_share=0.6, retro_effective_days=[5, 15])
    raw_config["workforce"].update(promotion_annual=1.0, manager_change_annual=1.0)
    cfg = load_config(write_config(quiet(raw_config)), "tiny")
    result = _simulate(cfg, tmp_path)
    rows: dict[str, list[tuple[date, str]]] = {}  # employee -> (file day, job_effective_date)
    for entry in sorted(result.files, key=lambda f: f.path):
        day = date.fromisoformat(entry.path.split("=")[1][:10])
        for row in _read(tmp_path, day)[1]:
            rows.setdefault(row[1], []).append((day, row[14]))
    shown: dict[tuple[str, date], list[Any]] = {}  # (employee, file) -> the changes it first shows
    unshown = []
    for e in result.events:
        after = [(f, j) for f, j in rows.get(e.employee_id, []) if j >= e.day.isoformat()]
        first = after[0] if after else None
        if first is None:
            unshown.append(e)
        else:
            shown.setdefault((e.employee_id, first[0]), []).append((e, first[1]))
    expected = []
    for (emp, file_day), changes in shown.items():
        first_file = rows[emp][0][0] == file_day
        for e, effective in changes:
            if e.kind in ("transfer", "promotion") and (first_file or len(changes) > 1):
                on = None if first_file else date.fromisoformat(effective)
                expected.append((e.day, emp, e.kind, on))
    held = set(result.hris_truth.unexported)
    expected += [
        (e.day, e.employee_id, e.kind, None)
        for e in unshown
        if e.kind in ("transfer", "promotion") and (e.day, e.employee_id, e.kind) not in held
    ]
    listed = result.hris_truth.may_not_show
    assert sorted(expected) == [(d, emp, kind, on) for d, emp, kind, _, on in listed]
    assert Counter(reason for *_, reason, _ in listed)["late_export"] > 0
