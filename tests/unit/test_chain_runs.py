"""The daily chain's run register (ADR-0054): which runs may still write, on plain files. The
integration test (tests/integration/test_rerun_refused.py) refuses T3.6's rerun on a real lake."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from hirestream import chain_runs
from hirestream.chain_runs import (
    Admission,
    ChainRun,
    LocalRegister,
    RefusedAlert,
    RefusedError,
    RegisterError,
)

D1, D2, D3 = date(2025, 3, 23), date(2025, 3, 24), date(2025, 3, 25)
T0 = datetime(2026, 12, 6, 4, 0, tzinfo=UTC)


@pytest.fixture
def lake(tmp_path: Path) -> Path:
    """A lake holding one generator run, g1."""
    root = tmp_path / "lake"
    (root / "_runs" / "g1").mkdir(parents=True)
    (root / "_runs" / "g1" / "manifest.json").write_text("{}")
    return root


def admit(lake: Path, run_id: str, day: date, minute: int = 0) -> Admission:
    when = T0 + timedelta(minutes=minute)
    return chain_runs.admit(LocalRegister(lake), run_id, day, "incremental", now=when)


def files(lake: Path) -> dict[str, str]:
    return {p.relative_to(lake).as_posix(): p.read_text() for p in lake.rglob("*") if p.is_file()}


def test_a_new_run_is_registered_once(lake: Path) -> None:
    first = admit(lake, "r1", D1)
    assert first.registered and first.runs == 1 and first.generator_run == "g1"
    assert first.line() == "run register: r1 for 2025-03-23, registered (1 on generator run g1)"
    record = lake / "state" / "chain_runs" / "g1" / "r1.json"
    assert json.loads(record.read_text()) == {
        "run_id": "r1",
        "day": "2025-03-23",
        "mode": "incremental",
        "registered_at": "2026-12-06T04:00:00+00:00",
    }
    before = files(lake)
    again = admit(lake, "r1", D1, minute=1)  # a retry, or a clear of the latest run
    assert not again.registered and again.run == first.run
    assert again.line() == "run register: r1 for 2025-03-23, the latest run (1 on generator run g1)"
    assert files(lake) == before


def test_runs_go_on_day_after_day_and_again_on_the_latest_day(lake: Path) -> None:
    for minute, (run_id, day) in enumerate([("r1", D1), ("r2", D2), ("r2b", D2), ("r3", D3)]):
        assert admit(lake, run_id, day, minute).registered
    found = LocalRegister(lake).runs("g1")
    assert [(r.run_id, r.day) for r in found] == [("r1", D1), ("r2", D2), ("r2b", D2), ("r3", D3)]


def test_a_rerun_behind_a_later_run_is_refused_and_writes_nothing(lake: Path) -> None:
    admit(lake, "r1", D1)
    admit(lake, "r2", D2, minute=1)
    before = files(lake)
    with pytest.raises(RefusedError) as refused:
        admit(lake, "r1", D1, minute=2)  # T3.6's whole-run clear of an earlier day
    assert str(refused.value) == (
        "run r1 (2025-03-23) isn't the latest run: r2 (2025-03-24) started after it, and a rerun "
        "would write over what a later run published (ADR-0054)"
    )
    assert files(lake) == before


def test_the_latest_days_first_run_is_refused_once_the_day_ran_again(lake: Path) -> None:
    """The same day under a new run id rebuilds ATS silver too, so clearing the day's first run
    after it would take T3.6's path just the same."""
    admit(lake, "r2", D2)
    admit(lake, "r2b", D2, minute=1)
    admit(lake, "r2c", D2, minute=2)
    with pytest.raises(RefusedError, match=r"isn't the latest run: r2c .* \(2 runs since\)"):
        admit(lake, "r2", D2, minute=3)
    assert not admit(lake, "r2c", D2, minute=4).registered


def test_a_new_run_for_an_earlier_day_is_refused(lake: Path) -> None:
    admit(lake, "r2", D2)
    admit(lake, "r2b", D2, minute=1)
    with pytest.raises(RefusedError) as refused:
        admit(lake, "r1", D1, minute=2)
    assert str(refused.value) == (
        "2025-03-23 is before 2025-03-24, which r2b ran: a run for an earlier day would publish "
        "older data over newer (ADR-0054)"
    )
    assert sorted(files(lake)) == [
        "_runs/g1/manifest.json",
        "state/chain_runs/g1/r2.json",
        "state/chain_runs/g1/r2b.json",
    ]


def test_a_run_id_names_one_day(lake: Path) -> None:
    admit(lake, "r1", D1)
    with pytest.raises(RefusedError, match="run r1 is 2025-03-23's, not 2025-03-24's"):
        admit(lake, "r1", D2, minute=1)


def test_verify_checks_without_registering(lake: Path) -> None:
    chain_runs.verify(LocalRegister(lake), "r1", D1)
    assert sorted(files(lake)) == ["_runs/g1/manifest.json"]
    admit(lake, "r1", D1)
    admit(lake, "r2", D2, minute=1)
    with pytest.raises(RefusedError, match="isn't the latest run"):
        chain_runs.verify(LocalRegister(lake), "r1", D1)
    with pytest.raises(RefusedError, match="is before"):
        chain_runs.verify(LocalRegister(lake), "r0", D1)


def test_each_generator_run_keeps_a_register_of_its_own(lake: Path) -> None:
    """`generate backfill --overwrite` keeps state/, so a regenerated lake must not inherit the
    runs of the generator run it replaced."""
    old = lake / "state" / "chain_runs" / "g0"
    old.mkdir(parents=True)
    run = ChainRun("old", date(2025, 12, 31), "bulk", T0)
    (old / "old.json").write_text(json.dumps(run.to_json()))
    assert admit(lake, "r1", D1).runs == 1


def test_a_sibling_step_that_registers_first_keeps_its_record(
    lake: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two steps of one run, admitted at once: the second finds the first's record in place."""
    original = LocalRegister.runs
    sibling = ChainRun("r1", D1, "incremental", T0 - timedelta(seconds=1))
    calls = []

    def first_read_misses_the_sibling(self: LocalRegister, generator: str) -> list[ChainRun]:
        calls.append(generator)
        if len(calls) == 1:
            path = self.folder(generator) / "r1.json"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps(sibling.to_json()))
            return []
        return original(self, generator)

    monkeypatch.setattr(LocalRegister, "runs", first_read_misses_the_sibling)
    admitted = admit(lake, "r1", D1)
    assert not admitted.registered and admitted.run == sibling


def test_records_round_trip() -> None:
    run = ChainRun("daily-20250323-3e5def28", D1, "bulk", T0)
    assert ChainRun.from_json(json.loads(json.dumps(run.to_json()))) == run


@pytest.mark.parametrize(
    ("runs", "message"),
    [((), "holds none"), (("g1", "g2"), "holds g1, g2")],
)
def test_the_register_needs_one_generator_run(
    tmp_path: Path, runs: tuple[str, ...], message: str
) -> None:
    for name in runs:
        (tmp_path / "_runs" / name).mkdir(parents=True)
        (tmp_path / "_runs" / name / "manifest.json").write_text("{}")
    with pytest.raises(RegisterError, match=message):
        chain_runs.admit(LocalRegister(tmp_path), "r1", D1, "incremental")
    assert not (tmp_path / "state").exists()


def test_the_local_register_needs_a_local_lake(tmp_path: Path) -> None:
    assert LocalRegister.at(f"file:{tmp_path}") == LocalRegister(tmp_path)
    with pytest.raises(RegisterError, match="needs a local lake, not s3a://bucket/lake"):
        LocalRegister.at("s3a://bucket/lake")


def test_a_refused_run_alerts_once_naming_why() -> None:
    alert = RefusedAlert("r1", D1, "incremental", "run r1 (2025-03-23) isn't the latest run")
    assert alert.text() == (
        "RUN REFUSED r1 for 2025-03-23 (incremental): run r1 (2025-03-23) isn't the latest run; "
        "nothing was written · docs/RUNBOOK.md#a-refused-run"
    )
