"""The live tail against a real ats-db (ADR-0052): a backfill holding days back, continued day
by day, leaves the ats-db a full backfill loads; a tail killed after committing a day but before
recording it doesn't commit the day twice; and an ats-db another run wrote is refused."""

from datetime import date
from pathlib import Path

import psycopg
import pytest

from hirestream.generator import live_tail
from hirestream.generator.ats_sink import CHANGES, COLUMNS
from hirestream.generator.config import GeneratorConfig, load_config
from hirestream.generator.errors import ReplayMismatchError
from hirestream.generator.live_tail import run_live_tail
from hirestream.generator.manifest import read_manifest
from hirestream.generator.run import RUNS_DIR, hold_back_backfill, run_backfill
from tests.pg import integration, throwaway_db

pytestmark = [pytest.mark.integration, integration]

Tables = dict[str, list[tuple[object, ...]]]


@pytest.fixture(scope="module")
def tiny(base_config_path: Path) -> GeneratorConfig:
    return load_config(base_config_path, "tiny")


def _dump(dsn: str) -> Tables:
    """Every row of every ATS table by primary key, and where the change_id sequence stands."""
    with psycopg.connect(dsn) as conn:
        out: Tables = {
            table: conn.execute(f"SELECT {', '.join(cols)} FROM {table} ORDER BY 1").fetchall()
            for table, cols in COLUMNS.items()
        }
        seq = "SELECT last_value, is_called FROM application_stage_changes_change_id_seq"
        out["sequence"] = conn.execute(seq).fetchall()
    return out


def _tail(cfg: GeneratorConfig, lake: Path, days: int, dsn: str) -> None:
    run_live_tail(cfg, lake, days, ats_dsn=dsn, seconds_per_day=0)


def test_hold_back_and_live_tail_load_the_full_backfills_ats_db(
    tiny: GeneratorConfig, tmp_path: Path
) -> None:
    with throwaway_db() as full_dsn, throwaway_db() as held_dsn:
        run_backfill(tiny, tmp_path / "full", run_id="r", ats_dsn=full_dsn)
        held = hold_back_backfill(tiny, tmp_path / "held", 5, run_id="r", ats_dsn=held_dsn)
        full = _dump(full_dsn)
        partial = _dump(held_dsn)
        assert 0 < len(partial[CHANGES]) < len(full[CHANGES])
        assert held.manifest.ats_tables[CHANGES].rows == len(partial[CHANGES])

        _tail(tiny, tmp_path / "held", 2, held_dsn)
        _tail(tiny, tmp_path / "held", 3, held_dsn)
        assert _dump(held_dsn) == full
        a = read_manifest(tmp_path / "full" / RUNS_DIR / "r" / "manifest.json")
        b = read_manifest(tmp_path / "held" / RUNS_DIR / "r" / "manifest.json")
        assert b.ats_tables == a.ats_tables  # the digests a full backfill's load records
        assert a.deterministic_view() == b.deterministic_view()


def test_a_day_committed_but_not_recorded_isnt_committed_again(
    tiny: GeneratorConfig, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lake = tmp_path / "lake"
    with throwaway_db() as dsn, throwaway_db() as full_dsn:
        hold_back_backfill(tiny, lake, 3, run_id="r", ats_dsn=dsn)
        before = _dump(dsn)

        def killed(*args: object, **kwargs: object) -> None:
            raise RuntimeError("killed before recording the day")

        # The tail commits the day's ATS changes, then dies writing the manifest: the ats-db is
        # a day ahead of the lake's record, and the day's files are written but not listed.
        with monkeypatch.context() as m:
            m.setattr(live_tail, "write_manifest", killed)
            with pytest.raises(RuntimeError, match="killed"):
                _tail(tiny, lake, 1, dsn)
        manifest = read_manifest(lake / RUNS_DIR / "r" / "manifest.json")
        assert manifest.landed_through == date(2025, 3, 28)
        committed = _dump(dsn)
        assert len(committed[CHANGES]) > len(before[CHANGES])

        # The next tail finds the day in the ats-db, lands it without committing it again (a
        # stage change id would collide), rewrites the same files, and goes on to the end.
        _tail(tiny, lake, 3, dsn)
        run_backfill(tiny, tmp_path / "full", run_id="r", ats_dsn=full_dsn)
        assert _dump(dsn) == _dump(full_dsn)
        a = read_manifest(tmp_path / "full" / RUNS_DIR / "r" / "manifest.json")
        b = read_manifest(lake / RUNS_DIR / "r" / "manifest.json")
        assert a.deterministic_view() == b.deterministic_view()


def test_an_ats_db_another_run_wrote_is_refused(tiny: GeneratorConfig, tmp_path: Path) -> None:
    with throwaway_db() as dsn:
        hold_back_backfill(tiny, tmp_path / "held", 3, run_id="r", ats_dsn=dsn)
        # Another backfill (here, the whole window) replaced the ats-db since.
        run_backfill(tiny, tmp_path / "other", run_id="s", ats_dsn=dsn, overwrite=True)
        with pytest.raises(ReplayMismatchError, match="another run or generator version"):
            _tail(tiny, tmp_path / "held", 1, dsn)
        held = read_manifest(tmp_path / "held" / RUNS_DIR / "r" / "manifest.json")
        assert held.landed_through == date(2025, 3, 28)  # nothing landed
