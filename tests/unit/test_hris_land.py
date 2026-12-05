"""HRIS landing (ADR-0047): the file that decides a day is checked before silver reads it; a
day with no file passes, for S-HR-01 to warn about."""

import gzip
import json
from datetime import date
from pathlib import Path

import pytest

from hirestream.cli import app
from hirestream.generator.run import BackfillResult
from hirestream.ingest.hris_land import HrisLandingError, check, folder
from hirestream.transforms.common.lake import LakePaths
from hirestream.transforms.silver_hris import COLUMNS
from tests.cli import cli_runner, plain
from tests.unit.transforms.hris_bronze import csv_line, employee

DAY = date(2025, 3, 31)
runner = cli_runner()


def put(root: Path, name: str, content: bytes | None = None, *, header: str | None = None) -> str:
    """Write a file under DAY's folder: `content` as given, or a gzip CSV of two employees under
    `header` (the export's own by default). Returns its key."""
    key = f"{folder(DAY)}/{name}"
    if content is None:
        first = csv_line(list(COLUMNS)) if header is None else header
        rows = [csv_line(list(employee(DAY, e).values())) for e in ("E000001", "E000002")]
        content = gzip.compress("".join(f"{line}\n" for line in [first, *rows]).encode(), mtime=0)
    path = root / key
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return key


def test_a_days_export_lands(tmp_path: Path) -> None:
    key = put(tmp_path, "employees_20250331.csv.gz")
    result = check(LakePaths.from_root(tmp_path), DAY)
    assert result.file is not None and result.file.key == key
    assert (result.file.revision, result.file.lines, result.file.renamed) == (1, 2, {})
    assert result.superseded == ()


def test_a_day_with_no_file_passes(tmp_path: Path) -> None:
    result = check(LakePaths.from_root(tmp_path), DAY)
    assert result.file is None and result.folder == "bronze/hris/snapshot_date=2025-03-31"
    (tmp_path / folder(DAY)).mkdir(parents=True)
    (tmp_path / folder(DAY) / ".employees_20250331.csv.gz.crc").write_bytes(b"x")
    assert check(LakePaths.from_root(tmp_path), DAY).file is None  # hidden, as silver skips it


def test_the_latest_revision_decides_the_day(tmp_path: Path) -> None:
    original = put(tmp_path, "employees_20250331.csv.gz", b"")  # empty, but replaced
    put(tmp_path, "employees_20250331_r2.csv.gz", b"not gzip")  # replaced too
    latest = put(tmp_path, "employees_20250331_r3.csv.gz")
    result = check(LakePaths.from_root(tmp_path), DAY)
    assert result.file is not None and (result.file.key, result.file.revision) == (latest, 3)
    assert result.superseded[0] == original and len(result.superseded) == 2


def test_the_alias_maps_a_renamed_header(tmp_path: Path) -> None:
    header = csv_line(["mgr_id" if c == "manager_id" else c for c in COLUMNS])
    put(tmp_path, "employees_20250331.csv.gz", header=header)
    result = check(LakePaths.from_root(tmp_path), DAY)
    assert result.file is not None and result.file.renamed == {"mgr_id": "manager_id"}


def test_a_short_file_passes_for_the_gate_to_judge(tmp_path: Path) -> None:
    header_only = gzip.compress(csv_line(list(COLUMNS)).encode(), mtime=0)
    put(tmp_path, "employees_20250331.csv.gz", header_only)
    result = check(LakePaths.from_root(tmp_path), DAY)
    assert result.file is not None and result.file.lines == 0  # S-HR-02's to judge (T3.6)


# Each case names its own id: pytest would otherwise build ids from the bytes, and gzip's header
# holds a time unless mtime is given, so xdist workers that collect a second apart would see
# different tests and stop the run (main, 2026-12-04; PR #64).
@pytest.mark.parametrize(
    ("name", "content", "header", "message"),
    [
        pytest.param(
            "employees_20250331.csv.gz",
            b"",
            None,
            "the file is empty, and silver's listing",
            id="empty",
        ),
        pytest.param(
            "employees_20250331.csv.gz",
            b"snapshot_date,employee_id",
            None,
            "not a gzip file",
            id="not-gzip",
        ),
        pytest.param(
            "employees_20250331.csv.gz",
            gzip.compress(b"snapshot_date,employee_id,employment_status\n" * 50, mtime=0)[:-12],
            None,
            "reads to its end",
            id="cut-short",
        ),
        pytest.param(
            "employees_20250331.csv.gz",
            gzip.compress(b"\xff\xfe\n", mtime=0),
            None,
            "UTF-8",
            id="not-utf8",
        ),
        pytest.param(
            "employees_20250331.csv.gz",
            gzip.compress(b"", mtime=0),
            None,
            "the first line isn't a header",
            id="no-header",
        ),
        pytest.param(
            "employees_20250331.csv.gz",
            None,
            csv_line(list(employee(DAY, "E000003").values())),
            "doesn't name snapshot_date, employee_id, employment_status",
            id="header-lacks-columns",
        ),
        pytest.param(
            "employees_20250331.csv.gz",
            None,
            "snapshot_date,employee_id,employment_status,manager_id,mgr_id",
            "names manager_id more than once",
            id="column-twice-after-aliases",
        ),
        pytest.param(
            "employees_20250330.csv.gz",
            None,
            None,
            "the file name's date isn't its folder's",
            id="date-not-folders",
        ),
        pytest.param(
            "employees_20250331_r1.csv.gz",
            None,
            None,
            "a correction's revision is 2 or more",
            id="revision-1",
        ),
        pytest.param("employees.csv", None, None, "unexpected HRIS file", id="unexpected-name"),
    ],
)
def test_a_file_silver_couldnt_read_stops_the_day(
    tmp_path: Path, name: str, content: bytes | None, header: str | None, message: str
) -> None:
    put(tmp_path, name, content, header=header)
    with pytest.raises(HrisLandingError, match=message):
        check(LakePaths.from_root(tmp_path), DAY)


def test_a_folder_among_the_files_stops_the_day(tmp_path: Path) -> None:
    (tmp_path / folder(DAY) / "extra").mkdir(parents=True)
    with pytest.raises(HrisLandingError, match="a folder where the day's files go"):
        check(LakePaths.from_root(tmp_path), DAY)


def test_landing_reads_a_local_lake() -> None:
    with pytest.raises(HrisLandingError, match="on S3 it comes with Phase 4"):
        check(LakePaths.from_root("s3a://bucket/lake"), DAY)


def test_every_day_of_a_tiny_backfill_lands(backfill: BackfillResult) -> None:
    """The generator's chaos passes: the missing day has no file, and the renamed day's header
    maps through the alias (ADR-0005). The backfill's lake is only read."""
    root = backfill.manifest_path.parents[2]
    truth = json.loads(Path(backfill.ground_truth_path).read_text())["hris"]
    window = json.loads(backfill.manifest_path.read_text())["window"]
    day, end = date.fromisoformat(window["sim_start"]), date.fromisoformat(window["sim_end"])
    landed, empty, renamed = 0, [], []
    while day <= end:
        result = check(LakePaths.from_root(root), day)
        if result.file is None:
            empty.append(day.isoformat())
        else:
            landed += 1
            assert result.file.lines > 0 and result.superseded == ()
            if result.file.renamed:
                renamed.append(day.isoformat())
        day = date.fromordinal(day.toordinal() + 1)
    assert empty == truth["missing_days"] and renamed == truth["renamed_days"]
    assert landed == len(backfill.simulation.files)


@pytest.fixture
def lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("HIRESTREAM_LAKE_ROOT", str(tmp_path))
    return tmp_path


def test_ingest_hris_reports_the_file(lake: Path) -> None:
    put(lake, "employees_20250331.csv.gz")
    header = csv_line(["mgr_id" if c == "manager_id" else c for c in COLUMNS])
    put(lake, "employees_20250331_r2.csv.gz", header=header)
    result = runner.invoke(app, ["ingest", "hris", "--date", "2025-03-31"])
    assert result.exit_code == 0, result.output
    out = plain(result.output)
    assert "snapshot_date=2025-03-31/employees_20250331_r2.csv.gz: 2 rows, readable" in out
    assert "header renames mgr_id -> manager_id" in out
    assert "supersedes bronze/hris/snapshot_date=2025-03-31/employees_20250331.csv.gz" in out


def test_ingest_hris_passes_a_day_with_no_file(lake: Path) -> None:
    result = runner.invoke(app, ["ingest", "hris", "--date", "2025-03-31"])
    assert result.exit_code == 0, result.output
    assert "S-HR-01 warns at the silver gate" in plain(result.output)


def test_ingest_hris_fails_on_a_file_silver_couldnt_read(lake: Path) -> None:
    put(lake, "employees_20250331.csv.gz", b"")
    result = runner.invoke(app, ["ingest", "hris", "--date", "2025-03-31"])
    assert result.exit_code == 1
    out = plain(result.output)
    assert "the file is empty" in out and "RUNBOOK: HRIS landing" in out


def test_ingest_hris_needs_a_date() -> None:
    result = runner.invoke(app, ["ingest", "hris", "--date", "31/03/2025"])
    assert result.exit_code == 2 and "not a YYYY-MM-DD date" in plain(result.output)
