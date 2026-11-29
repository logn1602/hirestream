"""Hand-made HRIS bronze for silver tests: snapshot files in the export's layout (SPEC §7.5,
ADR-0005), with a chosen header, revision and mtime (the file's arrival)."""

import csv
import gzip
import io
import os
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

from hirestream.transforms.common.lake import Lake
from hirestream.transforms.silver_hris import COLUMNS

Row = dict[str, str] | str  # a str is written as the raw line


def employee(day: date, employee_id: str, **changes: str) -> dict[str, str]:
    """An active employee's row on `day`; `changes` replace columns ("" for a null)."""
    row = {
        "snapshot_date": day.isoformat(),
        "employee_id": employee_id,
        "first_name": "Ada",
        "last_name": "Lovelace",
        "work_email": f"{employee_id.lower()}@halcyon.example",
        "hire_date": "2020-01-06",
        "org": "Engineering",
        "team": "Platform",
        "role_family": "software_engineering",
        "job_level": "L4",
        "manager_id": "E000001",
        "location_city": "Seattle",
        "employment_status": "active",
        "termination_date": "",
        "job_effective_date": "2023-04-01",
        "ats_candidate_id": "",
    }
    unknown = set(changes) - set(row)
    assert not unknown, unknown
    return row | changes


def csv_line(values: list[str]) -> str:
    out = io.StringIO()
    csv.writer(out, lineterminator="").writerow(values)
    return out.getvalue()


def put_snapshot(
    lake: Lake,
    day: date,
    rows: list[Row],
    *,
    header: tuple[str, ...] = COLUMNS,
    revision: int = 1,
    arrived: datetime | None = None,
    raw_header: str | None = None,
) -> str:
    """Write a snapshot file for `day`; rows are dicts in `header`'s column order (a header name
    that isn't a column, like `mgr_id`, takes the dict's value under its alias or ""). Its mtime
    defaults to 02:00 UTC the next day. Returns its key."""
    suffix = "" if revision == 1 else f"_r{revision}"
    key = f"bronze/hris/snapshot_date={day}/employees_{day:%Y%m%d}{suffix}.csv.gz"
    alias = {"mgr_id": "manager_id"}
    lines = [raw_header if raw_header is not None else csv_line(list(header))]
    for row in rows:
        if isinstance(row, str):
            lines.append(row)
        else:
            lines.append(csv_line([row.get(alias.get(name, name), "") for name in header]))
    text = "".join(line + "\n" for line in lines) if lines != [""] else ""
    path = Path(lake.paths.uri(key).removeprefix("file:"))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(text.encode(), mtime=0))
    at = arrived or datetime.combine(day + timedelta(days=1), time(2), tzinfo=UTC)
    ns = int(at.timestamp() * 1_000_000_000)
    os.utime(path, ns=(ns, ns))
    return key
