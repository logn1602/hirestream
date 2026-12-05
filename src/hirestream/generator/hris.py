"""HRIS daily snapshot export and its always-on chaos (SPEC §6.8, §6.9, §7.5, ADR-0005).

The export keeps its own *published* view of each employee, one cached CSV line per person.
Normally a change is published the day it happens; a late ("retro") change stays hidden for a
few days and then appears carrying its true `job_effective_date`. Lines are rebuilt only when an
employee changes, so writing a 25,000-row file is a join plus gzip.

The export also knows which changes reach a file together. Gold compares an employee's rows in
consecutive files, so changes that first show in the same file make one transition, and a change
in the first file to show the employee makes none. Each transfer or promotion without a
transition of its own is listed with the reason (ground truth v5, ADR-0041).
"""

from __future__ import annotations

import csv
import gzip
import io
import math
import os
import tempfile
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Final, Literal

import numpy as np

from hirestream.generator.calendar import CalendarEvent
from hirestream.generator.config import GeneratorConfig
from hirestream.generator.manifest import FileEntry, file_entry, replayed_entry
from hirestream.generator.workforce import Workforce, WorkforceEvent
from hirestream.generator.world import Employee

HRIS_PREFIX = Path("bronze") / "hris"
COLUMNS = (
    "snapshot_date",
    "employee_id",
    "first_name",
    "last_name",
    "work_email",
    "hire_date",
    "org",
    "team",
    "role_family",
    "job_level",
    "manager_id",
    "location_city",
    "employment_status",
    "termination_date",
    "job_effective_date",
    "ats_candidate_id",
)
GZIP_LEVEL = 6
# The changes a snapshot may not show as a movement of their own (ADR-0041).
LISTED: Final = frozenset({"transfer", "promotion"})
Reason = Literal[
    "first_snapshot",  # the first file to show the employee already shows it: no transition
    "same_day",  # another change of that day reached the file with it
    "late_export",  # a change held back went out together with another one
    "missing_snapshot",  # a file was missing, or cut short, between it and another change
    "no_snapshot",  # published, but no later file shows the employee
]


def snapshot_path(lake_root: Path, day: date) -> Path:
    return lake_root / HRIS_PREFIX / f"snapshot_date={day}" / f"employees_{day:%Y%m%d}.csv.gz"


@dataclass
class HrisTruth:
    """What the export did to its files (SPEC §6.8), for ground truth and HRIS DQ (ADR-0015)."""

    missing_days: list[date] = field(default_factory=list)
    renamed_days: list[date] = field(default_factory=list)  # header carries the renamed column
    duplicate: tuple[date, str] | None = None  # (snapshot day, employee_id of the doubled row)
    partial: tuple[date, int, int] | None = None  # (snapshot day, rows kept, rows dropped)
    deferred_changes: int = 0  # changes held back to be exported late
    late_exports: int = 0  # of those, exported on their late day (not overtaken by a newer change)
    # (day, employee_id, kind): changes still held back after the last day, so never exported
    unexported: list[tuple[date, str, str]] = field(default_factory=list)
    # (day, employee_id, kind, reason, shown_on): each transfer or promotion that shares its
    # transition, or has none (shown_on is None); shown_on is the job_effective_date of the row
    # that shows it, where gold dates the transition
    may_not_show: list[tuple[date, str, str, Reason, date | None]] = field(default_factory=list)


class HrisExport:
    def __init__(
        self,
        config: GeneratorConfig,
        calendar: Mapping[str, CalendarEvent],
        lake_root: Path,
        rng: np.random.Generator,
        workforce: Workforce,
        *,
        existing: Mapping[str, FileEntry] | None = None,
    ) -> None:
        self.files: list[FileEntry] = []
        self.truth = HrisTruth()
        # Replaying a run (ADR-0052): each file must already be in the lake, with the same rows.
        self._existing = existing or {}
        self.replaying = existing is not None
        self._lake_root = lake_root
        self._rng = rng
        self._workforce = workforce
        self._retention = timedelta(days=config.workforce.terminated_retention_days)
        chaos = config.chaos.hris
        self._retro_share = chaos.retro_effective_share
        self._retro_days = chaos.retro_effective_days
        self._missing = {
            e.start for k, e in calendar.items() if k.startswith("chaos.hris.missing_")
        }
        self._rename = calendar["chaos.hris.column_rename"]
        self._header = self._header_line(None)
        self._renamed_header = self._header_line(
            (chaos.column_rename.from_, chaos.column_rename.to)
        )
        self._duplicate_day = calendar["chaos.hris.duplicate_row"].start
        partial = calendar.get("incidents.hris_partial_file")
        self._partial_day = partial.start if partial else None
        self._keep = config.incidents.hris_partial_file.keep_fraction

        self._lines: dict[str, str] = {}  # published view; insertion order is employee_id order
        self._drop: dict[str, date] = {}  # terminated rows leave the export on this day
        self._pending: dict[str, date] = {}  # late changes and the day they appear
        self._held: dict[str, list[WorkforceEvent]] = {}  # the events behind each one
        # Changes published since the employee's last file, each with whether it was held back
        self._unfiled: dict[str, list[tuple[WorkforceEvent, bool]]] = {}
        self._unseen: set[str] = set()  # published, but in no file yet
        for emp in workforce.world.employees:
            self._publish(emp)

    def publish(self, day: date, events: Sequence[WorkforceEvent]) -> FileEntry | None:
        """Apply today's changes to the published view and write today's file (if any)."""
        hired = {event.employee_id for event in events if event.kind == "hire"}
        today: dict[str, list[WorkforceEvent]] = {}
        for event in events:
            today.setdefault(event.employee_id, []).append(event)
        for emp_id, changes in today.items():
            if emp_id in self._pending:  # a newer change exports the full current state
                self._unfile(emp_id, self._held.pop(emp_id), late=True)
                del self._pending[emp_id]
                self._publish(self._workforce.employee(emp_id))
                self._unfile(emp_id, changes, late=False)
            elif emp_id in hired:  # hires are never exported late (ADR-0005 §6)
                self._publish(self._workforce.employee(emp_id))
                self._unfile(emp_id, changes, late=False)
            elif self._rng.random() < self._retro_share:
                lo, hi = self._retro_days
                self._pending[emp_id] = day + timedelta(days=int(self._rng.integers(lo, hi + 1)))
                self._held[emp_id] = changes
                self.truth.deferred_changes += 1
            else:
                self._publish(self._workforce.employee(emp_id))
                self._unfile(emp_id, changes, late=False)
        for emp_id, due in list(self._pending.items()):
            if due <= day:
                del self._pending[emp_id]
                self._unfile(emp_id, self._held.pop(emp_id), late=True)
                self._publish(self._workforce.employee(emp_id))
                self.truth.late_exports += 1
        for emp_id, drop in list(self._drop.items()):
            if drop <= day:
                del self._drop[emp_id]
                del self._lines[emp_id]
        if day in self._missing:
            self.truth.missing_days.append(day)
            return None
        return self._write(day)

    def finish(self) -> None:
        """After the last day: changes still held back were never exported (ADR-0026), and
        changes published after the employee's last file no file shows (ADR-0041)."""
        self.truth.unexported = sorted(
            (e.day, e.employee_id, e.kind) for held in self._held.values() for e in held
        )
        for changes in self._unfiled.values():
            for event in _listable(changes):
                self.truth.may_not_show.append(
                    (event.day, event.employee_id, event.kind, "no_snapshot", None)
                )
        self._unfiled.clear()
        self.truth.may_not_show.sort(key=lambda m: (m[0], m[1], m[2]))

    def _publish(self, emp: Employee) -> None:
        if emp.employee_id not in self._lines:
            self._unseen.add(emp.employee_id)
        self._lines[emp.employee_id] = _csv_line(emp)
        if emp.termination_date is not None:
            self._drop[emp.employee_id] = emp.termination_date + self._retention

    def _unfile(self, emp_id: str, changes: Sequence[WorkforceEvent], *, late: bool) -> None:
        self._unfiled.setdefault(emp_id, []).extend((event, late) for event in changes)

    def _filed(self, present: Callable[[str], bool]) -> None:
        """Today's file is written: each employee in it shows every change published since
        their last file, as one transition. List the transfers and promotions that don't get
        one of their own."""
        for emp_id in [e for e in self._unfiled if present(e)]:
            changes = self._unfiled.pop(emp_id)
            listed = _listable(changes)
            if not listed or (len(changes) == 1 and emp_id not in self._unseen):
                continue
            shown_on: date | None = max(event.day for event, _ in changes)
            reason: Reason
            if emp_id in self._unseen:
                reason, shown_on = "first_snapshot", None
            elif len({event.day for event, _ in changes}) == 1:
                reason = "same_day"
            elif any(late for _, late in changes):
                reason = "late_export"
            else:
                reason = "missing_snapshot"
            for event in listed:
                self.truth.may_not_show.append(
                    (event.day, event.employee_id, event.kind, reason, shown_on)
                )
        self._unseen = {e for e in self._unseen if not present(e)}

    def _write(self, day: date) -> FileEntry:
        stamp = day.isoformat()
        rows = [f"{stamp},{line}\n" for line in self._lines.values()]
        present: Callable[[str], bool] = self._lines.__contains__
        if day == self._partial_day:
            kept = math.floor(len(rows) * self._keep)
            self.truth.partial = (day, kept, len(rows) - kept)
            rows = rows[:kept]
            present = set(list(self._lines)[:kept]).__contains__  # rows follow `_lines` order
        self._filed(present)
        if day == self._duplicate_day and rows:
            j = int(self._rng.integers(len(rows)))
            rows.insert(j + 1, rows[j])
            self.truth.duplicate = (day, list(self._lines)[j])  # rows follow `_lines` order
        renamed = self._rename.start <= day <= self._rename.end
        if renamed:
            self.truth.renamed_days.append(day)
        path = snapshot_path(self._lake_root, day)
        if self.replaying:
            relative = path.relative_to(self._lake_root).as_posix()
            entry = replayed_entry(self._existing, relative, len(rows))
            self.files.append(entry)
            return entry
        content = (self._renamed_header if renamed else self._header) + "".join(rows)
        _write_gzip(path, content.encode("utf-8"))
        entry = file_entry(path, self._lake_root, records=len(rows))
        self.files.append(entry)
        return entry

    @staticmethod
    def _header_line(rename: tuple[str, str] | None) -> str:
        columns = [rename[1] if rename and c == rename[0] else c for c in COLUMNS]
        return ",".join(columns) + "\n"


def _listable(changes: Sequence[tuple[WorkforceEvent, bool]]) -> list[WorkforceEvent]:
    """The transfers and promotions among `changes` that may be listed. Two of one kind on one
    day are never listed: nobody moves or is promoted twice in a day, so a pair is a generator
    defect, which the check should fail on (ADR-0040, ADR-0041)."""
    same = Counter((event.day, event.kind) for event, _ in changes)
    return [
        event for event, _ in changes if event.kind in LISTED and same[(event.day, event.kind)] == 1
    ]


def _csv_line(emp: Employee) -> str:
    """One employee's columns after `snapshot_date`, CSV-quoted, without the newline."""
    buffer = io.StringIO()
    csv.writer(buffer, lineterminator="").writerow(
        [
            emp.employee_id,
            emp.first_name,
            emp.last_name,
            emp.work_email,
            emp.hire_date.isoformat(),
            emp.org,
            emp.team,
            emp.role_family,
            emp.job_level,
            emp.manager_id or "",
            emp.location_city,
            emp.employment_status,
            emp.termination_date.isoformat() if emp.termination_date else "",
            emp.job_effective_date.isoformat(),
            emp.ats_candidate_id or "",
        ]
    )
    return buffer.getvalue()


def _write_gzip(path: Path, content: bytes) -> None:
    """Deterministic gzip (no timestamp, no embedded name), written atomically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".hris-", suffix=".tmp")
    try:
        with (
            os.fdopen(fd, "wb") as raw,
            gzip.GzipFile(
                filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=GZIP_LEVEL
            ) as gz,
        ):
            gz.write(content)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
