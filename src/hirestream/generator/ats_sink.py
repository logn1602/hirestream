"""Bulk-load the ATS's final state into Postgres with COPY (SPEC §6.6, §7.4, ADR-0008).

Rows are formatted as CSV here, not by the driver, so the exact bytes sent to COPY are known and
hashed into the run manifest: the determinism check then covers database contents too. The load
runs in one transaction, so `--overwrite` replaces the tables atomically.
"""

from __future__ import annotations

import csv
import hashlib
import io
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from itertools import islice
from zoneinfo import ZoneInfo

import psycopg

from hirestream import resources
from hirestream.generator.ats import ATS, Application, Offer, StageChange
from hirestream.generator.ats_db import AtsDbError, describe
from hirestream.generator.candidates import Candidate, CandidateRegistry
from hirestream.generator.errors import OutputExistsError, OverlapError
from hirestream.generator.events import iso_utc_ms
from hirestream.generator.manifest import TableEntry
from hirestream.generator.requisitions import Requisition, Requisitions

DDL = resources.home() / "sql" / "ats_source" / "001_schema.sql"
CHUNK_ROWS = 20_000
# The change_id sequence moves past the largest id, so an insert without an id continues it.
_SETVAL = (
    "SELECT setval(pg_get_serial_sequence('application_stage_changes', 'change_id'),"
    " COALESCE(max(change_id), 1), max(change_id) IS NOT NULL) FROM application_stage_changes"
)

Row = Sequence[str | None]

# Load order follows the foreign keys; each table's columns match sql/ats_source/001_schema.sql.
COLUMNS: dict[str, tuple[str, ...]] = {
    "candidates": (
        "candidate_id", "first_name", "last_name", "email", "phone", "location_city",
        "location_country", "is_internal", "employee_id", "created_at", "updated_at",
    ),
    "requisitions": (
        "req_id", "title", "role_family", "job_level", "org", "team", "location_city", "headcount",
        "hiring_manager_id", "recruiter_id", "status", "is_evergreen", "is_internal_only",
        "opened_at", "closed_at", "created_at", "updated_at",
    ),
    "applications": (
        "application_id", "candidate_id", "req_id", "source_channel", "applied_at",
        "current_stage", "status", "status_reason", "updated_at",
    ),
    "offers": (
        "offer_id", "application_id", "extended_at", "status", "decided_at", "start_date",
        "updated_at",
    ),
    "application_stage_changes": (
        "change_id", "application_id", "from_stage", "to_stage", "from_status", "to_status",
        "reason", "changed_at", "changed_by",
    ),
}  # fmt: skip
CHANGES = "application_stage_changes"  # append-only: the extract follows change_id, not time
TIMED = ("candidates", "requisitions", "applications", "offers")  # followed by updated_at
HOUR_MS = 3_600_000


@dataclass(frozen=True)
class AtsSnapshot:
    """The ATS's final state after a backfill: what goes into the source database."""

    candidates: Sequence[Candidate]
    requisitions: Sequence[Requisition]
    applications: Sequence[Application]
    offers: Sequence[Offer]
    changes: Sequence[StageChange]


class RequisitionClock:
    """Times of day for requisitions, which only track dates (ADR-0006).

    A time in business hours in the req's city, derived from a hash of (seed, req_id, field): no
    random stream is consumed, so adding the sink changes no generator output.
    """

    def __init__(self, seed: int, zones: Mapping[str, ZoneInfo], hours: tuple[int, int]) -> None:
        self._seed = seed
        self._zones = zones
        self._lo, self._hi = hours[0] * 3_600_000, hours[1] * 3_600_000

    def at(self, req: Requisition, field: str, day: date) -> int:
        digest = hashlib.sha256(f"{self._seed}:{req.req_id}:{field}".encode()).digest()
        offset = self._lo + int.from_bytes(digest[:8], "big") % (self._hi - self._lo)
        local = datetime(day.year, day.month, day.day, tzinfo=self._zones[req.location_city])
        return int(local.timestamp() * 1000) + offset

    def times(self, req: Requisition) -> tuple[int, int | None, int]:
        """(opened_at, closed_at, updated_at), ordered so updated >= closed >= opened."""
        opened = self.at(req, "opened", req.opened_on)
        closed = (
            None if req.closed_on is None else max(opened, self.at(req, "closed", req.closed_on))
        )
        updated = max(self.at(req, "updated", req.updated_on), closed or opened)
        return opened, closed, updated


def pg_ts(epoch_ms: int | None) -> str | None:
    """Naive UTC timestamp text, e.g. 2025-01-01 10:15:30.123 (SPEC §7.4)."""
    return None if epoch_ms is None else iso_utc_ms(epoch_ms)[:-1].replace("T", " ")


def _bool(value: bool) -> str:
    return "true" if value else "false"


def candidate_row(c: Candidate) -> Row:
    return (c.candidate_id, c.first_name, c.last_name, c.email, c.phone, c.location_city,
            c.location_country, _bool(c.is_internal), c.employee_id, pg_ts(c.created_ms),
            pg_ts(c.created_ms))  # fmt: skip


def requisition_row(r: Requisition, clock: RequisitionClock) -> Row:
    opened, closed, updated = clock.times(r)
    return (r.req_id, r.title, r.role_family, r.job_level, r.org, r.team, r.location_city,
            str(r.headcount), r.hiring_manager_id, r.recruiter_id, r.status,
            _bool(r.is_evergreen), _bool(r.is_internal_only), pg_ts(opened), pg_ts(closed),
            pg_ts(opened), pg_ts(updated))  # fmt: skip


def application_row(a: Application) -> Row:
    return (a.application_id, a.candidate_id, a.req_id, a.channel, pg_ts(a.applied_ms),
            a.stage, a.status, a.status_reason, pg_ts(a.updated_ms))  # fmt: skip


def offer_row(o: Offer) -> Row:
    return (o.offer_id, o.application_id, pg_ts(o.extended_ms), o.status, pg_ts(o.decided_ms),
            o.start_date.isoformat() if o.start_date else None, pg_ts(o.updated_ms))  # fmt: skip


def change_row(s: StageChange) -> Row:
    return (str(s.change_id), s.application_id, s.from_stage, s.to_stage, s.from_status,
            s.to_status, s.reason, pg_ts(s.changed_ms), s.changed_by)  # fmt: skip


def table_rows(
    snapshot: AtsSnapshot, clock: RequisitionClock
) -> dict[str, Callable[[], Iterator[Row]]]:
    """Each table's rows, in load order, as lazy generators (memory stays flat at full)."""
    return {
        "candidates": lambda: map(candidate_row, snapshot.candidates),
        "requisitions": lambda: (requisition_row(r, clock) for r in snapshot.requisitions),
        "applications": lambda: map(application_row, snapshot.applications),
        "offers": lambda: map(offer_row, snapshot.offers),
        "application_stage_changes": lambda: map(change_row, snapshot.changes),
    }


@dataclass(frozen=True)
class AtsDay:
    """What one simulated day changed in the ATS, as the live tail commits it (ADR-0052)."""

    rows: dict[str, list[Row]]  # per table, in load order: new rows and the new state of others
    # Per table followed by time: how far its oldest new `updated_at` is behind the newest one
    # the table already held, in ms (negative when it is ahead). The extract re-reads its
    # overlap below its watermark, so a lateness of the overlap or more could be skipped.
    lateness_ms: dict[str, int]
    counts_before: dict[str, int]  # rows per table before the day
    counts: dict[str, int]  # and once it is committed

    @property
    def total(self) -> int:
        return sum(len(rows) for rows in self.rows.values())


class AtsTracker:
    """Finds what each simulated day changed in the ATS (ADR-0052).

    Stage changes and candidates only grow: the day's are those past the last count.
    Applications change only through a stage change, so the day's changes name them. Offers and
    requisitions are few, and are compared row by row with the day before.
    """

    def __init__(
        self,
        ats: ATS,
        candidates: CandidateRegistry,
        requisitions: Requisitions,
        clock: RequisitionClock,
    ) -> None:
        self._ats, self._registry, self._rq, self._clock = ats, candidates, requisitions, clock
        self._changes = len(ats.changes)
        self._candidates = len(candidates.candidates)
        self._offers = {o.offer_id: offer_row(o) for o in ats.offers.values()}
        self._reqs = {r.req_id: requisition_row(r, clock) for r in requisitions.reqs.values()}
        self._counts = self.counts()
        self.newest_ms = {
            "candidates": max((c.created_ms for c in candidates.candidates.values()), default=0),
            "requisitions": max((clock.times(r)[2] for r in requisitions.reqs.values()), default=0),
            "applications": max((a.updated_ms for a in ats.applications.values()), default=0),
            "offers": max((o.updated_ms for o in ats.offers.values()), default=0),
        }

    def counts(self) -> dict[str, int]:
        """Rows per table as the ATS stands: what the ats-db holds once it is caught up."""
        return {
            "candidates": len(self._registry.candidates),
            "requisitions": len(self._rq.reqs),
            "applications": len(self._ats.applications),
            "offers": len(self._ats.offers),
            CHANGES: len(self._ats.changes),
        }

    def day(self) -> AtsDay:
        """Everything that changed since the last call (or since the tracker was made)."""
        ats, clock = self._ats, self._clock
        changes = ats.changes[self._changes :]
        candidates = list(islice(self._registry.candidates.values(), self._candidates, None))
        apps = [ats.applications[i] for i in sorted({c.application_id for c in changes})]
        offers = [o for o in ats.offers.values() if self._offers.get(o.offer_id) != offer_row(o)]
        reqs = [
            r
            for r in self._rq.reqs.values()
            if self._reqs.get(r.req_id) != requisition_row(r, clock)
        ]
        times = {
            "candidates": [c.created_ms for c in candidates],
            "requisitions": [clock.times(r)[2] for r in reqs],
            "applications": [a.updated_ms for a in apps],
            "offers": [o.updated_ms for o in offers],
        }
        lateness = {t: self.newest_ms[t] - min(ms) for t, ms in times.items() if ms}
        for table, ms in times.items():
            if ms:
                self.newest_ms[table] = max(self.newest_ms[table], *ms)
        self._changes = len(ats.changes)
        self._candidates = len(self._registry.candidates)
        self._offers.update((o.offer_id, offer_row(o)) for o in offers)
        self._reqs.update((r.req_id, requisition_row(r, clock)) for r in reqs)
        rows = {
            "candidates": [candidate_row(c) for c in candidates],
            "requisitions": [self._reqs[r.req_id] for r in reqs],
            "applications": [application_row(a) for a in apps],
            "offers": [self._offers[o.offer_id] for o in offers],
            CHANGES: [change_row(c) for c in changes],
        }
        before, self._counts = self._counts, self.counts()
        return AtsDay(rows, lateness, before, self._counts)


def check_overlap(day: AtsDay, overlap_hours: int) -> None:
    """Refuse a day the extract could skip: a row whose `updated_at` is the overlap or more
    behind its table's newest is below `watermark - overlap` once that row is the watermark
    (SPEC §8, ADR-0052)."""
    for table, late_ms in day.lateness_ms.items():
        if late_ms >= overlap_hours * HOUR_MS:
            raise OverlapError(
                f"a row of {table} is {late_ms / HOUR_MS:.1f} h older than the newest already "
                f"committed, and the extract's overlap is {overlap_hours} h: it could be skipped"
            )


def csv_chunks(rows: Iterable[Row]) -> Iterator[tuple[bytes, int]]:
    """CSV for COPY: None becomes an empty unquoted field (NULL). Yields (bytes, row count)."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    count = 0
    for row in rows:
        writer.writerow(row)
        count += 1
        if count == CHUNK_ROWS:
            yield buffer.getvalue().encode("utf-8"), count
            buffer.seek(0)
            buffer.truncate()
            count = 0
    if count:
        yield buffer.getvalue().encode("utf-8"), count


def payload_digests(snapshot: AtsSnapshot, clock: RequisitionClock) -> dict[str, TableEntry]:
    """Row counts and payload hashes without a database (what `load` would record)."""
    stats = {}
    for table, rows in table_rows(snapshot, clock).items():
        digest, total = hashlib.sha256(), 0
        for chunk, count in csv_chunks(rows()):
            digest.update(chunk)
            total += count
        stats[table] = TableEntry(rows=total, sha256=digest.hexdigest())
    return stats


class PostgresSink:
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn

    def check(self) -> None:
        """Fail fast, before a long simulation, if the ats-db can't be reached."""
        try:
            with psycopg.connect(self._dsn, connect_timeout=5) as conn:
                conn.execute("SELECT 1")
        except psycopg.Error as exc:
            raise AtsDbError(
                f"cannot reach the ats-db at {describe(self._dsn)} ({type(exc).__name__}); "
                "start it with `make up`, or pass --skip-ats-db"
            ) from exc

    def has_data(self) -> bool:
        with psycopg.connect(self._dsn) as conn, conn.cursor() as cur:
            return self._has_rows(cur)

    def ensure_writable(self, overwrite: bool) -> None:
        """Refuse before simulating if the tables already hold a run (ADR-0005 §7)."""
        if not overwrite and self.has_data():
            raise OutputExistsError(self._occupied())

    def load(
        self, snapshot: AtsSnapshot, clock: RequisitionClock, overwrite: bool
    ) -> dict[str, TableEntry]:
        """Replace the ATS tables with `snapshot` in one transaction; return counts and hashes."""
        stats = {}
        with psycopg.connect(self._dsn) as conn, conn.cursor() as cur:
            if not overwrite and self._has_rows(cur):
                raise OutputExistsError(self._occupied())
            cur.execute("DROP TABLE IF EXISTS " + ", ".join(reversed(COLUMNS)) + " CASCADE")
            cur.execute(DDL.read_text())
            for table, rows in table_rows(snapshot, clock).items():
                digest, total = hashlib.sha256(), 0
                columns = ", ".join(COLUMNS[table])
                with cur.copy(f"COPY {table} ({columns}) FROM STDIN WITH (FORMAT csv)") as copy:
                    for chunk, count in csv_chunks(rows()):
                        copy.write(chunk)
                        digest.update(chunk)
                        total += count
                stats[table] = TableEntry(rows=total, sha256=digest.hexdigest())
            cur.execute(_SETVAL)
        return stats

    def counts(self) -> dict[str, int]:
        """Rows per table in the ats-db, and the largest change_id as `max_change_id`."""
        with psycopg.connect(self._dsn) as conn, conn.cursor() as cur:
            found = {}
            for table in COLUMNS:
                row = cur.execute(f"SELECT count(*) FROM {table}").fetchone()
                found[table] = int(row[0]) if row else 0
            row = cur.execute(f"SELECT COALESCE(max(change_id), 0) FROM {CHANGES}").fetchone()
            found["max_change_id"] = int(row[0]) if row else 0
        return found

    def commit_day(self, day: AtsDay) -> None:
        """One simulated day's changes in one transaction (ADR-0052): new rows inserted, changed
        ones updated in place with the generator's values, stage changes appended with their
        ids, in load order so every foreign key holds, and the change_id sequence moved past."""
        with psycopg.connect(self._dsn) as conn, conn.cursor() as cur:
            for table, columns in COLUMNS.items():
                rows = day.rows[table]
                if not rows:
                    continue
                names = ", ".join(columns)
                target = table
                if table != CHANGES:  # stage, then upsert by primary key
                    target = f"live_{table}"
                    cur.execute(f"CREATE TEMP TABLE {target} (LIKE {table}) ON COMMIT DROP")
                with cur.copy(f"COPY {target} ({names}) FROM STDIN WITH (FORMAT csv)") as copy:
                    for chunk, _ in csv_chunks(rows):
                        copy.write(chunk)
                if table != CHANGES:
                    key, *rest = columns
                    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in rest)
                    cur.execute(
                        f"INSERT INTO {table} ({names}) SELECT {names} FROM {target} "
                        f"ON CONFLICT ({key}) DO UPDATE SET {updates}"
                    )
            if day.rows[CHANGES]:
                cur.execute(_SETVAL)

    def _occupied(self) -> str:
        return f"the ats-db at {describe(self._dsn)} already holds generated data; pass --overwrite"

    @staticmethod
    def _has_rows(cur: psycopg.Cursor[tuple[object, ...]]) -> bool:
        row = cur.execute("SELECT to_regclass('requisitions') IS NOT NULL").fetchone()
        if not row or not row[0]:
            return False
        row = cur.execute("SELECT EXISTS (SELECT 1 FROM requisitions)").fetchone()
        return bool(row and row[0])
